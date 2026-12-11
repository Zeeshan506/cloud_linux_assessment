#!/usr/bin/env python3
"""Phase 2 end-to-end scenarios against the UNMODIFIED fixtures (seed, scanner stub).
Delivery evidence = scanner ACCEPTED acks recorded in DETECTOR_JOBLOG (appended across restarts), compared with an
independent sha256/inode/exec ground truth - never merely attempted submissions.

usage: p2_e2e.py <scenario> [--outage-s N] [--burst N] ...
scenarios: steady slow dedup genuine outage sigkill offline baseline overflow fairness disk incident
"""
import argparse, hashlib, json, os, re, signal, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import e2e  # noqa: E402  (relevant, snap, pct)

DET = os.path.dirname(HERE)
PKG = os.path.dirname(DET)
CH = [sys.executable, "-I", f"{PKG}/challenge"]


class Env:
    def __init__(self, accounts=3, files=60, tmpdir=None):
        self.w = tempfile.mkdtemp(prefix="p2.", dir=tmpdir)
        self.tree = f"{self.w}/home"
        self.sock = f"{self.w}/run/scanner/intake.sock"
        self.state = f"{self.w}/state"
        self.jl = f"{self.w}/jobs.ndjson"
        self.man = f"{self.w}/seed.json"
        self.sc = self.det = None
        self.runs = 0
        subprocess.run(CH + ["seed", "--root", self.tree, "--accounts", str(accounts), "--files-per-account", str(files),
                             "--seed", "0", "--manifest", self.man], check=True, stdout=subprocess.DEVNULL)

    def start_scanner(self, *args):
        self.sc = subprocess.Popen(CH + ["scanner", "--socket", self.sock, *args], stderr=open(f"{self.w}/scanner.log", "a"))
        for _ in range(100):
            if os.path.exists(self.sock):
                return
            time.sleep(0.05)

    def kill_scanner(self):
        if self.sc:
            self.sc.kill(); self.sc.wait(); self.sc = None
        try:
            os.unlink(self.sock)
        except OSError:
            pass

    def start_detector(self, **env):
        self.runs += 1
        e = dict(os.environ, SEED_TREE=self.tree, SCANNER_SOCKET=self.sock, DETECTOR_JOBLOG=self.jl,
                 DETECTOR_STATE_DIR=self.state, **{k: str(v) for k, v in env.items()})
        if os.environ.get("P2_DEFAULT_STATE"):  # exercise the default per-root state dir like a grader would
            e.pop("DETECTOR_STATE_DIR", None)
        self.det = subprocess.Popen([f"{DET}/run.sh"], env=e, stderr=open(f"{self.w}/detector.{self.runs}.log", "w"))
        time.sleep(float(env.get("WARMUP", 2)) if "WARMUP" in env else 2)
        return self.det

    def child_pid(self):
        return int(subprocess.run(["pgrep", "-P", str(self.det.pid), "-f", "detector"], capture_output=True, text=True).stdout.split()[0])

    def kill9(self):
        os.kill(self.child_pid(), signal.SIGKILL)
        self.det.wait()

    def stop(self):
        if self.det and self.det.poll() is None:
            self.det.send_signal(signal.SIGTERM)
            try:
                self.det.wait(30)
            except subprocess.TimeoutExpired:
                self.det.kill()

    def events(self):
        out = []
        try:
            for l in open(self.jl):
                try:
                    out.append(json.loads(l))
                except ValueError:
                    pass
        except OSError:
            pass
        return out

    def accepted(self):
        return {e["path"] for e in self.events() if e["event"] == "accepted"}

    def wait_accepted(self, expected, timeout, quiet=2.0):
        t_end, last, qs = time.time() + timeout, -1, time.time()
        while time.time() < t_end:
            ev = self.events()
            if len(ev) != last:
                last, qs = len(ev), time.time()
            if expected <= {e["path"] for e in ev if e["event"] == "accepted"} and time.time() - qs > quiet:
                return True
            time.sleep(0.5)
        return False

    def load(self, scenario, **kw):
        a = CH + ["load", "--manifest", self.man, "--scenario", scenario]
        for k, v in kw.items():
            a += [f"--{k.replace('_', '-')}", str(v)]
        subprocess.run(a, check=True, stdout=subprocess.DEVNULL)

    def counts(self):
        ev = self.events()
        c = {k: sum(1 for e in ev if e["event"] == k) for k in ("attempt", "accepted", "busy", "rejected", "uncertain")}
        c["accepted_unique"] = len({e["path"] for e in ev if e["event"] == "accepted"})
        return c


def expected_changes(before, after):
    exp = set()
    for p, v in after.items():
        b = before.get(p)
        gained = b is not None and v[2] and not b[2]
        if (b is None or b[0] != v[0] or b[1] != v[1] or gained) and e2e.relevant(p, gained or (b is None and v[2])):
            exp.add(p)
    return exp


def finish(env, res, ok):
    env.stop()
    if env.sc:
        env.sc.kill()
    res.update(workdir=env.w, PASS=bool(ok))
    print(json.dumps(res))
    return 0 if ok else 1


def sc_steady(a):
    env = Env(); env.start_scanner("--rate", "200"); env.start_detector()
    before = e2e.snap(env.tree); env.load("steady", duration=a.duration)
    exp = expected_changes(before, e2e.snap(env.tree)); ok = env.wait_accepted(exp, 30)
    c = env.counts(); return finish(env, {"scenario": "steady", "expected": len(exp), **c}, ok and c["busy"] == 0)


def sc_slow(a):
    env = Env(); env.start_scanner("--slow"); env.start_detector()  # 20 jobs/s scanner
    before = e2e.snap(env.tree); env.load("burst", burst_size=a.burst, burst_duration=2)
    exp = expected_changes(before, e2e.snap(env.tree)); ok = env.wait_accepted(exp, 240)
    c = env.counts(); return finish(env, {"scenario": "slow-mode", "expected": len(exp), **c}, ok and c["busy"] <= 25)


def sc_dedup(a):
    env = Env(); env.start_scanner("--rate", "200"); env.start_detector()
    base = e2e.snap(env.tree); env.wait_accepted({p for p, v in base.items() if e2e.relevant(p, v[2])}, 60)  # drain baseline first
    n0 = env.counts()["accepted"]; before = e2e.snap(env.tree)
    env.load("dedup-stress", dedup_window_ms=1500, dedup_repeats=20)
    after = e2e.snap(env.tree); exp = expected_changes(before, after); time.sleep(6)
    n = env.counts()["accepted"] - n0; writes = 20 * 5
    ev = [e for e in env.events() if e["event"] == "attempt"]
    last = {e["path"]: e for e in ev}
    fresh = all(last[p]["size"] == after[p][3] for p in exp if p in last)
    return finish(env, {"scenario": "dedup-in-window", "rewrites": writes, "paths": len(exp), "accepted_after_baseline": n,
                        "latest_version_delivered": fresh, "busy": env.counts()["busy"]}, fresh and n <= len(exp) * 3 and n >= len(exp))


def sc_genuine(a):
    env = Env(); env.start_scanner("--rate", "200"); env.start_detector()
    p = next(iter(sorted(x for x in e2e.snap(env.tree) if x.endswith(".php"))))
    for i in range(3):  # three genuine changes, each well outside the dedup window
        with open(p, "a") as f:
            f.write(f"\n// change {i}\n")
        time.sleep(float(a.window) * 2 + 1)
    env.wait_accepted({p}, 20)
    ev = [e for e in env.events() if e["event"] == "accepted" and e["path"] == p]
    final = os.stat(p)
    last_sz = [e for e in env.events() if e["event"] == "attempt" and e["path"] == p][-1]["size"]
    return finish(env, {"scenario": "genuine-changes", "accepted_for_path": len(ev), "last_sent_size": last_sz,
                        "final_size": final.st_size}, len(ev) >= 3 and last_sz == final.st_size)


def sc_outage(a):
    env = Env(); env.start_scanner("--rate", "200"); env.start_detector(DETECTOR_RATE_INITIAL=200)
    before = e2e.snap(env.tree); env.kill_scanner(); t0 = time.time()
    env.load("steady", duration=a.duration, steady_rate=600)  # changes keep coming during the outage
    while time.time() - t0 < a.outage_s:
        time.sleep(1)
    jr = sum(os.path.getsize(os.path.join(env.state, f)) for f in os.listdir(env.state)) if os.path.isdir(env.state) else 0
    env.start_scanner("--rate", "200")
    exp = expected_changes(before, e2e.snap(env.tree)); ok = env.wait_accepted(exp, 120)
    c = env.counts(); return finish(env, {"scenario": "scanner-outage", "outage_s": a.outage_s, "expected": len(exp),
                                          "state_bytes_during_outage": jr, **c}, ok)


def sc_sigkill(a):
    env = Env(); env.start_scanner("--rate", "100"); env.start_detector(DETECTOR_RATE_INITIAL=100)
    before = e2e.snap(env.tree); env.load("burst", burst_size=a.burst, burst_duration=2)
    time.sleep(1.5); env.kill9(); n_before = len(env.accepted())
    env.start_detector(DETECTOR_RATE_INITIAL=100)
    exp = expected_changes(before, e2e.snap(env.tree)); ok = env.wait_accepted(exp, 180)
    c = env.counts(); return finish(env, {"scenario": "sigkill-replay", "expected": len(exp), "accepted_before_kill": n_before, **c}, ok)


def sc_offline(a):
    env = Env(); env.start_scanner("--rate", "500"); env.start_detector(DETECTOR_RATE_INITIAL=500)
    base = e2e.snap(env.tree); relevant0 = {p for p, v in base.items() if e2e.relevant(p, v[2])}
    env.wait_accepted(relevant0, 60); env.stop()
    n0 = len(env.events()); before = e2e.snap(env.tree)
    files = sorted(p for p in before if p.endswith(".php"))
    for p in files[:5]:
        with open(p, "a") as f: f.write("\n// offline edit\n")
    new = os.path.join(os.path.dirname(files[0]), "offline_new.php"); open(new, "w").write("<?php //new\n")
    os.rename(files[6], files[6] + ".tmpx"); open(files[6], "w").write("<?php //replaced\n"); os.unlink(files[6] + ".tmpx")
    os.unlink(files[7]); deleted = files[7]
    exp = expected_changes(before, e2e.snap(env.tree))
    env.start_detector(DETECTOR_RATE_INITIAL=500); ok = env.wait_accepted(exp, 60)
    later = [e["path"] for e in env.events()[n0:] if e["event"] == "accepted"]
    unchanged_resub = [p for p in later if p not in exp]
    return finish(env, {"scenario": "offline-changes", "expected": len(exp), "accepted_after_restart": len(later),
                        "unchanged_resubmitted": len(unchanged_resub), "deleted_path_resubmitted": deleted in later}, ok and not unchanged_resub)


def sc_baseline(a):
    env = Env(); pre = e2e.snap(env.tree); exp = {p for p, v in pre.items() if e2e.relevant(p, v[2])}
    env.start_scanner("--rate", "500"); env.start_detector(DETECTOR_RATE_INITIAL=500)
    ok1 = env.wait_accepted(exp, 60); n1 = env.counts()["accepted"]; env.stop()
    env.start_detector(DETECTOR_RATE_INITIAL=500); time.sleep(8)
    n2 = env.counts()["accepted"] - n1
    return finish(env, {"scenario": "baseline", "relevant_files": len(exp), "first_start_accepted": n1, "second_start_new_accepted": n2},
                  ok1 and n2 == 0)


def sc_overflow(a):
    env = Env(); env.start_scanner("--rate", "3000"); env.start_detector(DETECTOR_RATE_INITIAL=1500, DETECTOR_RATE_MAX=3000)
    time.sleep(3)
    docroot = os.path.join(env.tree, sorted(os.listdir(env.tree))[0], "public_html")
    os.kill(env.child_pid(), signal.SIGSTOP)
    names = [f"{docroot}/ovf_{i:06d}.php" for i in range(a.burst)]
    for p in names:
        with open(p, "w") as f: f.write("x")
    os.kill(env.child_pid(), signal.SIGCONT)
    ok = env.wait_accepted(set(names), 240)
    log = open(f"{env.w}/detector.1.log").read()
    return finish(env, {"scenario": "overflow-recovery", "created": len(names), "all_recovered": ok,
                        "overflow_logged": "OVERFLOW" in log, "reconcile_logged": "reconcil" in log.lower(), **env.counts()},
                  ok and "OVERFLOW" in log)


def sc_fairness(a):
    env = Env(accounts=2, files=40); env.start_scanner("--rate", "100"); env.start_detector(DETECTOR_RATE_INITIAL=100, DETECTOR_RATE_MAX=100)
    accts = sorted(os.listdir(env.tree)); heavy = os.path.join(env.tree, accts[0], "public_html"); light = os.path.join(env.tree, accts[1], "public_html")
    hv = [f"{heavy}/h_{i:06d}.php" for i in range(a.burst)]
    for p in hv:
        with open(p, "w") as f: f.write("h")
    t_inject = time.time(); lt = [f"{light}/l_{i}.php" for i in range(5)]
    for p in lt:
        with open(p, "w") as f: f.write("l")
    ok = env.wait_accepted(set(lt), 120)
    ev = env.events(); t_l = max((e["t"] for e in ev if e["event"] == "accepted" and e["path"] in set(lt)), default=None)
    h_acc = sum(1 for e in ev if e["event"] == "accepted" and e["path"] in set(hv) and (t_l is None or e["t"] <= t_l))
    return finish(env, {"scenario": "fairness", "heavy_files": len(hv), "light_ack_latency_s": round(t_l - t_inject, 2) if t_l else None,
                        "heavy_accepted_by_then": h_acc}, ok and t_l is not None and (t_l - t_inject) < a.burst / 100 * 0.5)


def sc_disk(a):  # run inside `unshare -Urm`: tiny tmpfs for the state dir => real ENOSPC
    env = Env(); os.makedirs(env.state, exist_ok=True)
    subprocess.run(["mount", "-t", "tmpfs", "-o", "size=256k", "t", env.state], check=True)
    env.start_scanner("--rate", "10"); env.start_detector(DETECTOR_RATE_INITIAL=10, DETECTOR_RATE_MAX=10)
    env.load("burst", burst_size=a.burst, burst_duration=1)
    time.sleep(5); logs = open(f"{env.w}/detector.1.log").read()
    explicit = bool(re.search(r"(ERROR|storage|no space|ENOSPC)", logs, re.I))
    alive = env.det.poll() is None; env.stop()
    return finish(env, {"scenario": "storage-failure", "explicit_error_logged": explicit, "detector_alive": alive,
                        "silent_loss": (not explicit)}, explicit and alive)


def sc_incident(a):
    env = Env(); env.start_scanner("--rate", str(a.scanner_rate))
    if a.unconfigured: env.start_detector()  # pacer defaults only: no operator-supplied scanner rate
    else: env.start_detector(DETECTOR_RATE_INITIAL=a.scanner_rate, DETECTOR_RATE_MAX=a.scanner_rate)
    before = e2e.snap(env.tree); t0 = time.time(); env.load("incident", burst_size=a.burst, burst_duration=2, duration=12)
    t_load = time.time(); exp = expected_changes(before, e2e.snap(env.tree)); ok = env.wait_accepted(exp, a.timeout)
    res = {"scenario": "incident", "expected": len(exp), "drain_s_after_load": round(time.time() - t_load, 1), **env.counts()}
    try:
        pid = env.child_pid(); res["peak_rss_mb"] = round(int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{pid}/status").read()).group(1)) / 1024, 1)
        f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); res["cpu_s"] = round((int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK"), 2)
    except Exception as e:
        res["res_err"] = str(e)
    res["state_dir_bytes"] = sum(os.path.getsize(os.path.join(env.state, f)) for f in os.listdir(env.state)) if os.path.isdir(env.state) else 0
    env.stop(); fs = re.findall(r"final-stats (.*)", open(f"{env.w}/detector.1.log").read()); res["final_stats"] = fs[-1] if fs else None
    return finish(env, res, ok)


SC = {k[3:]: v for k, v in globals().items() if k.startswith("sc_")}

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("scenario", choices=sorted(SC))
    ap.add_argument("--duration", type=float, default=20); ap.add_argument("--burst", type=int, default=3000)
    ap.add_argument("--outage-s", type=float, default=150); ap.add_argument("--window", type=float, default=2.0)
    ap.add_argument("--scanner-rate", type=int, default=200); ap.add_argument("--unconfigured", action="store_true"); ap.add_argument("--timeout", type=float, default=300)
    a = ap.parse_args(); sys.exit(SC[a.scenario](a))
