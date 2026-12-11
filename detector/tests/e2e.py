#!/usr/bin/env python3
"""End-to-end check against the UNMODIFIED package fixtures (seed, scanner, load generator).

Independent ground truth (not the reviewer oracle): stat+sha256 snapshot before/after the load run.
A relevant path is *expected* if it is new, its content hash changed, its inode changed (atomic
replace) or it gained an exec bit. mtime/atime-only changes are metadata noise and do not count.
A wire proxy sits between the detector and the real scanner and records the exact bytes sent, which
are validated (fields, types, units) and compared with the final on-disk state.

Counters are kept apart: kernel/ingested events and queued jobs come from the detector's final-stats
log line; attempts/accepted/busy/rejected/uncertain from DETECTOR_JOBLOG (one line per outcome).
Latency is reported twice: observed->first-send and observed->scanner-ack.

usage: e2e.py [--scenario steady|burst|incident|dedup-stress|idle] [--duration N] [--burst-size N] [--settle MAXSECS]
"""
import argparse, hashlib, json, os, re, signal, socket, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
DET = os.path.dirname(HERE)
PKG = os.path.dirname(DET)
REL = re.compile(r"(\.(php|phtml|php5|phar|inc|js|html|htm)|\.htaccess)$", re.I)
EXCL_DIR = {"cache", "tmp", "sessions", "session", ".cache"}
REASONS = {"created", "modified", "replaced"}


def relevant(path, isexec):
    segs = path.split("/")
    if "public_html" not in segs:
        return False
    if isexec:
        return True
    below = segs[segs.index("public_html") + 1:-1]
    if any(s in EXCL_DIR for s in below):
        return False
    return bool(REL.search(segs[-1]))


def snap(root):
    out = {}
    for d, _, fn in os.walk(root):
        for f in fn:
            p = os.path.join(d, f)
            try:
                st = os.lstat(p)
                if not (st.st_mode & 0o170000 == 0o100000):
                    continue
                h = hashlib.sha256(open(p, "rb").read()).hexdigest()
            except OSError:
                continue
            out[p] = (st.st_ino, h, bool(st.st_mode & 0o111), st.st_size, st.st_mtime)
    return out


class WireProxy:
    """Transparent AF_UNIX proxy that records every line the detector sends upstream."""

    def __init__(self, listen, upstream):
        self.listen, self.upstream, self.lines, self.conns = listen, upstream, [], 0
        self.srv = socket.socket(socket.AF_UNIX)
        self.srv.bind(listen)
        self.srv.listen(8)
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                c, _ = self.srv.accept()
            except OSError:
                return
            self.conns += 1
            try:
                u = socket.socket(socket.AF_UNIX)
                u.connect(self.upstream)
            except OSError:
                c.close()
                continue
            threading.Thread(target=self._up, args=(c, u), daemon=True).start()
            threading.Thread(target=self._down, args=(u, c), daemon=True).start()

    def _up(self, c, u):
        buf = b""
        try:
            while True:
                d = c.recv(65536)
                if not d:
                    break
                buf += d
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    self.lines.append(line)
                u.sendall(d)
        except OSError:
            pass
        finally:
            for s in (c, u):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def _down(self, u, c):
        try:
            while True:
                d = u.recv(65536)
                if not d:
                    break
                c.sendall(d)
        except OSError:
            pass
        finally:
            for s in (u, c):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass


def pct(v, q):
    return round(v[int(q * (len(v) - 1))], 3) if v else None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default="steady")
    ap.add_argument("--duration", type=float, default=20)
    ap.add_argument("--burst-size", type=int, default=2000)
    ap.add_argument("--accounts", type=int, default=3)
    ap.add_argument("--files", type=int, default=60)
    ap.add_argument("--rate", type=int, default=200)
    ap.add_argument("--settle", type=float, default=30, help="max seconds to wait for the backlog to drain")
    a = ap.parse_args()
    w = tempfile.mkdtemp(prefix="e2e.")
    tree, sock, psock = f"{w}/home", f"{w}/run/scanner/intake.sock", f"{w}/proxy.sock"
    man, jl = f"{w}/seed.json", f"{w}/jobs.ndjson"
    ch = [sys.executable, "-I", f"{PKG}/challenge"]
    subprocess.run(ch + ["seed", "--root", tree, "--accounts", str(a.accounts), "--files-per-account", str(a.files),
                         "--seed", "0", "--manifest", man], check=True, stdout=subprocess.DEVNULL)
    sc = subprocess.Popen(ch + ["scanner", "--socket", sock, "--rate", str(a.rate)], stderr=open(f"{w}/scanner.log", "w"))
    for _ in range(50):
        if os.path.exists(sock):
            break
        time.sleep(0.1)
    proxy = WireProxy(psock, sock)
    env = dict(os.environ, SEED_TREE=tree, SCANNER_SOCKET=psock, DETECTOR_JOBLOG=jl)
    det = subprocess.Popen([f"{DET}/run.sh"], env=env, stderr=open(f"{w}/detector.log", "w"))
    time.sleep(2)  # let watches install and exec inventory finish
    before = snap(tree)
    subprocess.run(ch + ["load", "--manifest", man, "--scenario", a.scenario, "--duration", str(a.duration),
                         "--burst-size", str(a.burst_size), "--burst-duration", "2"], check=True)
    load_end = time.time()
    after = snap(tree)
    expected = set()
    for p, v in after.items():
        b = before.get(p)
        gained_x = b is not None and v[2] and not b[2]
        new_exec = b is None and v[2]
        changed = b is None or b[0] != v[0] or b[1] != v[1] or gained_x
        if changed and relevant(p, gained_x or new_exec):
            expected.add(p)

    def read_log():
        try:
            return [json.loads(l) for l in open(jl) if l.strip()]
        except (OSError, ValueError):
            return []

    # wait for the backlog to drain: every expected path accepted, then 2s quiet; bounded by --settle
    t_stop = time.time() + a.settle
    last_n, quiet_since = -1, time.time()
    while time.time() < t_stop:
        ev = read_log()
        acc = {e["path"] for e in ev if e["event"] == "accepted"}
        if len(ev) != last_n:
            last_n, quiet_since = len(ev), time.time()
        if expected <= acc and time.time() - quiet_since > 2:
            break
        time.sleep(0.5)
    ev = read_log()
    res = {}
    try:  # resource evidence: peak RSS + CPU seconds of the detector process (child of run.sh)
        pid = int(subprocess.run(["pgrep", "-P", str(det.pid), "-f", "detector"], capture_output=True, text=True).stdout.split()[0])
        res["peak_rss_mb"] = round(int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{pid}/status").read()).group(1)) / 1024, 1)
        f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
        res["cpu_s"] = round((int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK"), 2)
    except Exception as e:
        res["res_err"] = str(e)
    det.send_signal(signal.SIGTERM)
    try:
        det.wait(15)
    except subprocess.TimeoutExpired:
        det.kill()
    sc.terminate()
    dlog = open(f"{w}/detector.log").read()
    backend = re.findall(r"backend=(\w+)", dlog)
    fs = re.findall(r"final-stats (.*)", dlog)

    cnt = {k: sum(1 for e in ev if e["event"] == k) for k in ("attempt", "accepted", "busy", "rejected", "uncertain")}
    acc_paths = {e["path"] for e in ev if e["event"] == "accepted"}
    att_paths = {e["path"] for e in ev if e["event"] == "attempt"}
    missing_accepted = sorted(expected - acc_paths)
    missing_attempted = sorted(expected - att_paths)
    noise = sorted(p for p in att_paths if p in after and not relevant(p, after[p][2]))
    first_att, first_acc = {}, {}
    for e in ev:
        k = (e["path"], e["observed_at"])
        if e["event"] == "attempt":
            first_att.setdefault(k, e["t"])
        elif e["event"] == "accepted":
            first_acc.setdefault(k, e["t"])
    l_send = sorted(first_att[k] - k[1] for k in first_att)
    l_ack = sorted(first_acc[k] - k[1] for k in first_acc)
    drain = round(max((e["t"] for e in ev if e["event"] == "accepted"), default=load_end) - load_end, 2)

    # wire-level validation
    bad, last = [], {}
    for raw in proxy.lines:
        try:
            j = json.loads(raw)
            ok = (set(j) == {"path", "reason", "size", "mtime", "observed_at"} and isinstance(j["path"], str)
                  and j["path"].startswith("/") and j["reason"] in REASONS and isinstance(j["size"], int)
                  and isinstance(j["mtime"], float) and isinstance(j["observed_at"], float)
                  and 1e9 < j["mtime"] < 4e9 and 1e9 < j["observed_at"] < 4e9)
            if not ok:
                bad.append(raw[:120].decode(errors="replace"))
            last[j["path"]] = j
        except ValueError:
            bad.append(raw[:120].decode(errors="replace"))
    stale = 0
    for p, j in last.items():
        v = after.get(p)
        if v is not None and (j["size"] != v[3] or abs(j["mtime"] - v[4]) > 0.001):
            stale += 1

    out = {"scenario": a.scenario, "backend": backend[0] if backend else None,
           "expected_changes": len(expected), "missing_attempted": len(missing_attempted),
           "missing_accepted": len(missing_accepted), "noise_paths": len(noise),
           "attempts": cnt["attempt"], "accepted": cnt["accepted"], "busy": cnt["busy"], "rejected": cnt["rejected"],
           "uncertain": cnt["uncertain"], "accepted_unique_paths": len(acc_paths),
           "dup_accepted": cnt["accepted"] - len(acc_paths),
           "lat_obs_to_send_p50_p95_max": [pct(l_send, .5), pct(l_send, .95), pct(l_send, 1)],
           "lat_obs_to_ack_p50_p95_max": [pct(l_ack, .5), pct(l_ack, .95), pct(l_ack, 1)],
           "backlog_drain_s": max(drain, 0), "wire_lines": len(proxy.lines), "wire_invalid": len(bad),
           "wire_final_state_mismatch": stale, "proxy_conns": proxy.conns, "workdir": w, **res}
    if fs:
        out["detector_final_stats"] = fs[-1]
    print(json.dumps(out))
    for tag, lst in (("MISSING_ACCEPTED", missing_accepted), ("NOISE", noise), ("WIRE_BAD", bad)):
        for m in lst[:10]:
            print(tag, m)
    return 1 if (missing_accepted or noise or bad or stale) else 0


if __name__ == "__main__":
    sys.exit(main())
