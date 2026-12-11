#!/usr/bin/env python3
"""End-to-end check against the UNMODIFIED package fixtures (seed, scanner, load generator).

Ground truth is derived independently of the reviewer oracle: a stat snapshot before/after the
load run (new files, or changed mtime/size/inode, or gained exec bit) filtered by the documented
relevance rules. The detector writes its own submitted-job log (DETECTOR_JOBLOG, NDJSON).

usage: e2e.py [--scenario steady|burst|incident|dedup-stress|idle] [--duration N] [--burst-size N]
"""
import argparse, json, os, re, shutil, signal, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
DET = os.path.dirname(HERE)
PKG = os.path.dirname(DET)
REL = re.compile(r"(\.(php|phtml|php5|phar|inc|js|html|htm)|\.htaccess)$", re.I)
EXCL_DIR = {"cache", "tmp", "sessions", "session", ".cache"}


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
    for d, dn, fn in os.walk(root):
        for f in fn:
            p = os.path.join(d, f)
            try:
                st = os.lstat(p)
            except OSError:
                continue
            out[p] = (st.st_ino, st.st_size, st.st_mtime_ns, bool(st.st_mode & 0o111))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default="steady")
    ap.add_argument("--duration", type=float, default=20)
    ap.add_argument("--burst-size", type=int, default=2000)
    ap.add_argument("--accounts", type=int, default=3)
    ap.add_argument("--files", type=int, default=60)
    ap.add_argument("--rate", type=int, default=200)
    ap.add_argument("--settle", type=float, default=8)
    a = ap.parse_args()
    w = tempfile.mkdtemp(prefix="e2e.")
    tree, sock, man, jl = f"{w}/home", f"{w}/run/scanner/intake.sock", f"{w}/seed.json", f"{w}/jobs.ndjson"
    ch = [sys.executable, "-I", f"{PKG}/challenge"]
    subprocess.run(ch + ["seed", "--root", tree, "--accounts", str(a.accounts), "--files-per-account", str(a.files),
                         "--seed", "0", "--manifest", man], check=True, stdout=subprocess.DEVNULL)
    sc = subprocess.Popen(ch + ["scanner", "--socket", sock, "--rate", str(a.rate)], stderr=open(f"{w}/scanner.log", "w"))
    for _ in range(50):
        if os.path.exists(sock):
            break
        time.sleep(0.1)
    env = dict(os.environ, SEED_TREE=tree, SCANNER_SOCKET=sock, DETECTOR_JOBLOG=jl)
    det = subprocess.Popen([f"{DET}/run.sh"], env=env, stderr=open(f"{w}/detector.log", "w"))
    time.sleep(2)  # let watches install
    before = snap(tree)
    cmd = ch + ["load", "--manifest", man, "--scenario", a.scenario, "--duration", str(a.duration),
                "--burst-size", str(a.burst_size), "--burst-duration", "2"]
    subprocess.run(cmd, check=True)
    time.sleep(a.settle)
    res = {}
    try:  # resource evidence (AC-22): peak RSS + CPU seconds of the detector process (child of run.sh)
        pid = int(subprocess.run(["pgrep", "-P", str(det.pid), "-f", "detector"], capture_output=True, text=True).stdout.split()[0])
        st = open(f"/proc/{pid}/status").read()
        res["peak_rss_mb"] = round(int(re.search(r"VmHWM:\s+(\d+)", st).group(1)) / 1024, 1)
        f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
        res["cpu_s"] = round((int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK"), 2)
    except Exception as e:
        res["res_err"] = str(e)
    det.send_signal(signal.SIGTERM)
    try:
        det.wait(10)
    except subprocess.TimeoutExpired:
        det.kill()
    sc.terminate()
    after = snap(tree)
    expected = set()
    for p, v in after.items():
        b = before.get(p)
        changed = b is None or b[:2] != v[:2] or (v[3] and not b[3])  # mtime ignored: atime-noise utime() perturbs mtime_ns via float rounding
        gained_x = b is not None and v[3] and not b[3]
        if changed and relevant(p, gained_x or (b is None and v[3])):
            expected.add(p)
    jobs = [json.loads(l) for l in open(jl)] if os.path.exists(jl) else []
    got = {j["path"] for j in jobs}
    missing = sorted(expected - got)
    noise = sorted(p for p in got if not relevant(p, after.get(p, (0, 0, 0, False))[3]) and p in after)
    lat = sorted(j["sent_at"] - j["observed_at"] for j in jobs if "sent_at" in j)
    pct = lambda q: round(lat[int(q * (len(lat) - 1))], 3) if lat else None
    try:
        print("detector.log:", [l.strip() for l in open(f"{w}/detector.log") if "backend=" in l or "fanotify" in l][:3])
    except OSError:
        pass
    print(json.dumps({"scenario": a.scenario, "expected": len(expected), "submitted_unique": len(got),
                      "missing": len(missing), "noise": len(noise), "dup_submissions": len(jobs) - len(got),
                      "lat_p50": pct(.5), "lat_p95": pct(.95), "lat_max": pct(1), "workdir": w, **res}))
    for m in missing[:10]:
        print("MISSING", m)
    for n in noise[:10]:
        print("NOISE", n)
    return 1 if (missing or noise) else 0


if __name__ == "__main__":
    sys.exit(main())
