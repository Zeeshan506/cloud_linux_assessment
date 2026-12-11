#!/usr/bin/env python3
"""Real kernel-queue overflow, end to end (AC-16): SIGSTOP the detector so nobody drains the kernel
event queue, create far more events than max_queued_events, SIGCONT, and require that the overflow is
reported (WARNING + counter). Backend is whatever the detector selects (inotify unprivileged)."""
import json, os, re, signal, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
DET = os.path.dirname(HERE)
PKG = os.path.dirname(DET)
N = int(sys.argv[1]) if len(sys.argv) > 1 else 40000

w = tempfile.mkdtemp(prefix="ovf.")
tree, sock = f"{w}/home", f"{w}/run/scanner/intake.sock"
ch = [sys.executable, "-I", f"{PKG}/challenge"]
subprocess.run(ch + ["seed", "--root", tree, "--accounts", "2", "--files-per-account", "30", "--seed", "0",
                     "--manifest", f"{w}/seed.json"], check=True, stdout=subprocess.DEVNULL)
sc = subprocess.Popen(ch + ["scanner", "--socket", sock, "--rate", "2000"], stderr=open(f"{w}/scanner.log", "w"))
while not os.path.exists(sock):
    time.sleep(0.1)
env = dict(os.environ, SEED_TREE=tree, SCANNER_SOCKET=sock, DETECTOR_JOBLOG=f"{w}/jobs.ndjson")
det = subprocess.Popen([f"{DET}/run.sh"], env=env, stderr=open(f"{w}/detector.log", "w"))
time.sleep(2)
pid = int(subprocess.run(["pgrep", "-P", str(det.pid), "-f", "detector"], capture_output=True, text=True).stdout.split()[0])
docroot = next(os.path.join(tree, d, "public_html") for d in sorted(os.listdir(tree)))
os.kill(pid, signal.SIGSTOP)
t = time.time()
for i in range(N):
    with open(f"{docroot}/ovf_{i:06d}.php", "w") as f:
        f.write("x")
print(f"created {N} files in {time.time()-t:.1f}s while detector stopped")
os.kill(pid, signal.SIGCONT)
time.sleep(8)
with open(f"{docroot}/after_overflow.php", "w") as f:  # still alive and detecting after the overflow
    f.write("y")
time.sleep(4)
det.send_signal(signal.SIGTERM)
det.wait(20)
sc.terminate()
log = open(f"{w}/detector.log").read()
ev = [json.loads(l) for l in open(f"{w}/jobs.ndjson") if l.strip()]
acc = {e["path"] for e in ev if e["event"] == "accepted"}
m = re.findall(r"overflows=(\d+)", log)
r = {"N": N, "warning_logged": "OVERFLOW" in log, "overflows_counter": int(m[-1]) if m else None,
     "accepted_of_N": sum(1 for i in range(N) if f"{docroot}/ovf_{i:06d}.php" in acc),
     "post_overflow_file_detected": f"{docroot}/after_overflow.php" in acc, "workdir": w}
print(json.dumps(r))
sys.exit(0 if r["warning_logged"] and (r["overflows_counter"] or 0) >= 1 and r["post_overflow_file_detected"] else 1)
