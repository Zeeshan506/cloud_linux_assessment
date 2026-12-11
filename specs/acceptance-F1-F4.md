# Acceptance report for human sign-off (T+47, 2026-12-12 ~02:13)
Branches: `detector-work` (package repo, commit see git log) and `assessment-docs`. Scored points stay 0/110 until you accept.
QA = independent read-only sdd-qa agents (they did not write the code). Evidence = what they ran, not claims.

| AC | W | Verdict (QA) | Evidence |
|----|---|--------------|----------|
| 01 create | 5 | PASS | QA F3: new file -> "created"; e2e steady/burst 0 missing |
| 02 modify + atomic replace | 5 | PASS | append -> modified; tmp+rename -> replaced |
| 03 moved-in files | 5 | PASS | mv into public_html |
| 04 moved-in dir contents | 5 | PASS | tree of 8 files, .log skipped; F2 tests both backends |
| 05 dynamic accounts/dirs | 5 | PASS | mkdir -p u9998/public_html/q/r && write in one command |
| 06 inclusion/exclusion | 5 | PASS | all ext, *.htaccess, noise skipped, outside-docroot skipped; filter unit tests |
| 07 +x overrides exclusions | 5 | PASS | chmod +x on cache/x.log submitted; utime on already +x file: 0 jobs |
| 08 case-insensitive | 5 | PASS | FILE.PHP, a.PhP, B.HTACCESS |
| 09 hardlinks independent | 5 | PASS | write via h2 -> job for h2 only |
| 10 external symlinks | 5 | PASS | evil.php -> /etc/passwd not submitted |
| 11 job metadata | 5 | PASS (wire-level: 23,883 proxied lines, 0 invalid, last line per path == final size/mtime) |
| 12 persistent unix socket | 5 | PASS | one connection (Connects:1 in steady) |
| 13 busy not lost | 5 | PASS | real stub: ~4.9k busy, all 20000 eventually accepted; real busy acks captured |
| 14 reconnect + retry | 5 | PASS | scanner killed mid-burst, 0 lost, Connects:3 |
| 15 missing/invalid paths | 5 | PASS | create-then-delete x50 -> 0 jobs, no crash |
| 16 overflow reported | 5 | PASS for inotify (real kernel overflow: SIGSTOP + 40k files -> WARNING + counter=1, detector kept working); fanotify overflow UNTESTED -> keep PARTIAL until priv_e2e.sh runs |
| 17 ~2s normal latency | 5 | PASS | steady p95 1.4 ms, max 0.59 s |
| 18 runs in supplied env | 5 | PARTIAL | runs natively against unmodified fixtures + official packaging path; Docker/ext4 fanotify e2e needs your sudo run (priv_e2e.sh) |
| 19 architecture docs | 5 | PENDING | detector/docs/ARCHITECTURE.md drafted; final review in F6 |
| 20 partial-write avoidance | 3 | IMPLEMENTED, QA touched settle path only | create waits <=500 ms for close-write |
| 21 duplicate reduction | 3 | MEASURED | 50k incident: 47,580 queued -> 23,883 attempts -> 16,216 accepted (1,057 accepted duplicates over 15,159 unique paths) |
| 22 resources | 3 | MEASURED | 50k incident: peak RSS 15.9 MB, CPU 12.5 s, queue high-water 13,840, 0 overflows, drain 65.7 s (scanner-bound) |
| 23 reproducible tests | 3 | IMPLEMENTED | go test ./... ; tests/e2e.py; tools/verify_submission.sh |

Known gaps: fanotify only tested on tmpfs (userns); XFS/overlayfs untested; scanner flap-drop undetectable; unbounded queue; no persistence; reason heuristic.
Requested from you: (1) accept/reject F1, F2, F3 (per AC above); (2) optionally run `sh <scratchpad>/priv_e2e.sh` for fanotify-on-ext4 e2e evidence (sudo).

## Update T+60 (after human review)
Oracle now sha256+inode; delivery measured on accepted acks; exec-seeding race fixed + test; wire-level AC-11 check; real overflow e2e; resource experiment complete. Candidate points (NOT awarded until you accept): A 01-15,17 = 80, +AC-16 (inotify) 5 = 85 if you accept the inotify scope; AC-18 partial (ext4 fanotify e2e pending: priv_e2e.sh), AC-19 docs final review pending; B 20-23 = 12 candidate.
