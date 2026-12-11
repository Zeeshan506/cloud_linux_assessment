# Plan — Phase 0 (tier A, 5 pts each)
| ID | AC | min | dep | done | evidence |
| T0.1 inspect package, extract, fixtures clean | P0.1 | 5 | - | [x] | git status clean in pkg |
| T0.2 seed dry-run/small, scanner, manual protocol | P0.2,P0.3 | 8 | T0.1 | [x] partial | ack/bad_request/verdict seen; busy not yet |
| T0.3 Go static build + patch delivery test | P0.4 | 10 | T0.1 | [x] | supplied make-submission.sh -> git apply (fresh clone) -> run.sh OK; D-012b/017 |
| T0.4 fanotify probes tmpfs-userns | P0.5 | 10 | - | [x] | probe_ev2 output, D-008/009 |
| T0.5 privileged probes (ext4, docker bind, host root, UNLIMITED_QUEUE) | P0.5 | 10 | human sudo | [x] | priv_probe.out, D-018 |
| T0.6 inotify probe: overflow, watch limit | P0.5 | 8 | - | [x] | D-016 (new-dir race: F2 test) |
| T0.7 interface skeleton, go vet | P0.7 | 10 | T0.3 | [x] | commit eaba9f7, vet+build OK |
| T0.8 backend decision + docs | P0.6 | 5 | T0.5,T0.6 | [x] | D-014,D-018 |
Deferred: XFS.
