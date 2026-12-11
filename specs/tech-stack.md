# Tech stack (rev 2, replan R1) — provisional until Phase 0 evidence
- Go (stdlib only, CGO_ENABLED=0 static, linux/amd64) primary for detection/filter/queue/scanner client. Python3 (stdlib) for tests/bench tools only. See D-011..013.
- Entry: detector/run.sh (POSIX sh, executable) -> exec static Go binary (bin/detector, else decode bin/detector.b64 via python3, else go build). Patch generated with --binary and verified by git apply in fresh clone. Env: SEED_TREE, SCANNER_SOCKET. No hardcoded /home.
- Backend: fanotify via Go syscall (provisional); inotify fallback. Chosen by Phase 0 probes AND by what works unprivileged/in grader.
- Scanner: single persistent AF_UNIX connection, NDJSON, acks {path,accepted[,reason]} and verdicts {path,verdict} on the same stream; distinguish by 'accepted' vs 'verdict' key; bad_request is a third ack.
- Timestamps: fractional unix seconds (float). Fields: path, reason(created|modified|replaced), size, mtime, observed_at.
- Tests: go test + python3 integration/bench scripts against package fixtures. Fixtures untouched; workdir outside package (./work).
- Layout: detector/{run.sh,README.md,docs/,go.mod,cmd/detector,internal/{events,discovery,filter,queue,scanner},bin/detector.b64,tests/*.py}
- Rejected: Python-only core (human decision D-011), third-party deps.
