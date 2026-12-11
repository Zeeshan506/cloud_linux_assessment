# Phase 0 — baseline & backend decision
Source: context doc §10 + package contract (RUNBOOK, detector/README) + R1/R1b replans. Written T+11.
Goal: smallest reproducible baseline; evidence-based backend decision; no feature code except shared interfaces.
## Requirements
- R0.1 Package inspected, fixtures untouched, entrypoints/protocol documented.
- R0.2 Reproducible local env: small seed (dry-run first), scanner, load generator run from ./work.
- R0.3 Scanner protocol verified manually (ack, busy/bad_request, async verdict on same conn).
- R0.4 Toolchain/arch verified: Go static build offline; patch-delivery of binary verified.
- R0.5 fanotify (FS mark, DFID_NAME) and inotify probed: create/close-write/rename/dir-move/chmod/hardlink/overflow/queue limits, on tmpfs-userns, ext4 loop, privileged docker bind mount.
- R0.6 Backend decision + limitations recorded (ENGINEERING_DECISIONS.md).
- R0.7 Shared interfaces (Event, Job, Backend, Queue, Scanner) fixed so F1/F2 can proceed in parallel.
## Non-goals
Feature logic, optimisation, startup scan, XFS testing (no mkfs.xfs; documented gap).
## Acceptance criteria
- AC-P0.1 Given the package tarball, when extracted into an empty dir, then fixtures hash-equal to git HEAD (`git status` clean in package).
- AC-P0.2 Given seed --dry-run then small seed, when scanner is started, then socket exists and a hand-sent job gets {accepted:true} then {verdict}.
- AC-P0.3 Given a malformed job, then {accepted:false,reason:bad_request}; given full queue, reason:busy observed or documented unreachable.
- AC-P0.4 `CGO_ENABLED=0 go build` yields static ELF; supplied make-submission.sh output applies with git apply in a fresh clone and run.sh starts the binary.
- AC-P0.5 Probe results for each backend/topology recorded with pass/fail per event type; gaps listed.
- AC-P0.6 Backend decision entry with evidence and rejected alternative.
- AC-P0.7 `go vet ./...` and `go build ./...` pass on interface skeleton.
## Edge cases
Unprivileged host, docker down (needs human sudo); btrfs host fs; XFS untested.
## Open questions
Grader arch (assume amd64+arm64 shipped); grader privilege (assume privileged, keep inotify fallback).
