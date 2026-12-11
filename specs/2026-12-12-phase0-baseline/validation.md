# Validation — Phase 0 (no PASS pre-filled)
| AC | automated | manual | result |
| P0.1 | cd pkg && git status --porcelain | expect empty (detector/ untracked only after work) | Pending |
| P0.2 | python3 pkg/challenge scanner ...; send job via python socket | ack+verdict | Pending (observed once at T+5; formal run pending) |
| P0.3 | send {"path":"/x","reason":"bogus"} ; flood w/ --queue-size 1 | bad_request / busy | bad_request seen; busy Pending |
| P0.4 (skeleton evidence, PASS-candidate; final re-verify in F6) | CGO_ENABLED=0 go build; file | scratch clone: make-submission.sh -> git apply -> run.sh | Pending |
| P0.5 | probe_fan.py/probe_ev2.py outputs | per topology table in docs/BASELINE.md | tmpfs-userns done; rest Pending |
| P0.6 | - | decision entry exists | Pending |
| P0.7 | go vet ./... && go build ./... | - | Pending |
Evidence recorded T+24 (awaiting independent QA verdict): P0.1 clean; P0.2 ack+verdict observed; P0.3 bad_request observed, busy pending (F1 test); P0.4 skeleton round-trip OK; P0.5 tmpfs-userns+ext4+btrfs+docker done, XFS gap; P0.6 D-014/D-018; P0.7 vet+build OK.
Independent QA: Pending. Manual acceptance: Pending.
