# Mission (rev 2, replan R1)
Detect relevant file changes under $SEED_TREE and submit one NDJSON job per change to the scanner
UNIX socket $SCANNER_SOCKET. Correctness > efficiency; a missed change is worse than a duplicate.
Deliverable: detector/ (run.sh + code + docs) inside the supplied package, graded via submission.patch.
Precedence: package contract (run.sh, env vars, protocol, patch scope) > confirmed PO answers > context doc.
Stakeholders: PO, CloudLinux eng, hosting admins/customers, scanner service, evaluator.
Phase 1 exclusions: startup scan, downtime recovery, persistent queue, verdict consumption, overflow reconciliation.
