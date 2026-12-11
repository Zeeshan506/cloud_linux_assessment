# Phase 2 acceptance report (for human sign-off) — candidate score, NOT awarded until you accept
Build: detector-p2 b902dad (binaries 7b653b3) (merged W1+W2+W3 + QA fixes). Phase 1 record is separate (tag phase1-accepted; internal 102/110).
QA = independent read-only sdd-qa agents. E2E evidence = scanner-ACCEPTED acks vs sha256/inode/exec ground truth (specs/evidence/phase2/final_build_9c36726/*.out).

| ID | W | Verdict | Evidence |
|----|---|---------|----------|
| P2-01 durable journal, crash-consistent | 5 | PASS | QA: 65 real SIGKILLs (25 mid-snapshot) 0 lost/resurrected; e2e sigkill 1,002/1,002 accepted |
| P2-02 version-aware dedup | 5 | PASS | QA unit/adversarial; e2e dedup (100 rewrites -> 5 accepted, latest delivered), genuine 3/3, older-ack rule + SentVer tests |
| P2-03 adaptive pacing, zero busy at stable capacity | 5 | PASS with stated scope | 0 busy with DETECTOR_RATE_MAX=configured rate (50k incident, slow mode); unconfigured defaults: 1 probing episode in 20k run, none lost; unannounced capacity drop => retained + throttled (not claimed impossible). Final pacer re-QA: PARTIAL PASS, no blocker (token-bucket burst of 5 means the zero-busy claim rests on the scanner's intake slack; comment/code mismatch on 'forgotten' ceiling fixed in docs) |
| P2-04 round-robin fairness | 5 | PASS | QA 100k vs 1 -> light served 2nd lease; e2e: light account acknowledged in 2.1 s behind 6,000 |
| P2-05 baseline + restart reconcile | 5 | PASS | e2e baseline 192 then 0 on restart (also default state dir); offline 7/7, 0 unchanged resubmitted |
| P2-06 overflow reconciliation | 5 | PASS (inotify) | real overflow (40k files while detector stopped) all recovered; QA found/fixed stale-walk ordering; fanotify overflow untested |
| P2-07 scanner outage | 5 | PASS | 240 s outage x2 builds: all 186 changed paths accepted, 0 lost, no reconnect storm |
| P2-08 explicit storage failure | 5 | PASS | real ENOSPC (256 KB tmpfs): ERROR logged, detector alive, work in memory; QA injected EIO/ENOSPC; state dir inside tree refused |
| P2-09 submission + rationale | 5 | READY (human submits) | D-021 workflow on detector-p2 b902dad: patch 136,239 lines, 0 binary hunks, applied to fresh d15f70f clone, tree identical, binaries rebuild identically, Phase-1 e2e + baseline + offline + SIGKILL pass on the patched tree; specs/phase2/RATIONALE.md |
| P2-10 resources | 3 | MEASURED | 50k incident peak RSS 27.7 MB, CPU 14.3 s, journal 8.4 MB; ~450 B/path index (QA at 1M paths) |
| P2-11 compaction | 3 | PASS (limits) | bounded journal; stall ~114 ms at 200k paths, ~0.8 s at 1M (documented) |
| P2-12 dedup tuning | 3 | PARTIAL | default 2 s justified by workload; no sweep of other windows |
| P2-13 diagnostics | 3 | PASS | stats/final-stats line: store, client, pacer, reconcile, health |
| P2-14 polish | 1 | not assessed | |
Candidate: A 8x5=40 (+P2-09 pending 5), B ~12, denominator 58. Known gaps: XFS/arm64/fanotify-on-ext4 e2e unverified; unbounded RAM index; reconcile recovers only latest versions.

## Addendum T+115
* Live-change latency (steady): obs->send p50 2.00 s / p95 2.06 s = the 2 s dedup window; baseline items now lower priority than live changes (Change.Priority). P2-12 stays PARTIAL.
* Final-build evidence: specs/evidence/phase2/final_build_7b653b3/ (all scenarios PASS incl. 50k incident: 0 missed, 0 busy, 15,479 accepted, RSS 27.7 MB).
* Integration re-QA (DeletedAt, Baseline, per-root state dir, Close error) FIXED; root-file robustness added after QA finding.
