# Phase 2 roadmap (sdd-replan R2) — brownfield on Phase 1 (tag phase1-accepted, internal score 102/110, kept separate)
Clock: last official checkpoint T+66 = local 02:28 (local T0 01:26:49 runs ~5 min behind official). Official deadline = now+114 min ~ local 04:22.
Targets (official): Phase 2 integration freeze T+115; verification T+115-125; submit-ready T+130 (human submits); remaining ~45 min reserved for Phase 3.
Weights A=5 B=3 C=1 -> denominator 9x5 + 4x3 + 1x1 = 58. Points only after QA + human acceptance.

| ID | Pri | Acceptance criterion (observable) | Owner |
|----|-----|-----------------------------------|-------|
| P2-01 | A | Pending changes are journaled durably (group-commit fsync <=50ms) before being considered retained; SIGKILL+restart replays every un-acked pending job; ack+removal crash-consistent | W1 |
| P2-02 | A | Version-aware per-path dedup (window default 2s, env DETECTOR_DEDUP_WINDOW): N rewrites inside window -> 1 job with the LATEST version; a change after send is never lost; ack of an older version never clears a newer pending one; same content at different paths independent | W1 |
| P2-03 | A | Adaptive pacing: configurable conservative start (DETECTOR_RATE_INITIAL), bounded in-flight, additive increase / multiplicative decrease on unexpected busy; busy job retained durably + retried; zero busy at stable capacity; slow-mode and capacity-drop tests | W2 |
| P2-04 | A | Round-robin fairness across accounts: a heavy account cannot starve a light one; dedup delays/busy retries of one account do not block others | W1(+W2 uses) |
| P2-05 | A | First launch without inventory submits every existing relevant file; later launches reconcile vs persisted inventory: unchanged not resubmitted, changed/new submitted, deleted forgotten; offline changes recovered | W3 |
| P2-06 | A | Kernel overflow triggers reconciliation (real overflow test); live events during a walk are never overwritten by stale walk results; second overflow during reconcile re-arms it; no overlapping full walks | W3 |
| P2-07 | A | Scanner outage of several minutes: jobs retained on disk, delivered after recovery, no loss, no reconnect storm | W2+int |
| P2-08 | A | Storage failure (ENOSPC/EIO/unwritable dir) is explicit: ERROR log + health flag + counter, work kept in memory and persistence retried, never silent loss; state dir never inside SEED_TREE (no recursion) | W1 |
| P2-09 | A | Phase 2 submission verified (D-021 workflow vs d15f70f) + rationale with the 4 mandatory parts | orchestrator |
| P2-10 | B | Resource measurements (RSS, CPU, disk, journal size) at 50k incident | orch |
| P2-11 | B | Journal compaction/maintenance (snapshot + truncate, bounded growth) | W1 |
| P2-12 | B | Dedup-window tuning evidence (default justified with measurements) | orch |
| P2-13 | B | Diagnostics: stats line, health, reconcile/pace/outage counters | W2/W3 |
| P2-14 | C | Operational polish (graceful drain on SIGTERM, env docs) | any |

Worktrees (<=3, branches off p2): w1-state (internal/state: journal, state machine, dedup, fair queues, storage health, compaction), w2-pacer (internal/pacer + scanner client lease protocol), w3-reconcile (internal/reconcile + pipeline/main wiring of Observe/Deleted/overflow).
Frozen interface: detector/internal/state/api.go (types Version, Change, Item; interface Store). Integration by orchestrator after each merges.
Not guaranteed (stated up front): zero busy under unannounced capacity drops; unlimited retention on finite disk; every intermediate version after overflow/offline; host reboot recovery (out of scope).
