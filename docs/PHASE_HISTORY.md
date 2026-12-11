# Phase history: what is historical and what is final

The repository records an assessment that ran in phases. Documents written during Phase 1 are kept as evidence of how the work evolved; **where they describe limitations that Phase 2 removed, the Phase 2 text is authoritative.**

| Phase | What it was | Status | Where to read |
|---|---|---|---|
| 0 | Baseline probes: package inspection, fanotify/inotify experiments, Go static delivery | historical | [`specs/2026-12-12-phase0-baseline/`](../specs/2026-12-12-phase0-baseline/), decisions D-001…D-018 |
| 1 | Detection + in-memory queue + scanner client; accepted for PoC scope (internal score 102/110) | **superseded by Phase 2** | [`specs/acceptance-F1-F4.md`](../specs/acceptance-F1-F4.md), [`specs/roadmap.md`](../specs/roadmap.md), `specs/2026-12-12-f1-core`, `…-f2-events`, [`specs/evidence/phase1/`](../specs/evidence/phase1/); git tag `phase1-detector-accepted` |
| 2 | Durable, version-aware, paced, fair, self-healing intake; **submitted** (`f4bde56`, release `phase2-submission`) | **final implementation** | [`specs/phase2/`](../specs/phase2/), [`detector/docs/ARCHITECTURE.md`](../detector/docs/ARCHITECTURE.md) (Phase 2 section), [`specs/evidence/phase2/`](../specs/evidence/phase2/), [`RATIONALE_PHASE2.md`](../RATIONALE_PHASE2.md) |
| 3 | Capacity estimate on paper (no implementation) | final analysis | [`specs/phase3/`](../specs/phase3/), [`RATIONALE_PHASE3.md`](../RATIONALE_PHASE3.md) |

## Phase 1 limitations that Phase 2 resolved

| Phase 1 limitation (historical text) | Phase 2 behaviour |
|---|---|
| In-memory unbounded queue, lost on crash | Journal + snapshot on local disk; SIGKILL and restart replay un-acknowledged work |
| No downtime recovery, no startup scan | First launch submits every relevant file; later launches reconcile by file version |
| Kernel queue overflow only reported | Overflow triggers a paced reconciliation walk (real overflow of 40,000 files recovered) |
| Path-level coalescing of waiting jobs only | Version-aware per-path dedup window (default 2 s), latest version delivered |
| Backoff only *after* `busy`, no rate control (7,667 busy responses in the 50k incident) | Adaptive pacing; 0 busy at a configured rate; busy is retained and retried, never lost |
| FIFO across all files | Round-robin per account, live changes before baseline items |
| Storage not applicable | Explicit storage-failure reporting (verified on a real ENOSPC) |

## Still true in the final version (not superseded)
Relevance rules and the +x override, the scanner protocol and acknowledgement handling, the event backends and their fallback (fanotify filesystem marks fail on Btrfs, XFS unverified), the heuristic `reason` field (created/modified/replaced), TOCTOU between revalidation and the scanner's read, and the fact that *accepted* jobs are intake acknowledgements, not completed scans.

## Note on the Phase 2 memory figure
Phase 2 documents say "about 450 MB per million tracked paths". That is heap only. Measured resident memory is about **1 GB per million paths**; see the correction in [`RATIONALE_PHASE3.md`](../RATIONALE_PHASE3.md) and [`specs/phase3/capacity_analysis.md`](../specs/phase3/capacity_analysis.md). The Phase 2 files are left as submitted.
