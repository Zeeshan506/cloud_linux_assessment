# Specifications, evidence and decision trail

This project was built with specification-driven development. The files here are kept deliberately so a reviewer can follow how requirements, decisions and verification evolved. See [`docs/PHASE_HISTORY.md`](../docs/PHASE_HISTORY.md) for which parts are historical and which are final.

| Path | Phase | Contents |
|---|---|---|
| `mission.md`, `tech-stack.md` | 1 (constitution; Phase 2 additions are in `phase2/roadmap.md`) | Mission, stack and constraints agreed at the start |
| `roadmap.md`, `session.md` | 1 | Weighted roadmap (A/B/C = 5/3/1) and session checkpoint, as at Phase 1 |
| `2026-12-12-phase0-baseline/`, `…-f1-core/`, `…-f2-events/` | 0-1 | Feature specs: requirements, plan, validation |
| `acceptance-F1-F4.md` | 1 | Acceptance table with independent QA verdicts (historical) |
| `evidence/phase1/` | 1 | Benchmark outputs: 50k incident (accepted-ack oracle), privileged probe output |
| `phase2/roadmap.md`, `phase2/acceptance.md`, `phase2/w1-state`, `w2-pacer`, `w3-reconcile` | 2 | Phase 2 roadmap (denominator 58), acceptance report, work-package notes |
| `evidence/phase2/` | 2 | Raw outputs of every Phase 2 scenario: `prefix_build_c0a0fbe` (pre-fix), `final_build_9c36726`, `final_build_7b653b3` (**the shipped binaries**) |
| `phase3/capacity_analysis.md` | 3 | Capacity model, evidence table, sensitivity analysis |
| `phase2/RATIONALE_engineering_draft_NOT_SUBMITTED.md`, `phase3/RATIONALE_phase3_DRAFT_not_submitted.md` | 2, 3 | Working drafts, clearly **not** the submitted rationales (those are [`RATIONALE_PHASE2.md`](../RATIONALE_PHASE2.md) and [`RATIONALE_PHASE3.md`](../RATIONALE_PHASE3.md)) |

Root-level: [`ENGINEERING_DECISIONS.md`](../ENGINEERING_DECISIONS.md) (decision, rejected alternative, trade-off; D-001…D-039) and [`CHANGELOG.md`](../CHANGELOG.md).
