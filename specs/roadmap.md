# Roadmap (rev 3) — APPROVED by human at T+24 (amendments applied)
Weights A=5 B=3 C=1. Denominator: 19 A-ACs x5=95, 4 B x3=12, 3 C x1=3 => 110 (AC list in context doc §8, unchanged; AC-18 now = "runs via detector/run.sh against package fixtures").
| ID | Feature | Tier | ACs | Depends |
| F0 | Phase 0 baseline — spec: specs/2026-12-12-phase0-baseline (Specification: Ready) | A | 18 (partial) | - |
| F1 | Core lib: filter/rules, job builder+revalidate, queue, scanner client (reconnect, busy backoff, uncertain-ack requeue), run.sh | A | 06,08,10,11,12,13,14,15 | F0 |
| F2 | Event backend + discovery + dir-move enumeration + overflow report | A | 01-05,09,16 | F0 (interface fixed with F1) |
| F3 | +x tracking, e2e on package fixtures (steady/burst/incident), latency | A | 07,17,18 | F1,F2 |
| F4 | Settle/dedup, resource evidence, tests+traceability | B | 20-23 | F3 |
| F6 | Final verification incl. AC-19 (architecture rationale, trade-offs, limitations docs — MANDATORY, not optional), submission verification | A | 19 | F3 |
| F5 | metrics, config, graceful shutdown | C | 24-26 | F4 |
Parallelism: F1 and F2 may use 2 worktrees only after Job/Event interfaces are written and baseline tests run; copy built state, don't rebuild.
Denominator 110 unchanged (19 A x5=95, 4 B x3=12, 3 C x1=3). Points awarded only after AC verification (QA + acceptance); currently 0/110. F5 (C) is dropped before any A/B risk. Parallel: F1 (worktree wt/f1) || F2 (wt/f2) authorized; integration F3 early. Gates: constitution+roadmap approval by human before F1.

## Mandatory final submission verification (F6, human-added T+27)
submission.patch must contain ALL detector/ changes vs original baseline d15f70fbf24535e601f9154a4e1f6e1d409c1c98 (make_submission.py diffs index vs HEAD, so incremental commits would be omitted). Method: in a scratch clone of d15f70f copy detector/ tree, run the UNMODIFIED ./packaging/make-submission.sh, `git apply` the patch on a second fresh clone of d15f70f, run its detector/run.sh against the supplied fixtures (e2e.py). Packaging scripts are never modified. Not verified until done.
