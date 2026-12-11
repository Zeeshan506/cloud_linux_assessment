> **Working draft written during the assessment — NOT the submitted rationale.** The submitted Phase 2 rationale is [`/RATIONALE_PHASE2.md`](../../RATIONALE_PHASE2.md) (identical to the `RATIONALE.md` asset of the `phase2-submission` release). Kept for the audit trail only.

# Phase 2 rationale (CloudLinux Engineering Discovery Challenge)

Final commit: detector-p2 `f4bde56` (binaries from `7b653b3`). Submission: `submission.patch` = complete `detector/` tree against the ORIGINAL package baseline `d15f70fbf24535e601f9154a4e1f6e1d409c1c98`,
produced by the unmodified `packaging/make-submission.sh` in a scratch clone and re-applied to a fresh baseline clone (tree identical, shipped binaries
reproduce from source, targeted E2E run on the patched tree). Run: `SEED_TREE=… SCANNER_SOCKET=… detector/run.sh`. Design and measurements: `detector/docs/ARCHITECTURE.md`;
decision log with rejected alternatives: `ENGINEERING_DECISIONS.md` (D-001 … D-0xx).

## 1. Engineering approach and central trade-off
Go (static, stdlib only) core; Phase 1's event backends, relevance rules and scanner protocol are kept. Phase 2 inserts a **durable, version-aware state store** between detection and the scanner:
events and reconciliation walks write observations to a stdlib append-only journal (group-committed, snapshot-compacted, torn-tail tolerant); a path's identity of change is
`(dev, inode, size, mtime_ns, exec)` so rewrites coalesce inside a per-path window (default 2 s) to the latest version, an acknowledgement of an older version never clears a newer pending one,
and identical content at different paths stays independent. Jobs are leased round-robin across accounts, released through a pacer (conservative start, AIMD, hold-off that grows after each busy episode,
`DETECTOR_RATE_MAX` as the operator's cap), and only an acknowledgement removes work. A single reconciliation walker, independent of kernel reading, covers first launch (submit everything),
restarts (only changed/new/deleted) and real kernel-queue overflow.
**Central trade-off:** we keep every recoverable genuine change on local disk and pace the scanner conservatively rather than bound total storage - latency rises under sustained infection and a finite disk can
fill (surfaced as an explicit health error and ERROR log, never silent), in exchange for no silent loss.
Evidence (unmodified fixtures, independent sha256/inode/exec ground truth, scanner-ACCEPTED acks, not attempts): 50,000-operation incident - 15,159 changed paths, 0 missed, 0 busy, 15,480 accepted jobs
(Phase 1: 23,883 attempts, 7,667 busy, 1,057 accepted duplicates), peak RSS 27.7 MB, CPU 10.8 s, drain 72 s after the load (scanner-rate bound); SIGKILL + replay, 4-minute scanner outage, offline changes, real kernel overflow
(40,000 files created while the detector was frozen, all recovered by reconciliation), first-start baseline then unchanged restart (0 resubmitted), fairness (5 light-account files acknowledged in 2.1 s behind 6,000 heavy-account files),
real ENOSPC on a tiny filesystem (explicit error, detector alive).

## 2. Strongest objection
A persistent backlog, journal fsyncs and full-tree reconciliation walks consume I/O and CPU on a host that is already under attack, and the in-memory index (about 450 B per tracked path, so ~450 MB per million relevant files)
and the pending backlog on disk are unbounded - the design can make a stressed server worse. Mitigations: group commit instead of per-record fsync, paced and coalesced walks (never two at once), per-path dedup (32,230 of 47,581 queued changes
coalesced in the incident run), storage-health alerts. Not solved: compaction briefly blocks writers (measured ~0.8 s at 1M paths), a disk-sorted inventory is the real scale-up path, and zero busy cannot be guaranteed after an unannounced scanner capacity drop
(the job is retained and the rate reduced instead).

## 3. What was accepted from AI assistant output (evidence: ENGINEERING_DECISIONS.md)
* Delivery of the Go binaries as line-wrapped base64 text per architecture with `run.sh` selecting by `uname -m`, never a raw binary in the tree (advisor, D-012b).
* A `Backend` interface with a real, tested inotify fallback and fanotify chosen by successful init/mark rather than by filesystem name (D-010, D-014, D-018, checked by probes on tmpfs/ext4/Btrfs/Docker).
* The workload-trap list (new directory then immediate write, exec-bit tracking against ATTRIB noise, scanner-accepted reasons, `/public_html/` doc-root detection, FIFO ack matching) (advisor, D-015).
* The Phase 2 architecture direction itself (journal + version-aware dedup + AIMD pacing + round-robin + single reconciler), validated by the human's requirement set and then implemented by three AI sub-agents in parallel worktrees (D-030 … D-034).
* Independent AI QA findings, each reproduced and fixed with a regression test: F2 (merged fanotify masks lost ATTRIB, move-out/recreate race, symlinked root), W3 (stale walk stamp ordering, incomplete walks marked complete, seeding overwrite), W1 (a late ack of an old version resolved a newer lease), W2 (transient errors permanently dropped jobs, no pacer unit tests, endless probing busy episodes), integration (delete-vs-recreate race, state dir shared across trees).

## 4. What was rejected from AI assistant output, and why
* The earlier switch to Python-only (from AI/advisor review) - rejected by the human; Go retained because the README permits any language and the concurrency/throughput headroom matters (D-001 superseded by D-011).
* `git diff --binary` as the way to ship a binary (AI proposal, D-012) - rejected: the official script does not use it, so a binary would not apply; replaced by base64 text (D-012b). The idea of `git reset --soft` to include earlier commits (D-017) - rejected by the human's scratch-clone workflow (D-021), which does not rewrite history.
* An end-to-end oracle based on size+inode (AI harness) - rejected in human review: it misses same-size rewrites; replaced by sha256+inode+exec-gain (D-026). Earlier "duplicate" figures counted busy retries (AI reporting error) and were corrected to accepted duplicates.
* Trailing-edge debounce and content hashing for dedup, an embedded database, one-file-per-job, and global locks during reconciliation walks (AI alternatives considered in D-030, D-032, D-033) - rejected: starvation of hot files, offline/static-build breakage, inode churn on a stressed host, blocking kernel reads.
* Sub-agent self-reports ("tests pass", "AC pass") were not accepted as evidence; F1/F2/W1/W2/W3 each needed independent QA, which found real defects in four of five. One agent deviated from instructions (growing the busy hold-off with a periodic 10 % forgiveness instead of a full reset); accepted only because simulation showed 14 episodes/hour with a full reset versus 3 clusters/hour.
* Latency: an isolated change reaches the scanner about 2.0 s after it happens (p95 2.06 s) because the default dedup window is 2 s; 1 s would halve it. First-launch baseline files are lower priority than live changes.
* Claims not made: no "zero busy" guarantee under unannounced capacity changes; AC-18/fanotify on ext4 not verified in the supplied Docker topology (Btrfs bind mount falls back to inotify); XFS and arm64 execution unverified.
