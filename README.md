# Real-time file-change detector for shared hosting — CloudLinux Graduate Engineer assessment (PoC)

> **Status: engineering assessment proof of concept.** This is not a CloudLinux product, has not been approved or reviewed by CloudLinux, and is **not production-certified**. It was built under time limits against a supplied scanner stub and load generator, with heavy AI assistance (see [AI-assisted development](#ai-assisted-development-transparency)).

A Linux service that watches customer web roots, detects the file changes that matter for malware scanning, and delivers them to a scanner over a UNIX socket. It is **designed to retain every change it observes** rather than silently discard it, and to recover the **latest observable version** of each file after scanner overload, scanner outages, crashes, kernel event loss and detector restarts. This is a best-effort recovery model with finite RAM and disk, not an unconditional losslessness guarantee; see [Known limitations](#known-limitations-and-proposed-improvements).

| | |
|---|---|
| Language / stack | Go (stdlib only, static `CGO_ENABLED=0` binaries for amd64 and arm64), POSIX `sh` launcher, Python 3 for test tooling |
| Event detection | Linux **fanotify** (filesystem mark, scales to ~1M directories) with automatic **inotify** fallback |
| Durability | Local append-only journal + snapshots (no external database) |
| Final submitted implementation | commit [`f4bde56`](https://github.com/Zeeshan506/cloud_linux_assessment/commit/f4bde56d397f459687f813acc203909dfd3607ea) · release [`phase2-submission`](https://github.com/Zeeshan506/cloud_linux_assessment/releases/tag/phase2-submission) |

## The problem

During an infection, tens of thousands of files can be rewritten within seconds across thousands of hosting accounts. The detector must find the relevant changes (PHP/JS/HTML/`.htaccess` files, plus any file that gains the execute bit), submit one job per change to a scanner that processes only a bounded number of jobs per second and answers `busy` when overloaded, and never silently drop a change. Target environment: one host, ~2,000 accounts, 3–6 M files, ~1 M directories, 200 relevant changes/minute normally and 50,000 within seconds during an incident.

## How it works

```mermaid
flowchart LR
    FS[("Customer filesystem")] -- "kernel events" --> EV["Event backend<br/>fanotify or inotify"]
    EV --> PIPE["Pipeline<br/>relevance, +x state"]
    EV -. "queue overflow" .-> REC["Reconciler<br/>baseline / restart / overflow"]
    PIPE --> STORE[("Durable state store<br/>journal + snapshot<br/>version-aware dedup")]
    REC --> STORE
    STORE --> SCHED["Fair scheduler<br/>round-robin per account"] --> PACER["Adaptive pacer"] --> CLIENT["Scanner client<br/>1 UNIX socket"]
    CLIENT <--> SCAN[("Scanner")]
    CLIENT -- "Ack / Release" --> STORE
```

More diagrams (version state machine, busy-and-crash sequence, reconciliation): [`docs/ARCHITECTURE_DIAGRAMS.md`](docs/ARCHITECTURE_DIAGRAMS.md). Full design and measurements: [`detector/docs/ARCHITECTURE.md`](detector/docs/ARCHITECTURE.md).

## Evolution across the three assessment phases

| Phase | Goal | Outcome |
|---|---|---|
| **0 + 1** | Detect relevant changes and submit them reliably (in-memory queue, retries on `busy`, reconnect) | Accepted for PoC scope (internal score 102/110). Limits: queue lost on crash, no restart recovery, overflow only reported |
| **2** | Survive crashes, outages and overflow; deduplicate; protect the scanner; stay fair across accounts | Durable journal, version-aware dedup, adaptive pacing, round-robin fairness, reconciliation. **Submitted.** |
| **3** | Estimate the largest deployment one instance can protect (paper analysis) | ≈ 1,800–2,100 accounts per 2 GB of detector memory; memory is the first limit |

Historical Phase 1 documents are kept as evidence; see [`docs/PHASE_HISTORY.md`](docs/PHASE_HISTORY.md) for what is superseded.

## Capabilities (final version)
- **Relevance:** `.php .phtml .php5 .phar .inc .js .html .htm` and any `*.htaccess` (case-insensitive, last extension), excluding logs/temp/swap/cache/session/media; a newly gained execute bit overrides exclusions; hard links are independent paths; symlinks leaving the document root are rejected.
- **Completed writes, atomic replaces, moved-in files and whole directories, newly created accounts/directories.**
- **Crash-consistent journal:** un-acknowledged work is recovered from the journal after `kill -9` (a scanner acknowledgement is the delivery point); durability covers what had been group-committed (default every 50 ms) and depends on the health of the local disk.
- **Version-aware deduplication** (`(dev, inode, size, mtime_ns, exec)`, default 2 s window): rewrites coalesce to the latest version; an acknowledgement of an older version never clears a newer one.
- **Adaptive pacing:** conservative start, additive increase / multiplicative decrease, growing hold-off; busy responses are retained and retried.
- **Fairness:** round-robin across accounts; live changes outrank first-launch baseline items.
- **Reconciliation:** first-launch baseline, restart (only changed/new/deleted files), and recovery after a real kernel queue overflow.
- **Explicit storage failure:** ERROR log + health flag + counters, work kept in memory, never silent loss.

## Quick start
Requirements: Linux, `sh`, Python 3 (the supplied fixtures and tests); Go ≥ 1.21 only if you want to rebuild or run unit tests. The detector ships as Base64 text so it runs **without a Go toolchain** (`detector/run.sh` decodes the binary for your architecture).

```sh
git clone https://github.com/Zeeshan506/cloud_linux_assessment.git && cd cloud_linux_assessment

# 1. supplied fixtures: a small account tree and the scanner stub (unmodified challenge package)
python3 challenge seed --root ./work/home --accounts 3 --files-per-account 60 --seed 0 --manifest ./work/seed.json
python3 challenge scanner --socket ./work/run/scanner/intake.sock --rate 200 &

# 2. run the detector
SEED_TREE=$PWD/work/home SCANNER_SOCKET=$PWD/work/run/scanner/intake.sock \
DETECTOR_RATE_INITIAL=200 DETECTOR_RATE_MAX=200 detector/run.sh &

# 3. generate changes
python3 challenge load --manifest ./work/seed.json --scenario steady --duration 30
```

**Tests**
```sh
(cd detector && go vet ./... && go test $(go list ./... | grep -v internal/scanner))   # fast unit tests
(cd detector && go test ./internal/scanner)                                               # ~6 min (real-socket tests)
python3 detector/tests/e2e.py --scenario steady --duration 20                              # end to end vs the fixtures
python3 detector/tests/p2_e2e.py baseline    # also: steady slow dedup genuine sigkill offline fairness overflow outage disk incident
detector/tools/verify_submission.sh p2       # official packaging workflow against the original baseline (needs the original package history)
```
End-to-end checks use an independent oracle (sha256 + inode + exec-bit snapshot) and count **scanner-accepted acknowledgements**, not attempted submissions.

**Configuration (environment)** — `SEED_TREE` and `SCANNER_SOCKET` are required. Optional: `DETECTOR_STATE_DIR`, `DETECTOR_DEDUP_WINDOW` (2s), `DETECTOR_RATE_INITIAL` (20/s), `DETECTOR_RATE_MAX` (400/s; set it to the scanner's configured rate for zero busy at stable capacity), `DETECTOR_RATE_MIN`, `DETECTOR_MAX_INFLIGHT`, `DETECTOR_SYNC_INTERVAL`, `DETECTOR_JOURNAL_MAX`, `DETECTOR_RECONCILE_PACE[_EVERY]`, `DETECTOR_BACKEND` (`auto|inotify|fanotify`), `DETECTOR_FANOTIFY_UNLIMITED`, `DETECTOR_JOBLOG`.

## Verified results
All numbers below are in [`specs/evidence/`](specs/evidence/); machine: i7-8550U laptop, 15.5 GiB, Btrfs (so the inotify backend was used), unmodified fixtures.

![Phase 1 vs Phase 2 on the same 50,000-operation incident](docs/assets/benchmark_phase1_vs_phase2.svg)

| Scenario (final shipped binaries) | Result |
|---|---|
| 50,000-op incident, scanner 200 jobs/s, rate configured | 15,159 changed paths, **0 missed, 0 busy**, 15,479 accepted jobs, peak RSS 27.7 MB, CPU 10.8 s, journal 8.4 MB, backlog drained in 72 s (scanner-bound) |
| Detector `kill -9` mid-burst, restart | 1,002 / 1,002 expected changes delivered, 0 busy |
| 240 s scanner outage with changes continuing | 186 / 186 delivered after recovery; 0 lost in this test |
| Real kernel overflow (40,000 files created while the detector was frozen) | overflow reported, reconciliation recovered all 40,000 |
| First launch, then unchanged restart | 192 files on first start; **0** on restart; offline edits: 7 / 7 recovered, 0 unchanged resubmitted |
| Fairness (6,000 files in one account, 5 in another) | light account acknowledged in 2.1 s |
| Dedup (100 rewrites of 5 files in the window) / genuine later changes | 5 jobs, latest version delivered / every later change delivered |
| Storage failure (real ENOSPC on a 256 KB filesystem) | explicit ERROR and health flag, detector stayed alive, work kept in memory; no silent loss in this test (a finite disk can still fill) |

Honest caveats: these results describe the specific tests above on one machine; they do not prove that no change can ever be missed. Recovery after an outage, restart or kernel overflow returns the latest observable version of each file, not every intermediate version, and retention is bounded by finite RAM and disk. "Zero busy" holds when the pacer is capped at the scanner's configured rate; with defaults one probing busy episode occurred in a 20,000-op run (retained and retried). An unannounced scanner capacity drop can still produce busy responses. Isolated changes reach the scanner ~2.0 s after they happen because of the 2 s dedup window.

## Capacity estimate (Phase 3, paper analysis)

![Accounts per detector instance at a 2 GB budget](docs/assets/capacity_accounts.svg)

For a 64 GB / 16-core host, 2,000 accounts, 4.5 M files, 1 M directories, 35 % relevant files and a 2 GB detector budget: **≈ 1,800 accounts (up to ≈ 2,100 if unverified runtime behaviour is favourable)**. Memory is the first limit (≈ 525 B of heap, ≈ 1 GB RSS per million tracked paths); with the inotify fallback the directory-watch limit binds at about the same scale (≈ 1,049 accounts at 524,288 watches). The scanner is not the capacity limit (normal load = 1.7 % of 200 jobs/s) but decides drain time: the 50k incident drains in ≈ 79 s at 200 jobs/s (a conservative estimate; ≈ 72 s was experimentally observed) and ≈ 15.5 min in slow mode (estimate, not run); a 1.6 M-file first-launch baseline takes ≈ 2.2 h. See [`RATIONALE_PHASE3.md`](RATIONALE_PHASE3.md) and [`specs/phase3/capacity_analysis.md`](specs/phase3/capacity_analysis.md). **This is an extrapolation from synthetic measurements, not a production limit.**

## Known limitations and proposed improvements
- Not verified: XFS, arm64 execution, fanotify end to end on ext4/Docker (filesystem-wide marks fail on Btrfs, which falls back to inotify), Phase 2 dedup windows other than 2 s.
- The tracked-path inventory is held in memory (≈ 1 GB RSS per million paths) and the pipeline is single-goroutine (≈ 7k events/s was the *observed* ingestion throughput during the 50,000-operation incident, with 0 kernel overflows; it is not a verified maximum sustainable processing rate, which was not measured). Proposed: disk-sorted inventory with bounded working memory, pipeline sharded by account, per-account quotas and rate limits, compaction outside the global lock, overflow cooldown with directory-scoped reconciliation.
- Reconciliation recovers the latest version of a file, not intermediate versions; host reboot recovery and verdict tracking are out of scope; accepted jobs are not completed scans.
- Real hosts (concurrent customer I/O, cold caches, XFS/overlayfs) may differ from the laptop measurements.

## Where to find things

| Looking for | Go to |
|---|---|
| The submitted rationales (exact text) | [`RATIONALE_PHASE2.md`](RATIONALE_PHASE2.md) · [`RATIONALE_PHASE3.md`](RATIONALE_PHASE3.md) |
| Why each decision was made, what was rejected | [`ENGINEERING_DECISIONS.md`](ENGINEERING_DECISIONS.md) · [`CHANGELOG.md`](CHANGELOG.md) |
| Specifications, acceptance reports, benchmark evidence | [`specs/`](specs/README.md) |
| Which docs are historical vs final | [`docs/PHASE_HISTORY.md`](docs/PHASE_HISTORY.md) · [`docs/README.md`](docs/README.md) |
| Source | [`detector/`](detector/) (`cmd/`, `internal/{events,filter,job,pipeline,state,pacer,reconcile,scanner}`, `tests/`, `tools/`) |
| Supplied challenge fixtures (unmodified) | `challenge`, `seed_generator/`, `scanner_stub/`, `change_load_generator/`, `packaging/`; original README: [`docs/challenge-package-README.md`](docs/challenge-package-README.md) |
| Releases | [`phase2-submission`](https://github.com/Zeeshan506/cloud_linux_assessment/releases/tag/phase2-submission) (original submission: patch, checksum, rationale — unchanged) · [`phase3-final`](https://github.com/Zeeshan506/cloud_linux_assessment/releases/tag/phase3-final) (post-assessment documentation consolidation) |

## Acknowledgements

This project was developed as part of the CloudLinux Graduate Engineer assessment. The original problem statement and assessment requirements are credited to CloudLinux.

The implementation was developed with extensive AI assistance using a specification-driven development workflow. The repository is maintained publicly with permission from the assessment Product Owner for educational and portfolio purposes.

Thank you to CloudLinux for providing the challenge and the opportunity to explore Linux systems engineering.

This is an assessment proof of concept, not an official CloudLinux product.

CloudLinux: <https://cloudlinux.com>

## AI-assisted development (transparency)
The author had limited prior experience with Linux filesystem monitoring, kernel interfaces and crash recovery and used AI assistants heavily to research alternatives, implement the solution (parallel agents in separate Git worktrees) and review it. The author's role was requirement clarification, specification-driven workflow, prioritisation, orchestration and coordinating verification. Independent AI reviewers found real defects in most work packages (see the QA findings in `ENGINEERING_DECISIONS.md`); AI self-reports were not accepted as evidence. The rationales state what was accepted from and rejected from AI output.

## Repository integrity
`main` merges the originally submitted implementation unchanged: the `detector/` tree is byte-identical to commit `f4bde56` (the `phase2-submission` release). Post-assessment changes are limited to documentation, the README and diagrams. History, branches (`assessment-docs`, `detector-work`, `detector-p2`) and tags are preserved.
