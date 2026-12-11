# Detector: architecture, trade-offs, limitations (AC-19)

Run: `SEED_TREE=<tree> SCANNER_SOCKET=<sock> detector/run.sh` (POSIX sh; picks the static Go binary for
`uname -m`, shipped as base64 text so a text-only patch carries it; falls back to `go build`).
Rebuild: `detector/tools/build.sh` (CGO_ENABLED=0, linux/amd64+arm64). Tests: `cd detector && go test ./...`
and `python3 tests/e2e.py --scenario steady|burst|incident|dedup-stress|idle` against the unmodified fixtures.

## Pipeline (modular monolith, each stage independently testable)
`events (inotify | fanotify) -> pipeline (relevance, +x state, settle) -> job (build/revalidate) -> queue -> scanner client`

* **events** - `Backend` interface. A reader goroutine drains the kernel into an unbounded buffer; a forwarder feeds the
  pipeline, so ingestion never waits on the scanner. Kernel overflow is reported (`KindOverflow`, loud log).
  *inotify*: one watch per directory (excluded dirs too, so +x stays observable); new/moved-in dirs are watched first and
  then walked (closes the mkdir-then-write race); rename/removal rewrite or drop watch paths by watch id; symlinks never followed.
  *fanotify*: one filesystem mark (`FAN_REPORT_FID|DIR_FID|NAME`), parent directory resolved by `open_by_handle_at`;
  masks carry several bits so one event is emitted per bit; no per-directory watches (scales to ~1M dirs).
  `Select` tries fanotify (init + real mark) and falls back to inotify on any failure, logging the reason.
* **filter** - last extension, case-insensitive (`.php .phtml .php5 .phar .inc .js .html .htm`) or any name ending `.htaccess`;
  excludes `.log .tmp .swp`, `~`, editor locks, media/css, dirs `cache tmp sessions session .cache`. A newly gained exec bit
  overrides every exclusion. Scope = path containing a `public_html` segment under `SEED_TREE`.
* **pipeline** - ATTRIB cannot distinguish chmod from utime, so a startup walk records already-executable paths (never submitted);
  only a *newly* gained exec bit submits. Fresh files wait for close-write (<=500 ms) to avoid scanning half-written files.
* **job** - `{path, reason(created|modified|replaced), size, mtime, observed_at}`, fractional unix seconds. Re-stat before send:
  vanished -> dropped; replaced/grown -> refreshed; non-regular or symlink escaping the doc root -> rejected.
* **queue** - in-memory FIFO behind a small interface (persistence can replace it). Push never blocks or drops. A path already
  *waiting* is not queued twice (revalidation at send time covers it); a path in flight or in busy-backoff is re-queued, so no change is lost.
* **scanner client** - single owner of one persistent UNIX connection; pipelined window; acks matched FIFO (not by path);
  `verdict` lines recognised and ignored; `busy` -> exponential backoff + jitter, sending paused; `bad_request` -> dropped, never
  retried; EOF/timeout -> every unacked job requeued, reconnect with backoff.

## What the numbers mean (four different counters)
1. **Ingested events** - kernel events read by the backend and handed to the pipeline (`events=` in the final-stats log line).
2. **Queued jobs** - pipeline output pushed to the queue (`submitted=`); the queue then drops duplicates of a path that is still waiting.
3. **Attempts** - lines actually written to the scanner socket (includes retries after `busy` and after reconnects).
4. **Scanner acknowledgements** - `accepted` / `busy` / `rejected` / `uncertain` outcomes (DETECTOR_JOBLOG). Delivery completeness is judged on
   *accepted* only. Latency is reported both observation->first send and observation->scanner ack.

## Measured results (inotify backend, unprivileged host, Btrfs, unmodified fixtures; tests/e2e.py)
| Scenario | Expected changes (sha256/inode oracle) | Missed (accepted) | Noise | Notes |
|---|---|---|---|---|
| steady 15-20 s (~200/min) | 44-58 | 0 | 0 | obs->send p95 1 ms, obs->ack p95 3 ms; peak RSS 9.6 MB, CPU 0.17 s |
| incident, 50,000 ops (50,020 relevant ops, 15,159 distinct changed paths) | 15,159 | 0 | 0 | see below |

Incident run (50k ops in 12 s, scanner capped at 200 jobs/s): ingested events 85,361; queued 47,580; attempts 23,883; accepted 16,216
(15,159 unique paths, 1,057 accepted duplicates); busy 7,667 (all retried with backoff, none lost); rejected 0; uncertain 0; one connection.
Queue high-water 13,840 jobs; peak RSS 15.9 MB; CPU 12.5 s; kernel overflows 0; backlog drained 65.7 s after the load ended (scanner-rate bound:
~16k accepted / 200 per s). Latency in this scenario is dominated by the scanner's own ceiling: obs->send p95 42 s, obs->ack p95 66 s.
Wire-level check through a recording proxy: all 23,883 lines have exactly {path, reason, size(int), mtime(float s), observed_at(float s)}; the last line
per path equals the final on-disk size and mtime (0 mismatches).
Real kernel overflow (tests/overflow_e2e.py): detector SIGSTOPped, 40,000 files created, SIGCONT -> inotify queue overflowed; WARNING logged,
overflow counter 1, 8,192 of 40,000 files delivered (the rest were lost in the kernel; Phase 1 has no reconciliation), detector kept working afterwards.
Backend selection log on this host: `fanotify unavailable (fanotify_mark(FILESYSTEM): operation not permitted); falling back to inotify`.

## Decisions and rejected alternatives (full log: ENGINEERING_DECISIONS.md)
* Go static binary, not Python: concurrency/throughput headroom; costs delivery complexity (base64 + arch select).
* inotify first, fanotify by capability: fanotify marks failed with EXDEV on Btrfs (host and Docker bind mount) and need
  privilege; worked on ext4 and tmpfs. Rejected choosing by filesystem name (wrong on bind/overlay mounts).
* Polling rejected (millions of files); eBPF rejected (complexity); external broker/DB rejected (not needed in Phase 1).
* Duplicate over miss: ambiguity resolves toward submitting.

## Limitations (honest list)
* Not verified: XFS, overlayfs, Btrfs fanotify (EXDEV, falls back to inotify), arm64 execution (cross-compiled and vetted only), fanotify end-to-end on a real filesystem (tmpfs only so far; ext4 run pending), fanotify overflow, `FAN_UNLIMITED_QUEUE`
  (opt-in `DETECTOR_FANOTIFY_UNLIMITED=1`; unbounded kernel memory), real 1M-directory scale.
* Queue is unbounded RAM and lost on crash (Phase 1 exclusion); overflow is reported, not reconciled; no downtime recovery.
* `reason` is heuristic (create/close-write/move-in mapping); a replace of an existing path via walk may read `replaced`.
* TOCTOU between revalidation and the scanner's read cannot be closed from the client; in-root symlinks are allowed.
* The stub's flap mode drops jobs it already accepted; the client cannot detect that.
* Startup exec-state walk costs one stat per file at start (no submissions); events during the walk may cause a few extra submissions.
* A real kernel overflow loses events (measured: 32k of 40k); overflow is reported, never reconciled.
* inotify needs `fs.inotify.max_user_watches` >= directories (1M at production scale) and a reader fast enough for the 16384-event kernel queue.


---
# Phase 2: durable, version-aware, paced, fair, self-healing intake

`events (inotify|fanotify) -> pipeline -> state.Store (journal: pending/dedup/inventory) -> fair lease -> pacer -> scanner client`
and, independent of kernel reading, `reconcile (startup | restart | overflow walks) -> state.Store`.

## Durable state (internal/state)
* **Journal + snapshot, stdlib only** (no embedded DB: modules would need network, break the offline static build, or add weight to a stressed host).
  Append-only CRC-framed records (OBS, ACK, DEL, DROP, RECON) with group commit (fsync every `DETECTOR_SYNC_INTERVAL`, default 50 ms, never on the
  hot path). Compaction writes a snapshot atomically (tmp + fsync + rename + dir fsync) and rotates the journal; the previous snapshot is kept as a
  fallback. Recovery = snapshot + journal replay, tolerating a torn tail; unacknowledged in-flight leases return to pending.
* **Crash consistency** was tested with real SIGKILLs (65 kills, 25 of them while a snapshot was being written): no synced record lost, no acknowledged job resurrected.
* **Version model** per path: known/latest observed version, pending version, in-flight (leased) version, last acknowledged version.
  A version is `(dev, ino, size, mtime_ns, exec)`: any rewrite, atomic replace or `chmod +x` changes it; same content at another path is independent; no content hashing.
  An acknowledgement clears the pending version only if it IS that version (older acks never clear newer pending work); `Item.Ver` is the lease identity,
  `Item.SentVer` what was actually put on the wire.
* **Ordering**: every observation carries the time its `lstat` was taken; an older observation never overwrites a newer one, so a slow reconcile walk cannot
  clobber a live event.
* **Dedup window** `DETECTOR_DEDUP_WINDOW` (default 2 s): the first change opens a window, later changes replace the pending version without moving its eligibility,
  and after a send the next version of that path is eligible `window` after the last send. Isolated changes are delayed at most the window (compatible with
  the ~2 s delivery target); a hot path costs at most one job per window; nothing is discarded. 2 s was chosen because the load generator rewrites files in
  bursts of well under 2 s while normal changes are minutes apart.
* **Fairness**: per-account (first path element under the tree) queues ordered by eligibility, served round-robin; a 100k-job account does not delay a one-job account
  (second lease; lease cost ~1 us).
* **Storage failure** (ENOSPC, EIO, failed fsync/rename): sticky `Health()` error, ERROR log, counter, work stays in memory and persistence is retried; nothing is dropped
  silently. The state directory (`DETECTOR_STATE_DIR`, default `/var/lib/cldetector` or a per-tree dir under `$TMPDIR`) is refused if it lies inside the watched tree.

## Pacing (internal/pacer + scanner.RunSource)
The scanner never announces capacity and an acknowledgement only means *intake*, so `busy` is the only capacity signal. The pacer starts conservatively
(`DETECTOR_RATE_INITIAL`, default 20 jobs/s = scanner slow mode), probes upward slowly while a real backlog exists, halves on a busy episode, remembers the ceiling that
caused it, waits exponentially longer before the next probe, and never exceeds `DETECTOR_RATE_MAX`. **Setting `DETECTOR_RATE_MAX` to the scanner's configured rate gives zero busy
at stable capacity in our tests** (asserted by a test and seen in the 50k incident run): the pacer never probes above it. This is not an absolute guarantee: the token bucket allows a
small burst (5), so a 1-second window can carry the cap plus 5, which only stays busy-free because the scanner's intake queue (1000 in the stub) absorbs it. The 10-minute relax rule only loosens the remembered ceiling by 10 %, it never forgets it. Without it, a few probing busy episodes with decaying frequency are expected. An unannounced capacity drop can still
produce busy: the job is retained, the rate drops, and it is retried - zero busy cannot be promised under arbitrary unannounced changes. Connection loss releases every in-flight job and
reconnects with capped exponential backoff and rate-limited logging.

## Reconciliation (internal/reconcile)
One walker goroutine, independent of kernel event reading, never two walks at once (triggers while running coalesce into exactly one more walk). First launch with no persisted inventory
submits every existing relevant file; later launches submit only new/changed paths (compared by version) and forget deleted ones; a kernel queue overflow triggers a walk (a second overflow during a
walk re-arms it). A walk that is cut short or hits unreadable directories does not mark the baseline complete. The same walk seeds the +x inventory. Recovery returns the *latest* observable version, not every intermediate one.

## Configuration (environment)
`SEED_TREE`, `SCANNER_SOCKET` (required) | `DETECTOR_STATE_DIR`, `DETECTOR_DEDUP_WINDOW`, `DETECTOR_SYNC_INTERVAL`, `DETECTOR_JOURNAL_MAX` | `DETECTOR_RATE_INITIAL`, `DETECTOR_RATE_MAX`, `DETECTOR_RATE_MIN`, `DETECTOR_MAX_INFLIGHT` |
`DETECTOR_RECONCILE_PACE`, `DETECTOR_RECONCILE_PACE_EVERY` | `DETECTOR_BACKEND`, `DETECTOR_FANOTIFY_UNLIMITED` | `DETECTOR_JOBLOG` (test outcome log).

## Central trade-off and strongest objection
We retain every recoverable genuine change on local disk and pace the scanner conservatively, instead of bounding total storage. Cost: scan latency rises under sustained infection, and a finite disk can
fill (reported loudly, never silent). **Strongest objection:** the persistent backlog, the journal fsyncs and the reconciliation walks consume I/O and CPU on a host that is already under attack, and the in-memory index
(measured ~450 B per tracked path, i.e. ~450 MB per million relevant files) is not bounded. Mitigations: group commit, paced and coalesced walks, per-path dedup, storage health alerts. Remaining limitations: compaction briefly blocks
(measured ~0.8 s stall at 1M paths), a disk-sorted inventory would be the next step, an overflow/offline gap recovers only the latest versions, host reboot recovery and verdict tracking are out of scope.


## Phase 2 measured results (final build; unmodified fixtures; ground truth = sha256/inode/exec snapshot; delivery = scanner-ACCEPTED acks)
| Scenario | Result |
|---|---|
| 50,000-op incident, scanner 200 jobs/s, `DETECTOR_RATE_INITIAL=MAX=200` | 15,159 changed paths, 0 missed, **0 busy**, 15,479 accepted (15,231 unique incl. 192 baseline, 248 accepted duplicates; Phase 1: 7,667 busy, 1,057 duplicates), 32,254 queued changes coalesced, peak RSS 27.7 MB, CPU 14.3 s, journal 8.4 MB, backlog drained 71.5 s after load (scanner-bound) |
| Same shape, pacer defaults only (no rate configured), 20,000 ops | 6,087 changed paths, 0 missed, 1 busy (one probing episode, retained and retried), 34 s drain, RSS 18.7 MB |
| Scanner slow mode (20 jobs/s), 1,200-op burst | 0 busy, all 451 changed paths accepted |
| 240 s scanner outage with changes continuing | 186 changed paths, all accepted after recovery, 0 lost, journal ~68 KB, no reconnect storm |
| Detector SIGKILL mid-burst, restart | 1,002 of 1,002 accepted; 395 acknowledged before the kill, the rest replayed from the journal |
| First launch, then unchanged restart | 192 relevant files submitted on first start; 0 on restart (default per-tree state dir also verified) |
| Changes made while the detector was stopped (modify, create, atomic replace, delete) | 7 of 7 changed paths recovered; 0 unchanged files resubmitted; deleted file not resubmitted |
| Real kernel queue overflow (detector SIGSTOPped, 40,000 files created) | overflow logged, reconciliation walk recovered all 40,000, 0 busy |
| Repeated writes inside the dedup window (100 rewrites of 5 files) | 5 accepted jobs, last sent version equals final file size |
| Genuine changes outside the window (3 changes, 5 s apart) | 3 accepted, last sent size equals final size |
| Fairness (6,000 files in one account, 5 in another, scanner 100 jobs/s) | light account fully acknowledged in 2.1 s (heavy account had 32 of 6,000 sent by then) |
| Storage failure (state dir on a 256 KB tmpfs, real ENOSPC) | explicit ERROR logged, detector alive, work kept in memory, no silent loss |
Unit/integration tests: state (65 real SIGKILLs incl. mid-compaction, torn tail, ENOSPC/EIO injection, 100k-job fairness), pacer, reconcile, pipeline, scanner (fake and real stub). Not verified: XFS, arm64 execution, fanotify end-to-end on ext4/Docker (Btrfs bind mounts fall back to inotify), disk-sorted inventory at millions of paths.

## Latency vs the dedup window (measured, steady load, Phase 1 e2e harness on the final build)
Live (non-baseline) changes: observation -> first send p50 2.00 s, p95 2.06 s, max 2.09 s; observation -> scanner ack p95 2.07 s. The delay is the dedup window itself (`DETECTOR_DEDUP_WINDOW`, default 2 s):
every isolated change waits one window so that rewrites can coalesce. That sits at the "~2 s" normal-load target, not under it; setting the window to 1 s halves it (rewrites arriving within 1 s still coalesce). Phase 1 delivered in ~1 ms because it did not deduplicate.
First-launch baseline items are lower priority than live changes (`Change.Priority`), so a baseline of hundreds of thousands of files cannot delay a live change; baseline jobs drain at the pacer rate (obs -> send p95 8.8 s for 192 files at 20 jobs/s).
