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

## Decisions and rejected alternatives (full log: ENGINEERING_DECISIONS.md)
* Go static binary, not Python: concurrency/throughput headroom; costs delivery complexity (base64 + arch select).
* inotify first, fanotify by capability: fanotify marks failed with EXDEV on Btrfs (host and Docker bind mount) and need
  privilege; worked on ext4 and tmpfs. Rejected choosing by filesystem name (wrong on bind/overlay mounts).
* Polling rejected (millions of files); eBPF rejected (complexity); external broker/DB rejected (not needed in Phase 1).
* Duplicate over miss: ambiguity resolves toward submitting.

## Limitations (honest list)
* Not verified: XFS, overlayfs, arm64 execution (cross-compiled and vetted only), fanotify overflow, `FAN_UNLIMITED_QUEUE`
  (opt-in `DETECTOR_FANOTIFY_UNLIMITED=1`; unbounded kernel memory), real 1M-directory scale.
* Queue is unbounded RAM and lost on crash (Phase 1 exclusion); overflow is reported, not reconciled; no downtime recovery.
* `reason` is heuristic (create/close-write/move-in mapping); a replace of an existing path via walk may read `replaced`.
* TOCTOU between revalidation and the scanner's read cannot be closed from the client; in-root symlinks are allowed.
* The stub's flap mode drops jobs it already accepted; the client cannot detect that.
* Startup exec-state walk costs one stat per file at start (no submissions); events during the walk may cause a few extra submissions.
* inotify needs `fs.inotify.max_user_watches` >= directories (1M at production scale) and a reader fast enough for the 16384-event kernel queue.
