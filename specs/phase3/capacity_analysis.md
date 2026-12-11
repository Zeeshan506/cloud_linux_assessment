# Phase 3 — capacity estimate for one host / one detector instance (analysis only; baseline = submitted f4bde56)

**Answer.** One detector instance (fanotify, ext4/XFS, 2 GB RSS budget, scanner at 200 jobs/s) can realistically protect **about 2,000 customer accounts ≈ 1.6 M relevant tracked files (≈ 4.5 M total files, ≈ 1 M directories)**. The first resource to run out is **detector memory** (the per-path index), then **inotify watches** if the fanotify path is unavailable (≈ 1,050 accounts at this machine's default 524,288 watches, ≈ 2,100 at 1,048,576). Scanner throughput bounds *latency*, not capacity: it is 60x over-provisioned for the normal load and decides how long an incident or a first-launch baseline takes to drain. Estimate unit: **relevant tracked paths** (1 account ≈ 790 relevant paths ≈ 0.95 MB peak RSS).

## 1. Evidence table (measured vs assumed; discrepancies resolved)
| Quantity | Value | Source | Status |
|---|---|---|---|
| Store heap per tracked path | 514-524 B (1M paths, ~85-char paths), 498-508 B (200k) | targeted probe this phase: Observe 1M paths then Lease+Ack all, `HeapAlloc` after GC (scratch copy of f4bde56, repo untouched) | measured |
| Peak process RSS at 1M tracked paths | 1,008 MB (VmHWM) = ~2.0x heap | same probe | measured |
| Reconcile `seen` set | ~135 B/path (271 MB at 2M) | Phase 2 independent QA W3 micro-benchmark | measured by QA, not re-run |
| Journal bytes per path (uncompacted, OBS+ACK) | 244 B; snapshot 127 B/path (121 MB at 1M) | probe this phase | measured |
| Compaction/close stall, reopen replay | 1.3-1.7 s, 1.0-1.3 s per 1M paths (QA: 0.83 s stall at 1M, 1.3 s reopen) | probe + Phase 2 QA W1 | measured |
| Observe / lease+ack rate | ~420k/s / ~400k/s | probe | measured |
| Event handling CPU | 126-168 µs/event (10.8-14.3 s CPU per 85,362 events, 50k-op incident) -> ~6-8k events/s per pipeline goroutine | specs/evidence/phase2/final_build_*/incident50k.out, phase1 incident50k_accepted_oracle.out | measured |
| 50k incident, Phase 2 | 15,159 changed paths, 15,479 accepted, 0 busy, drain 71.5-72.1 s at 200/s, RSS 27.7 MB, journal 8.4 MB, 0 overflows | evidence/phase2/final_build_7b653b3/incident50k.out | measured |
| 50k incident, Phase 1 | 16,216 accepted, 7,667 busy, 1,057 accepted duplicates, drain 65.7 s, RSS 15.9 MB | evidence/phase1/incident50k_accepted_oracle.out | measured |
| Warm tree walk (Go WalkDir + lstat) | 41,187 entries/s (342k files + 22k dirs in 8.85 s, /usr, warm cache, this laptop) | probe | measured (warm only) |
| inotify add_watch | 381,816 watches/s (60k dirs, tmpfs, warm) | probe | measured |
| inotify limits (this machine) | max_user_watches 524,288; instances 1,024; queued events 16,384; ulimit -n 524,288 | /proc/sys/fs/inotify | machine-specific |
| Machine | i7-8550U 4C/8T, 15.5 GiB RAM, btrfs /home, kernel 7.2.6; fs-wide fanotify marks fail with EXDEV on btrfs (host and Docker bind mount), work on ext4 loop and tmpfs-in-userns | probes (priv_probe.out) | machine-specific; XFS unverified |
| Kernel memory pinned per inotify watch | ~0.5-1 KB | documentation-level figure | **assumed, not measured** |
| Cold-cache walk rate | 5-10k entries/s | **assumed** | assumed |

**Discrepancies resolved.**
(1) Phase 2 docs say "~450 B / ~450 MB per million paths". That is heap only and was measured with unknown path lengths; re-measured with ~85-char paths it is **~520 B heap and ~1.0 GB peak RSS per million paths** (Go GC headroom roughly doubles RSS). The "450 MB per million" figure understates real RSS by about 2x and should not be used for sizing.
(2) "Peak memory 15.9 MB -> 27.7 MB" compares runs that track only 328 paths; it reflects the pending-job and journal-buffer overhead of a 47k-observation incident, **not** per-path cost, and cannot be extrapolated.
(3) "1,057 -> 248 duplicates" uses one definition (accepted jobs minus unique accepted paths); the earlier "7,570 duplicates" counted busy retries and was retracted (D-026).
(4) Phase 1 latency "p95 ~1 ms" has no dedup window; Phase 2 isolated-change latency is ~2.0 s (the window), measured p95 2.06 s.

## 2. Deployment assumptions (a defensible shared-hosting example, not this laptop)
64 GB RAM, 16 cores, SSD/NVMe, ext4 or XFS. **Detector budget: 2 GB RSS and <= 1 core average (3% of RAM)**; the host's customers keep the rest. 2,000 accounts, 4.5 M files (2,250/account; the context says 3-6 M), 1 M directories (500/account), relevant fraction r = 0.35 (the synthetic fixture is 0.58; real sites with images/media are lower) -> **1.575 M relevant files = 790 per account**. Scanner 200 jobs/s (configured; 20/s slow mode). Normal 200 changes/min = 3.33/s; incident 50k operations in ~12 s (~4.1k ops/s, ~7.1k events/s).

## 3. Model and arithmetic, one resource at a time
**A. Memory (first limit).** Peak RSS per account = files/acct x r x (b_heap + b_seen + b_cand) x g = 2,250 x 0.35 x (525 + 135 + 50) B x 1.7 = **0.95 MB** (g = 1.7: measured RSS/heap was 2.0 during fill; reconcile walk is the peak). Accounts = 2 GB / 0.95 MB = **2,104**; 1.575 M paths x 1.2 KB = 1.9 GB, i.e. the *original target already uses ~95% of a 2 GB budget during a reconcile*. Steady state without reconcile (g = 2.0 measured): 0.83 MB/account -> 2,419. With `GOMEMLIMIT` tuning (g ~1.2, unmeasured): ~2,980. Pending-work/scheduler overhead is inside the 525 B (every tracked path already has an entry; pending items add no new entry), so backlog of changed *existing* paths costs no extra memory; only newly created paths do.
**B. Scanner throughput (latency limit, not capacity).** Normal load uses 3.33/200 = 1.7% of 200/s (16.7% of slow mode); it would take 12,000 changes/min = 60x normal (~120k account-equivalents) to saturate 200/s, 12k at 20/s. Backlog B(t) = B0 + (lambda - mu) t; drain = B0/(mu - lambda_normal). Incident: 15,479 jobs / (200 - 3.3) = **79 s** (measured 72 s); at 20/s: 15,479/16.7 = **927 s = 15.5 min**; without coalescing 50,000/200 = 250 s. Outage of 1 h at the normal rate: 12,000 jobs -> 61 s to recover at 200/s, 12 min at 20/s; 4 h: 4.1 min / 48 min. **First-launch baseline = 1.575 M jobs / 200 = 2.2 h (21.9 h at 20/s)**; live changes jump the queue (Priority 0 over baseline Priority 1), so protection of new changes is not delayed, but coverage of pre-existing files takes hours. These are **accepted** jobs per second (scanner intake); completed scans are asynchronous and unmeasured.
**C. Filesystem monitoring.** fanotify filesystem mark: no per-directory cost, no watch limit (verified on ext4 loop and tmpfs; **fails on btrfs, XFS unverified**). inotify fallback: watches = directories = 500/acct x accounts. At 524,288 (this machine's default) = **1,049 accounts**; at 1,048,576 = **2,097**; at 2 M = 4,194 (needs sysctl by root). Each watch pins kernel memory (assumed 0.5-1 KB): 1 M watches ~0.5-1 GB of unswappable kernel memory on top of the 2 GB detector budget. Installing 1 M watches takes ~2.6 s at the measured 382k/s (warm); not a bottleneck. Excluded dirs (cache, tmp) are also watched (needed for +x), so dirs/acct counts all of them. The 16,384-event kernel queue is drained by a dedicated reader into an unbounded buffer; it overflows only if the process is stalled (reproduced: 40k files while SIGSTOPped).
**D. Durable storage.** Snapshot = 127 B x 1.575 M = 200 MB; uncompacted journal is bounded by max(64 MB, snapshot) -> up to ~200 MB; compaction needs snapshot.tmp + snapshot + snapshot.prev + journal ~ **600 MB** transient; compaction/close stall 1.33-1.7 s per 1 M -> **2.1-2.7 s** at 1.575 M (Observe blocks; kernel events keep buffering in RAM); replay at start 1.6 s. Group commit = <= 20 fsync/s. Outage backlog: each new distinct pending path = 132 B journal + 0.52-1.0 KB RAM, so a backlog of 1 M brand-new paths = 132 MB disk but ~0.5-1 GB RAM: **RAM, not disk, runs out first**. Storage exhaustion is reported (Health + ERROR), work stays in memory (verified on a real 256 KB tmpfs).
**E. Reconciliation.** 5.5 M entries (4.5 M files + 1 M dirs). Warm unpaced 41k/s -> 134 s; default pacing (1 ms sleep per 50 entries) -> ~22.6k/s -> **243 s ~ 4 min**; cold-cache 5-10k/s (assumed) -> **9-18 min**; competing I/O makes it longer. Walk memory = `seen` set (included in A). Recovery after a kernel overflow = one such walk, so overflow recovery latency is minutes, and a *repeated* overflow re-arms the walk.
**F. CPU.** ~126-168 µs/event on one pipeline goroutine -> **6-8k events/s ceiling**. The measured incident (7.1k events/s) ran at that ceiling without overflow. A 10x incident (~70k events/s) is absorbed by the unbounded reader buffer (~100-200 B/event -> ~0.1-0.2 GB per million events) and drained at ~7k/s: 850k events -> ~2 min. CPU is the *second* practical limit for burst latency; sharding the pipeline by account would scale it.

## 4. First bottleneck and estimate
| Scenario | First limit | Approx. capacity |
|---|---|---|
| fanotify, normal load | memory (2 GB budget) | **~2,100 accounts / 1.66 M relevant files** (1,270-3,700 across r = 0.58-0.20) |
| inotify fallback, default sysctl 524,288 | watch count | **~1,050 accounts** |
| inotify fallback, sysctl 1,048,576 | watches (+0.5-1 GB kernel) | **~2,100 accounts**, memory ~equal |
| sustained infection, mu = 200/s | scanner service rate (latency), then RAM for new paths | backlog grows at (lambda_u - 200)/s; each new path +0.5-1 KB RAM -> 2 GB in ~2-4 M new paths |
| scanner in slow mode (20/s) | scanner (latency) | normal OK (17%); incident drains in 15 min, baseline 22 h |
Hard limits: inotify max_user_watches, kernel queue 16,384, fd limits (irrelevant: 1 inotify/fanotify fd + 1 socket). Practical limits: memory budget, reconcile duration, baseline drain time. Degradation: compaction stalls (2-3 s), event CPU ceiling (7k ev/s), scanner backlog.
**Chosen practical estimate: ~2,000 accounts (1.6 M relevant tracked files) per instance at a 2 GB budget; scale ~linearly: ~1,050 accounts per GB.**

## 5. Sensitivity (accounts supported by memory; base 2,104)
Budget 1/2/4/8 GB -> 1,052 / 2,104 / 4,208 / 8,417. Path length 60/85/150/255 chars -> 2,264 / 2,104 / 1,778 / 1,423. Relevant ratio 0.20/0.35/0.58 -> 3,682 / 2,104 / 1,270. Files/account 1,500/2,250/3,000 -> 3,156 / 2,104 / 1,578. RSS factor 1.2/1.7/2.0 -> 2,981 / 2,104 / 1,789. Watches (inotify) 524k/1.05M/2.1M -> 1,049 / 2,097 / 4,194; dirs/acct 300/500/1,000 at 1.05 M watches -> 3,495 / 2,097 / 1,049. The estimate is most sensitive to the relevant fraction and the RSS/GC factor (+-40-60%), least to path length. Scanner rate changes latency linearly (drain = jobs/mu) but not account capacity.

## 6. Strongest objection
The per-path numbers come from a synthetic probe on a laptop (warm caches, uniform ~85-char paths, no concurrent customer I/O), the relevant fraction, directories per account and cold-cache walk speed are assumptions, the RSS factor was measured only during fill, and inotify kernel memory is a documentation figure. A real host could differ by 2x either way; the central conclusion is the *ordering* of limits and the linear model, not the 2,000 figure. A second objection is architectural: an in-memory index of every relevant path is the very resource an attacker (or a wildcard-heavy account) can inflate, so a design whose first limit is RAM scaled by attacker-controlled file counts is weaker than a disk-sorted inventory with bounded working memory.

## 7. Known uncertainties
XFS and arm64 unverified; fanotify not verified on a bind-mounted production layout (btrfs falls back to inotify and then the watch limit applies); cold-cache walk rates and per-watch kernel memory are assumed; accepted != completed scans; no concurrent customer workload measured; RSS peak during reconcile at scale not measured end to end; the 50k incident used a 3-account tree, so scheduler behaviour at 2,000 accounts is extrapolated (fairness lease cost measured 0.65-0.98 µs at 100k-1M items).

## 8. Adversarial pressure and defensive hardening (design only)
| Pressure | Effect (from the model) | Hardening |
|---|---|---|
| Millions of tiny relevant files in one account | +0.5-1 KB RAM each; 2 GB in ~2-4 M files | per-account tracked-path quota with alert + spill of cold inventory to a disk-sorted file; account-level circuit breaker (fair share of RAM) |
| Very long paths (up to 4 KB) | ~8x bytes/path | store a path hash + offset, cap tracked path length, flag instead of track |
| Deep/wide directory trees | inotify watch exhaustion (shared limit starves everyone) | per-account watch budget, prefer fanotify, alert at 80% of max_user_watches |
| Rewrite storms on many unique paths | scanner backlog, journal churn | dedup already limits to 1 job/path/window; add per-account rate caps (token bucket per account) before the lease so one account cannot dominate even within round-robin |
| Event floods causing repeated overflow | a 4-18 min full walk each time | overflow cooldown + subtree-scoped reconcile using dirty-directory hints; cap walk duty cycle (e.g. <= 25% of one core/IO budget) |
| Hot-path churn causing compaction | 2-3 s mutex stall per compaction | incremental snapshot or compaction outside the lock; shard the store by account |
| Slow-mode scanner or long outage | backlog growth, baseline hours | persist backlog on disk with RAM only for the head (bounded working memory); storage watermark alerts; shed *priority 1* (baseline) before live changes |
| Disk fill | persistence failure (visible, work held in RAM) | pre-allocated reserve, watermark alert, refuse new baseline items first |
| Single-goroutine pipeline | 7k events/s ceiling | shard pipeline by account across cores |
Resource isolation: run the detector in a cgroup with memory.high below the host's customer needs, `GOMEMLIMIT` ~ 80% of it, I/O weight low for the walker.
