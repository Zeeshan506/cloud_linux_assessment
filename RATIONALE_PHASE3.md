Capacity estimate

Assume a shared-hosting server with 64 GB RAM, 16 CPU cores, SSD/NVMe storage and a dedicated 2 GB memory budget for the detector. The target deployment consists of 2,000 accounts, 4.5 million files and one million directories, with an assumed 35% of files being relevant.

Additional measurements on the submitted implementation showed approximately 525 bytes of heap per tracked path, an estimated 185 bytes of additional reconciliation overhead per path and a measured RSS-to-heap multiplier of approximately 2.

Relevant files per account = (4,500,000 / 2,000) x 0.35 = 787.5

Peak memory per account = 787.5 x (525 + 185) x 2 = 1,118,250 bytes.

Maximum accounts = 2,000,000,000 / 1,118,250 = approximately 1,789 accounts.

Therefore, the estimated memory ceiling is approximately 1,800 accounts or 1.4 million relevant files per detector instance. Under more favourable but unverified runtime memory behaviour, capacity could reach approximately 2,100 accounts.

The original 2,000-account target would require approximately 2.24 GB during reconciliation. I would recommend a 3–4 GB memory budget to provide operational headroom.

Limiting resources

With fanotify, detector memory is expected to run out first under normal operating conditions. With inotify fallback, directory watches introduce another constraint.

At 500 directories per account:

524,288 watches / 500 = approximately 1,049 accounts.

Increasing the watch limit to 1,048,576 raises the watch-based ceiling to approximately 2,097 accounts. However, additional directory-tracking memory reduces the conservative estimate to around 1,570 accounts.

Normal scanner utilization is approximately 1.67%, calculated from 200 changes per minute against a scanner intake capacity of 200 jobs per second.

During sustained infection, scanner throughput becomes the primary latency constraint. Using the 15,479 accepted jobs from the Phase 2 incident benchmark, conservative recovery estimates are:

Normal mode: 15,479 / (200 - 3.33) = 79 seconds.

Slow mode: 15,479 / (20 - 3.33) = approximately 15.5 minutes.

If incoming unique jobs continuously exceed scanner capacity, the backlog grows at the difference between arrival and intake rates.

A first-launch baseline of 1.575 million relevant files would take approximately 2.2 hours at 200 jobs per second. These calculations measure scanner acceptance, not completed malware scans.

At the original deployment size, the persistent snapshot would occupy approximately 200 MB, with temporary compaction storage reaching approximately 600–800 MB. A full reconciliation is estimated to take around four minutes with warm caches and configured pacing, potentially considerably longer with cold caches and competing customer workloads.

Correction to Phase 2

The earlier estimate of 450 MB per million tracked paths represented heap consumption rather than total resident memory. Additional measurements indicate approximately 1 GB of peak RSS per million paths. The earlier estimate understated resident memory consumption by roughly a factor of two.

Strongest objection

The measurements were collected using synthetic workloads on a development machine, not a production server under concurrent customer workloads. Relevant-file percentages, directory distribution and kernel memory per watch remain assumptions. Full-scale reconciliation memory consumption has not been experimentally verified.

The estimated capacity should therefore be treated as an extrapolation rather than a guaranteed production limit.

What I accepted and rejected from AI assistance

I accepted the recommendations to measure per-path memory directly, evaluate resources independently and use the measured RSS multiplier instead of an optimistic assumption.

During AI-assisted review, extrapolating memory from the small-tree incident benchmark, reusing heap measurements as total resident memory and presenting a single universal bottleneck were rejected because they would produce misleading capacity estimates.

Optional adversarial considerations

The main architectural weakness is that memory consumption grows with the tracked-path inventory. Resource pressure can also arise from directory growth, sustained unique changes and repeated reconciliation.

I would address these weaknesses through disk-backed inventories with bounded working memory, per-account resource isolation, storage watermark alerts, incremental reconciliation and less disruptive compaction. These improvements should preserve the requirement that genuine recoverable changes are not silently discarded.

Conclusion

Approximately 1,800 accounts per instance is the estimated memory ceiling within a 2 GB budget under the stated assumptions. Memory limits normal deployment capacity, directory watches constrain inotify fallback, and scanner throughput controls recovery latency during sustained infection.

Supporting measurements and detailed calculations:

https://github.com/Zeeshan506/cloud_linux_assessment/tree/e7da1e4/specs/phase3
