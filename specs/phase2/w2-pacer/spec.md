# W2 pacer + lease client (P2-03, scanner-outage part of P2-07)

## Requirements
- R1 Pacer (internal/pacer): paced token bucket (burst 5) + AIMD; env DETECTOR_RATE_INITIAL(20)/MAX(400)/MIN(1)/MAX_INFLIGHT(64).
- R2 Increase only while the pacer is the limiter; busy episode (busies within 1 s count once) halves the rate; >=1 s hold-off; ceiling memory, probe >=0.8x ceiling at +1/s; never below MIN.
- R3 scanner.Client.RunSource(ctx, Source, *Pacer): Lease -> Wait -> revalidate (Gone/Invalid => Drop) -> send on one persistent connection, FIFO acks. Item.Ver = version actually sent.
- R4 accepted => Ack+OnAccept; busy => Release(now+backoff)+OnBusy, never dropped; bad_request/unknown => Drop once; connection loss => Release all in-flight (jittered) and reconnect with capped exponential backoff, rate-limited logging; nothing leased while disconnected.
- R5 Phase 1 Run(ctx, queue) unchanged.

## Validation (evidence recorded by implementer; verdicts left to QA)
| AC | Test | Result |
|----|------|--------|
| R1/R2 | internal/pacer unit tests | Pending QA |
| stable capacity | TestSourceStableCapacity (R=100, queue 1000, 5000 jobs) | measured busy=50 (3 episodes), all delivered; Pending QA |
| slow mode | TestSourceSlowMode | busy=0; Pending QA |
| capacity drop | TestSourceCapacityDrop (150-queue, 200->20/s) | 6 episodes, rate settled ~13-26, none lost; Pending QA |
| outage | TestSourceOutageNoLossNoStorm, TestSourceDialAttemptsBounded | no loss, <=2 log lines/5 s; Pending QA |
| busy/bad_request/gone | TestSourceBusyNeverDrops, ...BadRequestDroppedOnce, ...GoneDropped | Pending QA |
| real stub | TestRealStubRunSource (rate 100, queue 1000, 3000 jobs) | delivered 3000, busy 0; Pending QA |

Known gaps: the pacer cannot avoid the occasional probe-induced busy when capacity is below RATE_MAX and the backlog is long (stable test: 50 busy acks over 5000 jobs); no Store integration yet (orchestrator); outage log/dial limits are per-process constants.
