# W1 state store - requirements and validation notes (Pending QA)
Scope: P2-01, P2-02, P2-04, P2-08, P2-11. Code: detector/internal/state/{journal,persist,queue,codec}.go, tests journal_test.go.

## Requirements
R1 (P2-01) journaled CRC records, group commit <=SyncInterval(50ms), Observe never fsyncs; replay restores un-acked pending; ack crash-consistent.
R2 (P2-02) per-path dedup window W: coalesce to latest version, eligibleAt fixed by first change; older ack never clears newer pending; paths independent.
R3 (P2-04) round-robin across accounts, heavy account cannot starve light; per-account backoff does not block others.
R4 (P2-08) write/fsync/rename errors: sticky Health, counter, rate-limited ERROR log, work kept in memory, retried every interval; state dir inside root refused.
R5 (P2-11) snapshot compaction (at JournalMax and Close), bounded disk growth.

## Validation (evidence status: Pending QA - nothing marked PASS)
- [ ] R1 TestCrashReplay, TestUnsyncedLostButSyncedKept, TestTornTail (3 variants), TestSnapshotRestoresPendingAndInflight
- [ ] R2 TestDedupCoalesceKeepsEligibleAndLatest, TestChangeDuringInflightDeliveredAfterAck, TestAckOlderDoesNotClearNewerPending, TestStaleAndEqualIgnored, TestSameContentDifferentPathsIndependent
- [ ] R3 TestFairnessHeavyVsLight (100k heavy), TestFairRoundRobinInterleaves, TestBusyAccountDoesNotBlockOthers
- [ ] R4 TestStorageFailureKeepsWorkAndRecovers (ENOSPC, partial write), TestOpenRefusesDirInsideRoot, TestLockExclusion
- [ ] R5 TestCompactionBoundedGrowth
- [ ] Concurrency: TestConcurrentRace under -race
Commands: cd detector && go vet ./... && go test ./internal/state ; CGO_ENABLED=1 go test -race ./internal/state ; CGO_ENABLED=0 go build ./...
Known gaps: no real-SIGKILL process test (abandon() simulates it); no fsync-order fault injection for rename/dirsync; compaction latency at 1M paths not measured; Hot-path hours-long soak not run.
