# W3 reconcile + pipeline-to-Store (P2-05, P2-06)

## Requirements
- R1 internal/reconcile.Reconciler: single-goroutine Run; Trigger non-blocking and coalescing (cap-1 channel): never two walks, a trigger during a walk yields exactly one more walk.
- R2 Walk: filepath.WalkDir (no symlink follow), regular files only, paced, lstat -> VersionOf, StatAt stamped right after lstat. Observe relevant files whose version differs from Store.Known (all on first launch).
- R3 After a COMPLETE walk only: unseen known paths whose lstat is ENOENT -> Store.Deleted; then MarkReconciled. Cancelled walk: neither.
- R4 OnExec seeds pipeline exec-state in the same walk; OnDone ends seeding. Counters: Walks, FilesSeen, Observed, Deleted, Incomplete, LastDurationNs, Running().
- R5 pipeline: event -> lstat -> Store.Observe(Ver, StatAt, Reason, ObservedAt); vanished -> Store.Deleted; KindOverflow -> WARNING + counter + Reconcile.Trigger("overflow"). Phase 1 semantics kept.

## Validation (evidence filled by QA; nothing pre-passed)
| Check | Test | Result |
|---|---|---|
| first launch incl. +x excluded ext, no irrelevant | TestFirstLaunchSubmitsAllRelevantIncludingExecExcluded | Pending QA |
| unchanged not resubmitted; modify/create/replace/chmod/delete | TestSecondLaunchAndOfflineChanges | Pending QA |
| stale walk loses | TestStaleWalkResultLosesToNewerLiveObservation | Pending QA |
| coalescing, no concurrency | TestTriggerCoalescingNeverConcurrent | Pending QA |
| overflow during reconcile re-arms | TestOverflowDuringReconcileRearms | Pending QA |
| symlink/outside docroot | TestNoSymlinkFollowAndOutsideDocroot | Pending QA |
| incomplete walk | TestIncompleteWalkDoesNotMarkReconciledOrDelete | Pending QA |
| pipeline Phase 1 behaviour + overflow trigger + Deleted | pipeline_test.go | Pending QA |
| Real kernel overflow end-to-end | needs integration | Not done |
