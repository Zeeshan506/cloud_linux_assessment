# Validation — F2 (no PASS pre-filled)
Commands (from detector/):
- `go vet ./... && CGO_ENABLED=0 go test -count=1 ./...`  (inotify tests, Select; fanotify skip cleanly)
- `GOARCH=arm64 go vet ./internal/events`
- fanotify: `cd internal/events && go test -c -o /tmp/f2ev.test . && unshare -Urm sh -c 'mkdir -p /tmp/f2m && mount -t tmpfs t /tmp/f2m && F2_FAN_ROOT=/tmp/f2m /tmp/f2ev.test -test.v -test.run "Fanotify|Select"'`
| AC | automated test(s) | result |
|----|-------------------|--------|
| 01 | TestInotifyCreateCloseWrite, TestFanotifyBasic | Pending QA |
| 02 | TestInotifyAtomicReplaceAndHardlink, TestFanotifyBasic | Pending QA |
| 03 | TestInotifyAtomicReplaceAndHardlink, TestFanotifyBasic | Pending QA |
| 04 | TestInotifyMovedInDirNested, TestFanotifyMovedInDirAndNewDir | Pending QA |
| 05 | TestInotifyNewDirRace, TestInotifyDirRenameThenWrite, TestFanotifyMovedInDirAndNewDir | Pending QA |
| 09 | TestInotifyChmodAttrib, TestFanotifyBasic, TestInotifySymlinkNotFollowed | Pending QA |
| 16 | TestInotifyStalledConsumerNoLoss, TestInotifyBurstSlowConsumerNoLoss, TestInotifyForcedOverflowReported, TestFanotifyBurst | Pending QA |
| 17/18 | TestSelectFallbackLogs (backend choice); e2e is F3 | Pending |
Known gaps: no ext4/XFS/overlayfs run; fanotify tested on tmpfs only; FAN_UNLIMITED_QUEUE path not exercised; fanotify overflow not forced.
Independent QA: Pending. Manual acceptance: Pending.
