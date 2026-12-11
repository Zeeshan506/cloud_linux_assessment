# F2 — Event backend + discovery + dir-move enumeration + overflow report
Source: roadmap F2 (ACs 01-05,09,16; part of 17/18), D-008/009/014/015/016, Backend contract in detector/internal/events/backend.go.
## Requirements
- R2.1 Two backends behind `Backend`: fanotify (FS mark, DFID_NAME) and inotify fallback; `Select` honours DETECTOR_BACKEND=auto|inotify|fanotify and logs choice + fallback reason.
- R2.2 Watch/mark everything under root (excluded dirs included); never follow symlinks; drop events outside root.
- R2.3 Reader never blocks on the consumer (unbounded buffer + forwarder); kernel overflow => KindOverflow, keep running.
- R2.4 New/moved-in directory: watch first (inotify), then walk and emit regular files as MovedTo.
- R2.5 inotify keeps wd->path correct across dir rename/move-out/removal.
- R2.6 Hardlinks = independent paths. Nameless ATTRIB ignored (fanotify). FAN_UNLIMITED_QUEUE opt-in (DETECTOR_FANOTIFY_UNLIMITED=1).
## Non-goals
+x state tracking, filtering, queue/scanner (F1/F3); XFS testing; startup scan of existing files.
## Acceptance criteria (IDs per roadmap; descriptions are F2's operational reading)
- AC-01 create + close-write of a file under root yields Create and CloseWrite with the file's path.
- AC-02 atomic replace (tmp + rename) yields MovedTo on the final name.
- AC-03 hardlink: write via a second name yields an event for that name.
- AC-04 directory moved into root: every nested regular file is emitted (MovedTo).
- AC-05 dir created then immediately written (makedirs race): file event not lost.
- AC-09 chmod +x yields Attrib with name; excluded dirs observed too.
- AC-16 50k-class burst with slow consumer: no kernel events missed; forced overflow reported as KindOverflow.
- AC-17/18 (partial) backend selectable and runs on both inotify and fanotify; e2e wiring is F3/orchestrator.
## Edge cases
Symlink to outside root; dir rename then write; dir moved out of root; watch limit (ENOSPC => Overflow); stale handle (ESTALE) skipped; btrfs FS mark => EXDEV => inotify.
## Open questions
Whether the grader is privileged (assumed; inotify fallback kept). Behaviour on XFS/overlayfs untested.
