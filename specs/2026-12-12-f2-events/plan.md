# F2 plan
Files (detector/internal/events): buffer.go (unbounded FIFO + forwarder), walk.go (lstat-style walk, bounded async walkers), poll.go (epoll with ctx tick), inotify.go, fanotify.go (+sys_amd64/arm64.go for open_by_handle_at), select.go, tests.
Design: reader goroutine -> buffer.push (never blocks) -> forwarder -> out. inotify: wd->path map, rename rewrite via cookie, unmatched MOVED_FROM dirs dropped after 500 ms; IN_Q_OVERFLOW => Overflow + background re-walk to repair watches. fanotify: parse metadata + DFID_NAME, open_by_handle_at(O_PATH|O_DIRECTORY)+readlink, prefix filter, dir create/move => async walk.
Order: inotify + tests (commit) -> fanotify + Select + tests (unshare tmpfs) -> decisions.
Test commands: see validation.md.
