// Package events defines the filesystem event backend interface (fanotify, inotify).
package events

import (
	"context"

	"cldetector/internal/model"
)

// Backend delivers normalized events for everything under root until ctx is cancelled.
// Implementations must never block on downstream consumers for long: they write to out
// and the caller guarantees a draining goroutine (ingestion is independent of the scanner).
// Kernel queue overflow is reported as a KindOverflow event.
type Backend interface {
	Name() string
	Run(ctx context.Context, root string, out chan<- model.Event) error
}

// Contract (F2 backends):
//   - Backends watch/mark EVERYTHING under root (no extension/dir-name filtering: excluded
//     directories must stay observable for +x changes). Events outside root are dropped promptly.
//   - Symlinks are never followed. A directory moved/created in is watched first, then walked;
//     every regular file found is emitted as KindMovedTo (walk results), so consumers need no
//     special directory handling. The walk must not block kernel event consumption.
//   - Hardlinks: each name is its own Path.
//   - Overflow: emit KindOverflow (Path empty) and keep running.
