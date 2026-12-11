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
