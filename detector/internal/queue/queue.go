// Package queue defines the job queue abstraction (in-memory in Phase 1; persistence may replace it).
package queue

import (
	"context"

	"cldetector/internal/model"
)

// Queue retains jobs until acknowledged or judged invalid. Push never blocks the producer.
type Queue interface {
	Push(j model.Job)                          // non-blocking, never drops
	Next(ctx context.Context) (model.Job, error) // blocks until a job is ready or ctx is done
	Requeue(j model.Job)                       // acknowledgement uncertain / busy: retain for retry
	Len() int
}
