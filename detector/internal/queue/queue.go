// Package queue defines the job queue abstraction and its in-memory implementation.
//
// Memory behaviour and overload limits: Mem is an unbounded FIFO. Push never blocks and
// never drops, so under a sustained producer/scanner rate mismatch the queue grows by one
// model.Job (~100 bytes plus path) per pending job; e.g. a 50k burst costs roughly 10 MB.
// There is deliberately no cap, because dropping a change is worse than memory growth
// (missed change > duplicate). Len and HighWater expose depth so callers can report it;
// jobs scheduled with RequeueAfter are counted in Len while they wait. Persistence is out
// of scope for Phase 1, so a crash loses queued jobs.
package queue

import (
	"context"
	"sync"
	"time"

	"cldetector/internal/model"
)

// Queue retains jobs until acknowledged or judged invalid. Push never blocks the producer.
type Queue interface {
	Push(j model.Job)                            // non-blocking, never drops
	Next(ctx context.Context) (model.Job, error) // blocks until a job is ready or ctx is done
	Requeue(j model.Job)                         // acknowledgement uncertain: retain for retry now
	RequeueAfter(j model.Job, d time.Duration)   // busy: retain, deliverable after d (backoff)
	Len() int                                    // queued + delayed
	HighWater() int                              // maximum Len observed
}

// Mem is an unbounded in-memory FIFO implementing Queue. A path that is already waiting
// (queued, not yet handed to the scanner client) is not queued twice: the client revalidates
// path/size/mtime at send time, so the single waiting entry already covers every change that
// happened before it is sent. A path whose job is in flight or delayed (busy backoff) is NOT
// covered, so a change arriving then is queued again: no change is ever lost (AC-21 vs AC-13).
type Mem struct {
	mu      sync.Mutex
	items   []model.Job
	head    int
	waiting map[string]struct{}
	// NoCoalesce keeps duplicate waiting paths (tests that need same-path jobs in flight).
	NoCoalesce bool
	delayed    int
	high       int
	wake       chan struct{}
}

// New returns an empty in-memory queue.
func New() *Mem { return &Mem{wake: make(chan struct{}, 1), waiting: map[string]struct{}{}} }

func (q *Mem) lenLocked() int { return len(q.items) - q.head + q.delayed }

func (q *Mem) pushLocked(j model.Job) {
	if !q.NoCoalesce {
		if _, dup := q.waiting[j.Path]; dup {
			return
		}
		q.waiting[j.Path] = struct{}{}
	}
	q.items = append(q.items, j)
	if n := q.lenLocked(); n > q.high {
		q.high = n
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// Push appends j. Never blocks, never drops.
func (q *Mem) Push(j model.Job) {
	q.mu.Lock()
	q.pushLocked(j)
	q.mu.Unlock()
}

// Requeue re-adds a job whose acknowledgement was uncertain.
func (q *Mem) Requeue(j model.Job) { q.Push(j) }

// RequeueAfter re-adds j after d without blocking the caller.
func (q *Mem) RequeueAfter(j model.Job, d time.Duration) {
	q.mu.Lock()
	q.delayed++
	if n := q.lenLocked(); n > q.high {
		q.high = n
	}
	q.mu.Unlock()
	time.AfterFunc(d, func() {
		q.mu.Lock()
		q.delayed--
		q.pushLocked(j)
		q.mu.Unlock()
	})
}

// Next blocks until a job is available or ctx is done.
func (q *Mem) Next(ctx context.Context) (model.Job, error) {
	for {
		q.mu.Lock()
		if q.head < len(q.items) {
			j := q.items[q.head]
			delete(q.waiting, j.Path) // no-op under NoCoalesce
			q.items[q.head] = model.Job{}
			q.head++
			if q.head > 1024 && q.head*2 > len(q.items) {
				q.items = append([]model.Job(nil), q.items[q.head:]...)
				q.head = 0
			}
			more := q.head < len(q.items)
			q.mu.Unlock()
			if more {
				select {
				case q.wake <- struct{}{}:
				default:
				}
			}
			return j, nil
		}
		q.mu.Unlock()
		select {
		case <-q.wake:
		case <-ctx.Done():
			return model.Job{}, ctx.Err()
		}
	}
}

// Len returns queued plus delayed jobs.
func (q *Mem) Len() int { q.mu.Lock(); defer q.mu.Unlock(); return q.lenLocked() }

// HighWater returns the maximum depth observed.
func (q *Mem) HighWater() int { q.mu.Lock(); defer q.mu.Unlock(); return q.high }
