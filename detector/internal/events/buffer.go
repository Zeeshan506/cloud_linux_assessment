package events

import (
	"context"
	"sync"

	"cldetector/internal/model"
)

// buffer is an unbounded in-memory FIFO between a kernel reader goroutine and the forwarder.
// push never blocks, so the reader keeps draining the kernel queue however slow the consumer is.
// Memory is the trade-off: a stalled consumer grows the buffer (one Event ~ 48 bytes + path).
type buffer struct {
	mu  sync.Mutex
	q   []model.Event
	sig chan struct{}
}

func newBuffer() *buffer { return &buffer{sig: make(chan struct{}, 1)} }

func (b *buffer) push(e model.Event) {
	b.mu.Lock()
	b.q = append(b.q, e)
	b.mu.Unlock()
	select {
	case b.sig <- struct{}{}:
	default:
	}
}

func (b *buffer) take() []model.Event {
	b.mu.Lock()
	q := b.q
	b.q = nil
	b.mu.Unlock()
	return q
}

// forward sends buffered events to out until ctx is done.
func (b *buffer) forward(ctx context.Context, out chan<- model.Event) {
	for {
		batch := b.take()
		if len(batch) == 0 {
			select {
			case <-b.sig:
				continue
			case <-ctx.Done():
				return
			}
		}
		for _, e := range batch {
			select {
			case out <- e:
			case <-ctx.Done():
				return
			}
		}
	}
}
