package events

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cldetector/internal/model"
)

type collector struct {
	mu  sync.Mutex
	evs []model.Event
}

func (c *collector) snapshot() []model.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]model.Event(nil), c.evs...)
}

func (c *collector) has(path string, k model.Kind) bool {
	for _, e := range c.snapshot() {
		if e.Path == path && e.Kind.Has(k) {
			return true
		}
	}
	return false
}

func (c *collector) count(k model.Kind) int {
	n := 0
	for _, e := range c.snapshot() {
		if e.Kind.Has(k) {
			n++
		}
	}
	return n
}

// startBackend runs b on root and returns once it is live (probe-file handshake).
func startBackend(t *testing.T, b Backend, root string, hold <-chan struct{}) (*collector, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan model.Event, 16)
	c := &collector{}
	go func() {
		if hold != nil {
			<-hold
		}
		for {
			select {
			case e := <-out:
				c.mu.Lock()
				c.evs = append(c.evs, e)
				c.mu.Unlock()
			case <-ctx.Done():
				return
			}
		}
	}()
	errc := make(chan error, 1)
	go func() { errc <- b.Run(ctx, root, out) }()
	ready := filepath.Join(root, ".ready")
	for i := 0; ; i++ {
		os.WriteFile(ready, []byte("x"), 0o644)
		time.Sleep(50 * time.Millisecond)
		if c.has(ready, model.KindCloseWrite) {
			break
		}
		select {
		case err := <-errc:
			cancel()
			t.Fatalf("backend exited: %v", err)
		default:
		}
		if i > 100 {
			cancel()
			t.Fatal("backend never became ready")
		}
	}
	t.Cleanup(cancel)
	return c, cancel
}

func waitFor(t *testing.T, what string, f func() bool) {
	t.Helper()
	for i := 0; i < 100; i++ {
		if f() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func write(t *testing.T, p, s string) {
	t.Helper()
	if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
}

func mkdirs(t *testing.T, p string) {
	t.Helper()
	if err := os.MkdirAll(p, 0o755); err != nil {
		t.Fatal(err)
	}
}

func ctxCancel() (context.Context, context.CancelFunc) {
	return context.WithCancel(context.Background())
}

// startBackendNoHandshake starts b with an always-draining consumer and no readiness probe.
func startBackendNoHandshake(b Backend, root string) (*collector, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan model.Event, 16)
	c := &collector{}
	go func() {
		for {
			select {
			case e := <-out:
				c.mu.Lock()
				c.evs = append(c.evs, e)
				c.mu.Unlock()
			case <-ctx.Done():
				return
			}
		}
	}()
	go b.Run(ctx, root, out)
	return c, cancel
}
