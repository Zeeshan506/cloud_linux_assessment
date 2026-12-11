package reconcile

import (
	"sync"
	"time"

	"cldetector/internal/model"
	"cldetector/internal/state"
)

// fakeStore honours the frozen rules: older StatAt ignored, equal version no-op.
type fakeStore struct {
	mu       sync.Mutex
	known    map[string]model.Version
	statAt   map[string]int64
	Changes  []state.Change
	DeletedP []string
	base     bool
	marked   int
}

func newFake() *fakeStore {
	return &fakeStore{known: map[string]model.Version{}, statAt: map[string]int64{}}
}

func (f *fakeStore) Observe(c state.Change) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if at, ok := f.statAt[c.Path]; ok && c.StatAt < at {
		return
	}
	if v, ok := f.known[c.Path]; ok && v == c.Ver {
		return
	}
	f.known[c.Path], f.statAt[c.Path] = c.Ver, c.StatAt
	f.Changes = append(f.Changes, c)
}
func (f *fakeStore) Deleted(p string) { f.DeletedAt(p, 1<<62) }
func (f *fakeStore) DeletedAt(p string, at int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s, ok := f.statAt[p]; ok && at < s {
		return
	}
	delete(f.known, p)
	f.DeletedP = append(f.DeletedP, p)
}
func (f *fakeStore) Known(p string) (model.Version, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.known[p]
	return v, ok
}
func (f *fakeStore) ForEachKnown(fn func(string, model.Version)) {
	f.mu.Lock()
	cp := map[string]model.Version{}
	for k, v := range f.known {
		cp[k] = v
	}
	f.mu.Unlock()
	for k, v := range cp {
		fn(k, v)
	}
}
func (f *fakeStore) Lease(time.Time) (state.Item, bool, time.Time) {
	return state.Item{}, false, time.Time{}
}
func (f *fakeStore) Ack(state.Item)                {}
func (f *fakeStore) Release(state.Item, time.Time) {}
func (f *fakeStore) Drop(state.Item)               {}
func (f *fakeStore) Wake() <-chan struct{}         { return nil }
func (f *fakeStore) Baseline() bool                { return f.base }
func (f *fakeStore) MarkReconciled(time.Time)      { f.marked++; f.base = true }
func (f *fakeStore) Stats() state.Stats            { return state.Stats{} }
func (f *fakeStore) Health() error                 { return nil }
func (f *fakeStore) Close() error                  { return nil }

func (f *fakeStore) take() []state.Change {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.Changes
	f.Changes = nil
	return c
}
