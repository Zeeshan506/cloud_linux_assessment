// Package pipeline turns normalized filesystem events into scanner jobs:
// event -> relevance (with +x override) -> settle -> lstat -> state.Store.Observe.
// It never blocks on the scanner: Observe only queues a journal record.
package pipeline

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"cldetector/internal/filter"
	"cldetector/internal/job"
	"cldetector/internal/model"
	"cldetector/internal/state"
)

// CreateSettle is how long a freshly created file waits for its close-write before being
// submitted anyway (covers hardlinks and files created but never closed promptly).
const CreateSettle = 500 * time.Millisecond

// Trigger asks for a reconciliation walk (implemented by reconcile.Reconciler).
type Trigger interface{ Trigger(reason string) }

type pend struct {
	at       float64   // first observation
	deadline time.Time // submit by this time if no close-write arrives
}

// Pipeline holds exec-state tracking and pending (settling) files.
type Pipeline struct {
	Root string
	St   state.Store
	Logf func(string, ...any)
	// Reconcile, if set, is triggered on kernel queue overflow.
	Reconcile Trigger

	mu      sync.Mutex
	exec    map[string]struct{} // paths known to carry an exec bit (startup scan builds it; NEVER submitted)
	pending map[string]pend

	// seeding is true until the startup exec inventory finishes. While true, an exec-bit ATTRIB is
	// always treated as a possible gain: the inventory walk may already have recorded the file
	// (stat'd after the chmod, before the event was processed), and a miss is worse than a duplicate.
	seeding atomic.Bool
	touched map[string]struct{} // paths seen in live events while seeding (guarded by mu)

	Overflows, Events, Submitted, Dropped atomic.Int64
}

// BeginSeeding must be called before events start flowing and before SeedExecState.
func (p *Pipeline) BeginSeeding() { p.seeding.Store(true) }

func New(root string, st state.Store, logf func(string, ...any)) *Pipeline {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &Pipeline{Root: root, St: st, Logf: logf, exec: map[string]struct{}{}, pending: map[string]pend{}, touched: map[string]struct{}{}}
}

func isExecMode(fi os.FileInfo) bool { return fi.Mode().IsRegular() && fi.Mode().Perm()&0o111 != 0 }

// SeedExec records an already-executable file without submitting anything (AC-07 needs the
// "before" state to tell a newly gained +x from utime/atime ATTRIB). Called by the reconcile walk.
func (p *Pipeline) SeedExec(path string) {
	p.mu.Lock()
	if _, t := p.touched[path]; t && p.seeding.Load() {
		p.mu.Unlock()
		return // a live event is newer than the walk's possibly stale lstat
	}
	p.exec[path] = struct{}{}
	p.mu.Unlock()
}

// EndSeeding is called when the seeding walk finished (complete or not).
func (p *Pipeline) EndSeeding() {
	p.seeding.Store(false)
	p.mu.Lock()
	p.touched = map[string]struct{}{}
	p.mu.Unlock()
}

// Run consumes events until ctx is done or in is closed.
func (p *Pipeline) Run(ctx context.Context, in <-chan model.Event) {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-in:
			if !ok {
				return
			}
			p.handle(ev)
		case <-tick.C:
			p.flushDue()
		}
	}
}

func (p *Pipeline) handle(ev model.Event) {
	p.Events.Add(1)
	if ev.Kind.Has(model.KindOverflow) {
		p.Overflows.Add(1)
		p.Logf("WARNING: kernel event queue OVERFLOW: events were lost; triggering reconciliation")
		if p.Reconcile != nil {
			p.Reconcile.Trigger("overflow")
		}
		return
	}
	if ev.Kind.Has(model.KindDir) {
		return // directory events carry no scan target; backends emit walk results as file events
	}
	if p.seeding.Load() {
		p.mu.Lock()
		p.touched[ev.Path] = struct{}{}
		p.mu.Unlock()
	}
	statAt := time.Now().UnixNano()
	fi, err := os.Lstat(ev.Path)
	if err != nil || !fi.Mode().IsRegular() { // gone, symlink or special: nothing to scan (AC-15/AC-10)
		p.Dropped.Add(1)
		p.forget(ev.Path)
		if filter.DocRootOf(ev.Path) != "" {
			p.St.DeletedAt(ev.Path, statAt) // vanished (or replaced by a symlink): forget the inventory entry
		}
		return
	}
	exec := isExecMode(fi)

	if ev.Kind.Has(model.KindAttrib) {
		// ATTRIB alone cannot tell chmod from utime/atime/link-count: act only on a NEWLY gained exec bit.
		p.mu.Lock()
		_, known := p.exec[ev.Path]
		if exec {
			p.exec[ev.Path] = struct{}{}
		} else {
			delete(p.exec, ev.Path)
		}
		p.mu.Unlock()
		if exec && (!known || p.seeding.Load()) && filter.DocRootOf(ev.Path) != "" {
			p.submit(ev.Path, model.ReasonModified, ev.At)
		}
		return
	}

	p.mu.Lock()
	if exec {
		p.exec[ev.Path] = struct{}{}
	}
	p.mu.Unlock()
	if !filter.Classify(p.Root, ev.Path, exec).Relevant {
		return
	}
	switch {
	case ev.Kind.Has(model.KindCreate):
		p.mu.Lock()
		if _, ok := p.pending[ev.Path]; !ok {
			p.pending[ev.Path] = pend{at: ev.At, deadline: time.Now().Add(CreateSettle)}
		}
		p.mu.Unlock()
	case ev.Kind.Has(model.KindCloseWrite):
		p.mu.Lock()
		pe, was := p.pending[ev.Path]
		delete(p.pending, ev.Path)
		p.mu.Unlock()
		if was {
			p.submit(ev.Path, model.ReasonCreated, pe.at)
		} else {
			p.submit(ev.Path, model.ReasonModified, ev.At)
		}
	case ev.Kind.Has(model.KindMovedTo):
		p.mu.Lock()
		delete(p.pending, ev.Path)
		p.mu.Unlock()
		p.submit(ev.Path, model.ReasonReplaced, ev.At)
	}
}

func (p *Pipeline) forget(path string) {
	p.mu.Lock()
	delete(p.pending, path)
	delete(p.exec, path)
	p.mu.Unlock()
}

func (p *Pipeline) flushDue() {
	now := time.Now()
	var due []string
	var ats []float64
	p.mu.Lock()
	for path, pe := range p.pending {
		if !now.Before(pe.deadline) {
			due = append(due, path)
			ats = append(ats, pe.at)
			delete(p.pending, path)
		}
	}
	p.mu.Unlock()
	for i, path := range due {
		p.submit(path, model.ReasonCreated, ats[i])
	}
}

func (p *Pipeline) submit(path, reason string, observed float64) {
	statAt := time.Now().UnixNano() // stamped BEFORE the lstat: orders this against reconcile walks
	fi, err := os.Lstat(path)
	if err != nil || !fi.Mode().IsRegular() {
		p.Dropped.Add(1) // vanished between event and stat (AC-15), or now a symlink/special
		if filter.DocRootOf(path) != "" {
			p.St.DeletedAt(path, statAt)
		}
		return
	}
	p.St.Observe(state.Change{Path: path, Ver: job.VersionOf(fi), Reason: reason, ObservedAt: observed, StatAt: statAt})
	p.Submitted.Add(1)
}
