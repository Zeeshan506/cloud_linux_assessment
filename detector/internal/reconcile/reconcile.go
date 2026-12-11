// Package reconcile walks the tree independently of kernel event reading and brings the
// durable state.Store in line with the disk: first launch submits every relevant file, later
// launches submit only new/changed files and forget deleted ones (P2-05); an overflow (or any
// other trigger) re-arms exactly one more walk and walks never overlap (P2-06).
package reconcile

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"cldetector/internal/filter"
	"cldetector/internal/job"
	"cldetector/internal/model"
	"cldetector/internal/state"
)

// Reconciler owns the full-tree walks. Use New.
type Reconciler struct {
	Root  string
	Store state.Store
	Logf  func(string, ...any)

	// Politeness: sleep Pace after every PaceEvery visited entries (defaults 200 / 1ms).
	Pace      time.Duration
	PaceEvery int

	// OnExec is called for every executable regular file seen under Root (relevant or not), so
	// the pipeline's exec-state inventory is seeded by this same walk.
	OnExec func(path string)
	// OnDone is called after every walk; complete=false when the walk was cut short.
	OnDone func(complete bool)

	trig chan string

	Walks, FilesSeen, Observed, Deleted, LastDurationNs atomic.Int64
	Incomplete                                          atomic.Int64
	running                                             atomic.Bool
}

func New(root string, st state.Store, logf func(string, ...any)) *Reconciler {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &Reconciler{Root: root, Store: st, Logf: logf, Pace: time.Millisecond, PaceEvery: 200, trig: make(chan string, 1)}
}

// Running reports whether a walk is in progress (diagnostics).
func (r *Reconciler) Running() bool { return r.running.Load() }

// Trigger requests a walk. Never blocks; requests made while one is pending or running coalesce
// into exactly one further walk.
func (r *Reconciler) Trigger(reason string) {
	select {
	case r.trig <- reason:
	default:
	}
}

// Run performs the startup walk, then one walk per (coalesced) trigger, until ctx is done.
// Single goroutine: walks can never overlap.
func (r *Reconciler) Run(ctx context.Context) {
	r.walk(ctx, "startup")
	for {
		select {
		case <-ctx.Done():
			return
		case why := <-r.trig:
			r.walk(ctx, why)
		}
	}
}

func (r *Reconciler) walk(ctx context.Context, why string) {
	r.running.Store(true)
	defer r.running.Store(false)
	start := time.Now()
	baseline := r.Store.Baseline()
	r.Logf("reconcile: walk start (%s, baseline=%v)", why, baseline)
	seen := map[string]struct{}{}
	var files, obs, del int64
	n := 0
	every := r.PaceEvery
	if every <= 0 {
		every = 200
	}
	complete := true
	err := filepath.WalkDir(r.Root, func(path string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if n++; n%every == 0 && r.Pace > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(r.Pace):
			}
		}
		if err != nil || d.IsDir() {
			return nil // unreadable/vanished entries are skipped; the next walk retries
		}
		if !d.Type().IsRegular() { // symlinks and specials are never scan targets
			return nil
		}
		fi, ierr := d.Info() // lstat
		if ierr != nil || !fi.Mode().IsRegular() {
			return nil
		}
		statAt := time.Now().UnixNano() // right after the lstat: orders this against live events
		files++
		exec := fi.Mode().Perm()&0o111 != 0
		if exec && r.OnExec != nil {
			r.OnExec(path)
		}
		if !filter.Classify(r.Root, path, exec).Relevant {
			return nil
		}
		seen[path] = struct{}{}
		v := job.VersionOf(fi)
		// First launch (baseline=false): everything relevant is observed as created. Later: only
		// files whose version differs from the inventory. Either way a version the store already
		// holds (e.g. from a live event during the walk) is skipped.
		reason := model.ReasonCreated
		if known, ok := r.Store.Known(path); ok {
			if known == v {
				return nil
			}
			reason = model.ReasonModified
			if known.Ino != v.Ino || known.Dev != v.Dev {
				reason = model.ReasonReplaced
			}
		}
		r.Store.Observe(state.Change{Path: path, Ver: v, Reason: reason, ObservedAt: job.Now(), StatAt: statAt})
		obs++
		return nil
	})
	if err != nil || ctx.Err() != nil {
		complete = false
	}
	if complete {
		var cand []string
		r.Store.ForEachKnown(func(p string, _ model.Version) {
			if _, ok := seen[p]; !ok {
				cand = append(cand, p)
			}
		})
		for _, p := range cand {
			if _, lerr := os.Lstat(p); errors.Is(lerr, fs.ErrNotExist) {
				r.Store.Deleted(p)
				del++
			}
		}
		r.Store.MarkReconciled(time.Now())
	} else {
		r.Incomplete.Add(1)
	}
	r.Walks.Add(1)
	r.FilesSeen.Add(files)
	r.Observed.Add(obs)
	r.Deleted.Add(del)
	r.LastDurationNs.Store(int64(time.Since(start)))
	r.Logf("reconcile: walk %s: files=%d observed=%d deleted=%d in %s", map[bool]string{true: "done", false: "INCOMPLETE"}[complete], files, obs, del, time.Since(start).Round(time.Millisecond))
	if r.OnDone != nil {
		r.OnDone(complete)
	}
}
