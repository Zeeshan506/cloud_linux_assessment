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
	"strconv"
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
	// afterLstat is a test hook invoked right after a file's lstat.
	afterLstat func(path string)

	trig chan string

	Walks, FilesSeen, Observed, Deleted, LastDurationNs atomic.Int64
	Incomplete                                          atomic.Int64
	running                                             atomic.Bool
}

func New(root string, st state.Store, logf func(string, ...any)) *Reconciler {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &Reconciler{Root: root, Store: st, Logf: logf, Pace: time.Millisecond, PaceEvery: 50, trig: make(chan string, 1)}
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
		every = 50
	}
	complete := true
	walkErr := false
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
		if err != nil {
			// Missing/unreadable root or directory: the walk is not a full picture. Entries that
			// merely vanished mid-walk are benign.
			if path == r.Root || !errors.Is(err, fs.ErrNotExist) {
				r.Logf("WARNING: reconcile: walk error at %s: %v (walk will not be marked complete)", path, err)
				walkErr = true
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		// StatAt is taken BEFORE the lstat: any live event that sees a newer state stamps later.
		statAt := time.Now().UnixNano()
		fi, ierr := os.Lstat(path)
		if r.afterLstat != nil {
			r.afterLstat(path)
		}
		if ierr != nil {
			if !errors.Is(ierr, fs.ErrNotExist) {
				walkErr = true
			}
			return nil
		}
		if !fi.Mode().IsRegular() { // symlinks and specials are never scan targets
			if _, ok := r.Store.Known(path); ok {
				r.Store.DeletedAt(path, statAt) // known file replaced by a symlink/special: forget it
				del++
			}
			return nil
		}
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
		r.Store.Observe(state.Change{Path: path, Ver: v, Reason: reason, ObservedAt: job.Now(), StatAt: statAt, Priority: 1})
		obs++
		return nil
	})
	if err != nil || walkErr || ctx.Err() != nil {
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
			dAt := time.Now().UnixNano() // BEFORE the lstat: a newer Observe survives DeletedAt
			if _, lerr := os.Lstat(p); errors.Is(lerr, fs.ErrNotExist) {
				r.Store.DeletedAt(p, dAt)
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

// PaceFromEnv reads DETECTOR_RECONCILE_PACE (duration, default 1ms) and
// DETECTOR_RECONCILE_PACE_EVERY (entries, default 50).
func PaceFromEnv() (pace time.Duration, every int) {
	pace, every = time.Millisecond, 50
	if v := os.Getenv("DETECTOR_RECONCILE_PACE"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d >= 0 {
			pace = d
		}
	}
	if v := os.Getenv("DETECTOR_RECONCILE_PACE_EVERY"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			every = n
		}
	}
	return
}

// ResolveRoot returns root with symlinks resolved (WalkDir does not follow a symlinked root).
func ResolveRoot(root string) (string, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return root, err
	}
	res, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return abs, err
	}
	return res, nil
}
