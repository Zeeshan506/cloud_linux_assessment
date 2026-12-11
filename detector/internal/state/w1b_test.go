package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
)

func TestDeletedAtNewerObserveSurvives(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	x := p("a", "x")
	t0 := clk.Now().UnixNano()
	s.Observe(Change{Path: x, Ver: ver(1), Reason: "created", StatAt: t0})
	// lstat (ENOENT) was taken at t0+5; a live event observed a re-created file at t0+10
	s.Observe(Change{Path: x, Ver: ver(2), Reason: "created", StatAt: t0 + 10})
	s.DeletedAt(x, t0+5)
	if v, ok := s.Known(x); !ok || v != ver(2) {
		t.Fatalf("fresh observation wiped: %v %v", v, ok)
	}
	if s.Stats().Pending != 1 {
		t.Fatal("pending lost")
	}
	s.DeletedAt(x, t0+10)
	if _, ok := s.Known(x); ok {
		t.Fatal("DeletedAt with statAt>=latest must apply")
	}
	s.Observe(Change{Path: x, Ver: ver(3), StatAt: t0 + 20})
	s.Deleted(x)
	if _, ok := s.Known(x); ok {
		t.Fatal("Deleted is unconditional")
	}
}

func TestBaselineNeedsCompletedReconcile(t *testing.T) {
	clk := newClock()
	dir := t.TempDir()
	s := newStore(t, dir, clk, nil)
	obs(s, p("a", "x"), 1, clk.Now())
	s.Sync()
	abandon(s) // killed mid first walk
	s2 := newStore(t, dir, clk, nil)
	if s2.Baseline() {
		t.Fatal("entries without a completed reconcile must not be a baseline")
	}
	s2.MarkReconciled(clk.Now())
	s2.Sync()
	abandon(s2)
	s3 := newStore(t, dir, clk, nil)
	defer s3.Close()
	if !s3.Baseline() {
		t.Fatal("completed reconcile must give baseline")
	}
}

func TestDefaultDirPerRoot(t *testing.T) {
	t.Setenv("DETECTOR_STATE_DIR", "")
	a, b := t.TempDir(), t.TempDir()
	da, db := DefaultDir(a), DefaultDir(b)
	if da == db || filepath.Base(da) == "cldetector" {
		t.Fatalf("dirs must differ per root: %s %s", da, db)
	}
	link := filepath.Join(t.TempDir(), "l")
	if err := os.Symlink(a, link); err != nil {
		t.Fatal(err)
	}
	if DefaultDir(link) != da {
		t.Fatal("symlinked root must resolve to the same dir")
	}
}

func TestOpenRefusesDifferentRoot(t *testing.T) {
	dir := t.TempDir()
	r1, r2 := t.TempDir(), t.TempDir()
	o := Options{Logf: func(string, ...any) {}}
	s, err := Open(dir, r1, o)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if _, err := Open(dir, r2, o); err == nil || !strings.Contains(err.Error(), "was written for root") {
		t.Fatalf("want refusal, got %v", err)
	}
	s, err = Open(dir, r1, o)
	if err != nil {
		t.Fatalf("same root must reopen: %v", err)
	}
	s.Close()
}

func TestCloseReturnsStorageErrorAndLogTransitions(t *testing.T) {
	clk := newClock()
	var failErr error
	var fmu sync.Mutex
	var logs []string
	s := newStore(t, t.TempDir(), clk, func(o *Options) {
		o.OpenFile = func(n string, fl int, pm os.FileMode) (File, error) {
			f, err := os.OpenFile(n, fl, pm)
			if err != nil {
				return nil, err
			}
			return failFile{f, &failErr, &fmu}, nil
		}
		o.Logf = func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) }
	})
	setFail := func(e error) { fmu.Lock(); failErr = e; fmu.Unlock() }
	nerr := func() int {
		n := 0
		for _, l := range logs {
			if strings.HasPrefix(l, "ERROR") {
				n++
			}
		}
		return n
	}
	obs(s, p("a", "x"), 1, clk.Now())
	setFail(syscall.ENOSPC)
	s.Sync()
	s.Sync()
	if nerr() != 1 {
		t.Fatalf("repeats must be rate-limited, first logged: %v", logs)
	}
	setFail(nil)
	s.Sync() // recovers
	obs(s, p("a", "z"), 1, clk.Now())
	setFail(syscall.EIO)
	s.Sync() // healthy -> unhealthy within the limiter window: must log immediately
	if nerr() != 2 {
		t.Fatalf("transition must log immediately: %v", logs)
	}
	if err := s.Close(); err == nil || !errors.Is(err, syscall.EIO) {
		t.Fatalf("Close must return the storage error, got %v", err)
	}
}
