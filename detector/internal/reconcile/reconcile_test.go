package reconcile

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"cldetector/internal/job"
	"cldetector/internal/model"
	"cldetector/internal/state"
)

func tree(t *testing.T) (root, pub string) {
	root = t.TempDir()
	pub = filepath.Join(root, "u1", "public_html")
	if err := os.MkdirAll(filepath.Join(pub, "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	return
}

func put(t *testing.T, p, body string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(p, []byte(body), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, mode); err != nil {
		t.Fatal(err)
	}
}

func newR(root string, st state.Store, t *testing.T) *Reconciler {
	r := New(root, st, t.Logf)
	r.Pace = 0
	return r
}

func paths(cs []state.Change) map[string]string {
	m := map[string]string{}
	for _, c := range cs {
		m[filepath.Base(c.Path)] = c.Reason
	}
	return m
}

func TestFirstLaunchSubmitsAllRelevantIncludingExecExcluded(t *testing.T) {
	root, pub := tree(t)
	put(t, filepath.Join(pub, "a.php"), "1", 0o644)
	put(t, filepath.Join(pub, "b.js"), "1", 0o644)
	put(t, filepath.Join(pub, "run.log"), "1", 0o755) // +x overrides exclusion
	put(t, filepath.Join(pub, "cache", "c.tmp"), "1", 0o755)
	put(t, filepath.Join(pub, "x.jpg"), "1", 0o644)
	put(t, filepath.Join(pub, "cache", "d.log"), "1", 0o644)
	put(t, filepath.Join(root, "u1", "outside.php"), "1", 0o644)
	st := newFake()
	r := newR(root, st, t)
	var execs []string
	r.OnExec = func(p string) { execs = append(execs, filepath.Base(p)) }
	r.walk(context.Background(), "t")
	got := paths(st.take())
	want := map[string]string{"a.php": "created", "b.js": "created", "run.log": "created", "c.tmp": "created"}
	if len(got) != len(want) {
		t.Fatalf("got %v want %v", got, want)
	}
	for k := range want {
		if got[k] != "created" {
			t.Fatalf("missing %s in %v", k, got)
		}
	}
	if len(execs) != 2 || st.marked != 1 {
		t.Fatalf("execs=%v marked=%d", execs, st.marked)
	}
}

func TestSecondLaunchAndOfflineChanges(t *testing.T) {
	root, pub := tree(t)
	a, b, c, d, e := filepath.Join(pub, "a.php"), filepath.Join(pub, "b.php"), filepath.Join(pub, "c.php"), filepath.Join(pub, "d.php"), filepath.Join(pub, "e.php")
	for _, f := range []string{a, b, c, d, e} {
		put(t, f, "1", 0o644)
	}
	st := newFake()
	newR(root, st, t).walk(context.Background(), "t")
	st.take()
	// persisted inventory, unchanged: nothing submitted
	newR(root, st, t).walk(context.Background(), "t")
	if cs := st.take(); len(cs) != 0 {
		t.Fatalf("unchanged resubmitted: %v", cs)
	}
	time.Sleep(2 * time.Millisecond)
	put(t, a, "22", 0o644)                            // size/mtime
	put(t, filepath.Join(pub, "new.php"), "1", 0o644) // create
	tmp := filepath.Join(pub, "tmp.new")              // atomic replace: new inode
	put(t, tmp, "1", 0o644)
	if err := os.Rename(tmp, b); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(c, 0o755); err != nil { // chmod +x
		t.Fatal(err)
	}
	os.Remove(d) // offline delete
	newR(root, st, t).walk(context.Background(), "t")
	got := paths(st.take())
	if got["a.php"] != "modified" || got["new.php"] != "created" || got["b.php"] != "replaced" || got["c.php"] != "modified" {
		t.Fatalf("got %v", got)
	}
	if _, ok := got["e.php"]; ok {
		t.Fatal("untouched file resubmitted")
	}
	if len(st.DeletedP) != 1 || st.DeletedP[0] != d {
		t.Fatalf("deleted=%v", st.DeletedP)
	}
}

func TestStaleWalkResultLosesToNewerLiveObservation(t *testing.T) {
	root, pub := tree(t)
	f := filepath.Join(pub, "a.php")
	put(t, f, "1", 0o644)
	st := newFake()
	r := newR(root, st, t)
	// the walk lstat's the file, then (OnExec fires between lstat and Observe) a live event sees a newer version.
	put(t, f, "1", 0o755)
	fi, _ := os.Lstat(f)
	r.OnExec = func(p string) {
		put(t, f, "newer-content", 0o755)
		fi2, _ := os.Lstat(f)
		st.Observe(state.Change{Path: f, Ver: job.VersionOf(fi2), Reason: "modified", StatAt: time.Now().UnixNano() + int64(time.Hour)})
	}
	_ = fi
	r.walk(context.Background(), "t")
	v, _ := st.Known(f)
	if v.Size != int64(len("newer-content")) {
		t.Fatalf("stale walk result overwrote newer live version: %+v", v)
	}
	if len(st.take()) != 1 {
		t.Fatal("only the live observation should have been recorded")
	}
}

func TestTriggerCoalescingNeverConcurrent(t *testing.T) {
	root, pub := tree(t)
	put(t, filepath.Join(pub, "a.php"), "1", 0o755)
	st := newFake()
	r := newR(root, st, t)
	var cur, max, walks atomic.Int32
	gate := make(chan struct{})
	r.OnExec = func(string) {
		n := cur.Add(1)
		if n > max.Load() {
			max.Store(n)
		}
		if walks.Add(1) == 1 {
			<-gate // hold the first walk open
		}
		cur.Add(-1)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	for walks.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	for i := 0; i < 10; i++ {
		r.Trigger("overflow")
	}
	close(gate)
	time.Sleep(200 * time.Millisecond)
	cancel()
	<-done
	if w := walks.Load(); w != 2 { // startup + exactly one coalesced re-walk
		t.Fatalf("walks=%d want 2", w)
	}
	if max.Load() != 1 {
		t.Fatalf("concurrent walks: %d", max.Load())
	}
}

func TestOverflowDuringReconcileRearms(t *testing.T) {
	root, pub := tree(t)
	put(t, filepath.Join(pub, "a.php"), "1", 0o755)
	st := newFake()
	r := newR(root, st, t)
	var walks atomic.Int32
	r.OnExec = func(string) {
		if walks.Add(1) == 2 { // second walk (triggered) is running: another overflow arrives
			r.Trigger("overflow-again")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	for walks.Load() < 1 {
		time.Sleep(time.Millisecond)
	}
	r.Trigger("overflow")
	time.Sleep(300 * time.Millisecond)
	cancel()
	<-done
	if w := walks.Load(); w != 3 {
		t.Fatalf("walks=%d want 3 (startup, overflow, re-armed)", w)
	}
}

func TestNoSymlinkFollowAndOutsideDocroot(t *testing.T) {
	root, pub := tree(t)
	other := t.TempDir()
	put(t, filepath.Join(other, "evil.php"), "1", 0o644)
	if err := os.Symlink(other, filepath.Join(pub, "linkdir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(other, "evil.php"), filepath.Join(pub, "link.php")); err != nil {
		t.Fatal(err)
	}
	put(t, filepath.Join(root, "u1", "private.php"), "1", 0o644)
	put(t, filepath.Join(pub, "ok.php"), "1", 0o644)
	st := newFake()
	newR(root, st, t).walk(context.Background(), "t")
	got := paths(st.take())
	if len(got) != 1 || got["ok.php"] != "created" {
		t.Fatalf("got %v", got)
	}
}

func TestIncompleteWalkDoesNotMarkReconciledOrDelete(t *testing.T) {
	root, pub := tree(t)
	for i := 0; i < 50; i++ {
		put(t, filepath.Join(pub, string(rune('a'+i%26))+string(rune('a'+i/26))+".php"), "1", 0o644)
	}
	st := newFake()
	st.known[filepath.Join(pub, "ghost.php")] = job.VersionOf(mustStat(t, filepath.Join(pub, "aa.php")))
	r := newR(root, st, t)
	ctx, cancel := context.WithCancel(context.Background())
	n := 0
	r.OnExec = func(string) {}
	r.PaceEvery = 1
	r.Pace = time.Millisecond
	go func() {
		time.Sleep(5 * time.Millisecond)
		cancel()
	}()
	_ = n
	r.walk(ctx, "t")
	if st.marked != 0 || len(st.DeletedP) != 0 {
		t.Fatalf("incomplete walk marked=%d deleted=%v", st.marked, st.DeletedP)
	}
	if r.Incomplete.Load() != 1 {
		t.Fatal("incomplete not counted")
	}
}

func mustStat(t *testing.T, p string) os.FileInfo {
	fi, err := os.Lstat(p)
	if err != nil {
		t.Fatal(err)
	}
	return fi
}

func TestStatAtTakenBeforeLstat(t *testing.T) {
	// Walk lstat's v1; before it can stamp/observe, a live event observes v2 (stamped later than
	// the walk's pre-lstat stamp). The walk's older result must lose. The old order (stamp after
	// lstat) would stamp after the hook and overwrite v2.
	root, pub := tree(t)
	f := filepath.Join(pub, "a.php")
	put(t, f, "1", 0o644)
	st := newFake()
	r := newR(root, st, t)
	r.afterLstat = func(p string) {
		time.Sleep(time.Millisecond)
		put(t, f, "version-two", 0o644)
		fi, _ := os.Lstat(f)
		st.Observe(state.Change{Path: f, Ver: job.VersionOf(fi), Reason: "modified", StatAt: time.Now().UnixNano()})
		time.Sleep(time.Millisecond)
	}
	r.walk(context.Background(), "t")
	if v, _ := st.Known(f); v.Size != int64(len("version-two")) {
		t.Fatalf("walk overwrote newer live version: %+v", v)
	}
}

func TestUnreadableDirOrMissingRootIsIncomplete(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores chmod 000")
	}
	root, pub := tree(t)
	put(t, filepath.Join(pub, "a.php"), "1", 0o644)
	bad := filepath.Join(pub, "locked")
	if err := os.Mkdir(bad, 0o755); err != nil {
		t.Fatal(err)
	}
	put(t, filepath.Join(bad, "b.php"), "1", 0o644)
	os.Chmod(bad, 0)
	defer os.Chmod(bad, 0o755)
	st := newFake()
	r := newR(root, st, t)
	r.walk(context.Background(), "t")
	if st.marked != 0 || r.Incomplete.Load() != 1 {
		t.Fatalf("marked=%d incomplete=%d", st.marked, r.Incomplete.Load())
	}
	st2 := newFake()
	r2 := newR(filepath.Join(root, "nope"), st2, t)
	r2.walk(context.Background(), "t")
	if st2.marked != 0 || r2.Incomplete.Load() != 1 {
		t.Fatal("missing root must be incomplete")
	}
}

func TestSymlinkReplacementForgetsKnownPath(t *testing.T) {
	root, pub := tree(t)
	f := filepath.Join(pub, "a.php")
	put(t, f, "1", 0o644)
	st := newFake()
	newR(root, st, t).walk(context.Background(), "t")
	os.Remove(f)
	if err := os.Symlink("/etc/hostname", f); err != nil {
		t.Fatal(err)
	}
	newR(root, st, t).walk(context.Background(), "t")
	if _, ok := st.Known(f); ok {
		t.Fatal("symlink replacement kept stale inventory")
	}
}

func TestDeletedAtOrderedAgainstNewerObserve(t *testing.T) {
	root, pub := tree(t)
	st := newFake()
	gone := filepath.Join(pub, "gone.php")
	st.known[gone] = model.Version{Ino: 1, Size: 1}
	st.statAt[gone] = time.Now().Add(time.Hour).UnixNano() // a live Observe newer than the ENOENT lstat
	newR(root, st, t).walk(context.Background(), "t")
	if _, ok := st.known[gone]; !ok || len(st.DeletedP) != 0 {
		t.Fatalf("newer observation wiped by stale delete: %v", st.DeletedP)
	}
}

func TestPaceFromEnvAndResolveRoot(t *testing.T) {
	t.Setenv("DETECTOR_RECONCILE_PACE", "3ms")
	t.Setenv("DETECTOR_RECONCILE_PACE_EVERY", "7")
	if p, e := PaceFromEnv(); p != 3*time.Millisecond || e != 7 {
		t.Fatal(p, e)
	}
	real := t.TempDir()
	link := filepath.Join(t.TempDir(), "l")
	os.Symlink(real, link)
	got, err := ResolveRoot(link)
	want, _ := filepath.EvalSymlinks(real)
	if err != nil || got != want {
		t.Fatal(got, want, err)
	}
}

func TestWalkObservesWithBulkPriority(t *testing.T) {
	root, pub := tree(t)
	put(t, filepath.Join(pub, "a.php"), "1", 0o644)
	put(t, filepath.Join(pub, "b.js"), "1", 0o644)
	st := newFake()
	newR(root, st, t).walk(context.Background(), "t")
	ch := st.take()
	if len(ch) != 2 {
		t.Fatalf("changes %v", ch)
	}
	for _, c := range ch {
		if c.Priority != 1 {
			t.Fatalf("reconcile Observe must use Priority 1: %+v", c)
		}
	}
}
