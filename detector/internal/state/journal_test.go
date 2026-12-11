package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"cldetector/internal/model"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) Add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

const root = "/srv/home"

func ver(n int64) model.Version { return model.Version{Dev: 1, Ino: 7, Size: n, MtimeNs: n * 1000} }

func newStore(t *testing.T, dir string, clk *clock, mod func(*Options)) *JournalStore {
	t.Helper()
	o := Options{DedupWindow: 2 * time.Second, SyncInterval: time.Hour, Now: clk.Now, Logf: func(string, ...any) {}}
	if mod != nil {
		mod(&o)
	}
	s, err := Open(dir, root, o)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func newClock() *clock { return &clock{t: time.Unix(1_700_000_000, 0)} }

// abandon simulates SIGKILL: stop the writer, drop the lock, no flush, no snapshot.
func abandon(s *JournalStore) {
	close(s.stop)
	<-s.done
	if s.f != nil {
		s.f.Close()
	}
	syscall.Flock(int(s.lock.Fd()), syscall.LOCK_UN)
	s.lock.Close()
}

func obs(s *JournalStore, p string, n int64, at time.Time) {
	s.Observe(Change{Path: p, Ver: ver(n), Reason: "modified", ObservedAt: float64(at.Unix()), StatAt: at.UnixNano() + n})
}

func p(acct, f string) string { return root + "/" + acct + "/" + f }

func TestDedupCoalesceKeepsEligibleAndLatest(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	path := p("a", "x.php")
	t0 := clk.Now()
	obs(s, path, 1, t0)
	for i := int64(2); i <= 10; i++ {
		clk.Add(100 * time.Millisecond)
		obs(s, path, i, clk.Now())
	}
	if _, ok, wake := s.Lease(clk.Now()); ok || !wake.Equal(t0.Add(2*time.Second)) {
		t.Fatalf("ok=%v wake=%v want eligible at first+W", ok, wake)
	}
	clk.Add(1100 * time.Millisecond)
	it, ok, _ := s.Lease(clk.Now())
	if !ok || it.Ver != ver(10) || it.ObservedAt != float64(t0.Unix()) {
		t.Fatalf("got %+v ok=%v", it, ok)
	}
	if st := s.Stats(); st.Coalesced != 9 {
		t.Fatalf("coalesced %d", st.Coalesced)
	}
}

func TestChangeDuringInflightDeliveredAfterAck(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	path := p("a", "x")
	obs(s, path, 1, clk.Now())
	clk.Add(2 * time.Second)
	it, ok, _ := s.Lease(clk.Now())
	if !ok {
		t.Fatal("no lease")
	}
	clk.Add(300 * time.Millisecond)
	obs(s, path, 2, clk.Now())
	clk.Add(5 * time.Second)
	if _, ok, _ := s.Lease(clk.Now()); ok {
		t.Fatal("must not lease a path that is in flight")
	}
	s.Ack(it) // ack of OLDER version
	it2, ok, _ := s.Lease(clk.Now())
	if !ok || it2.Ver != ver(2) {
		t.Fatalf("newer version lost: %+v %v", it2, ok)
	}
	s.Ack(it2)
	if st := s.Stats(); st.Pending != 0 || st.InFlight != 0 {
		t.Fatalf("%+v", st)
	}
	// next change after the send is eligible at lastSent+W
	obs(s, path, 3, clk.Now())
	_, ok, wake := s.Lease(clk.Now())
	if ok || !wake.Equal(clk.Now().Add(2*time.Second)) {
		t.Fatalf("wake %v now %v", wake, clk.Now())
	}
}

func TestAckOlderDoesNotClearNewerPending(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	path := p("a", "x")
	obs(s, path, 1, clk.Now())
	clk.Add(2 * time.Second)
	it, _, _ := s.Lease(clk.Now())
	obs(s, path, 2, clk.Now())
	s.Ack(Item{Path: path, Ver: ver(1)})
	_ = it
	if st := s.Stats(); st.Pending != 1 {
		t.Fatalf("pending=%d", st.Pending)
	}
	if v, _ := s.Known(path); v != ver(2) {
		t.Fatal("known")
	}
}

func TestStaleAndEqualIgnored(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	path := p("a", "x")
	now := clk.Now()
	s.Observe(Change{Path: path, Ver: ver(5), Reason: "modified", StatAt: now.UnixNano()})
	s.Observe(Change{Path: path, Ver: ver(4), Reason: "created", StatAt: now.UnixNano() - 10}) // stale walk
	if v, _ := s.Known(path); v != ver(5) {
		t.Fatalf("stale overwrote: %v", v)
	}
	s.Observe(Change{Path: path, Ver: ver(5), Reason: "modified", StatAt: now.UnixNano() + 5})
	if st := s.Stats(); st.Observed != 1 || st.Coalesced != 0 {
		t.Fatalf("%+v", st)
	}
	clk.Add(2 * time.Second)
	it, _, _ := s.Lease(clk.Now())
	s.Ack(it)
	s.Observe(Change{Path: path, Ver: ver(5), Reason: "modified", StatAt: now.UnixNano() + 9})
	if st := s.Stats(); st.Pending != 0 {
		t.Fatal("equal-to-acked must be a no-op")
	}
}

func TestSameContentDifferentPathsIndependent(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	obs(s, p("a", "x"), 1, clk.Now())
	obs(s, p("a", "y"), 1, clk.Now())
	clk.Add(2 * time.Second)
	n := 0
	for {
		it, ok, _ := s.Lease(clk.Now())
		if !ok {
			break
		}
		n++
		s.Ack(it)
	}
	if n != 2 {
		t.Fatalf("leased %d", n)
	}
}

func TestReleaseRetryAtAndNewerKept(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	path := p("a", "x")
	obs(s, path, 1, clk.Now())
	clk.Add(2 * time.Second)
	it, _, _ := s.Lease(clk.Now())
	retry := clk.Now().Add(30 * time.Second)
	s.Release(it, retry)
	if _, ok, wake := s.Lease(clk.Now()); ok || !wake.Equal(retry) {
		t.Fatalf("wake %v", wake)
	}
	clk.Add(30 * time.Second)
	it, ok, _ := s.Lease(clk.Now())
	if !ok || it.Attempts != 2 {
		t.Fatalf("%+v", it)
	}
	obs(s, path, 2, clk.Now()) // newer arrives while in flight
	s.Release(it, clk.Now().Add(10*time.Second))
	clk.Add(11 * time.Second)
	it, ok, _ = s.Lease(clk.Now())
	if !ok || it.Ver != ver(2) {
		t.Fatalf("release lost newer version: %+v", it)
	}
}

func TestDeletedDropsPendingAndInflightAckHarmless(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	a, b := p("a", "x"), p("a", "y")
	obs(s, a, 1, clk.Now())
	obs(s, b, 1, clk.Now())
	clk.Add(2 * time.Second)
	it, _, _ := s.Lease(clk.Now())
	s.Deleted(a)
	s.Deleted(b)
	s.Ack(it)
	s.Release(it, clk.Now())
	if _, ok := s.Known(a); ok {
		t.Fatal("known after delete")
	}
	if _, ok, _ := s.Lease(clk.Now()); ok {
		t.Fatal("deleted item leased")
	}
	if st := s.Stats(); st.Known != 0 || st.Pending != 0 || st.InFlight != 0 || st.Accounts != 0 {
		t.Fatalf("%+v", st)
	}
}

func TestCrashReplay(t *testing.T) {
	clk := newClock()
	dir := t.TempDir()
	s := newStore(t, dir, clk, nil)
	x, y, z, w := p("a", "x"), p("a", "y"), p("b", "z"), p("b", "w")
	obs(s, x, 1, clk.Now())
	obs(s, y, 1, clk.Now())
	obs(s, z, 1, clk.Now())
	obs(s, w, 1, clk.Now())
	obs(s, x, 2, clk.Now()) // latest version wins
	clk.Add(2 * time.Second)
	// lease y and ack it; lease w but crash in flight; delete z
	var leased []Item
	for i := 0; i < 4; i++ {
		it, ok, _ := s.Lease(clk.Now())
		if ok {
			leased = append(leased, it)
		}
	}
	for _, it := range leased {
		if it.Path == y {
			s.Ack(it)
		}
	}
	s.Deleted(z)
	s.MarkReconciled(clk.Now())
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	abandon(s)

	s2 := newStore(t, dir, clk, nil)
	defer s2.Close()
	if !s2.Baseline() {
		t.Fatal("baseline")
	}
	got := map[string]model.Version{}
	for {
		it, ok, _ := s2.Lease(clk.Now())
		if !ok {
			break
		}
		got[it.Path] = it.Ver
	}
	if len(got) != 2 || got[x] != ver(2) || got[w] != ver(1) {
		t.Fatalf("replayed %v", got)
	}
	if s2.Stats().Replayed != 2 {
		t.Fatalf("replayed counter %d", s2.Stats().Replayed)
	}
	if v, ok := s2.Known(y); !ok || v != ver(1) {
		t.Fatal("acked inventory lost")
	}
	if _, ok := s2.Known(z); ok {
		t.Fatal("deleted resurrected")
	}
}

func TestUnsyncedLostButSyncedKept(t *testing.T) {
	clk := newClock()
	dir := t.TempDir()
	s := newStore(t, dir, clk, nil)
	s.MarkReconciled(clk.Now())
	obs(s, p("a", "x"), 1, clk.Now())
	s.Sync()
	obs(s, p("a", "y"), 1, clk.Now()) // not synced
	abandon(s)
	s2 := newStore(t, dir, clk, nil)
	defer s2.Close()
	if _, ok := s2.Known(p("a", "x")); !ok {
		t.Fatal("synced record lost")
	}
	if s2.Baseline() != true {
		t.Fatal("baseline expected")
	}
}

func TestFirstLaunchNoBaseline(t *testing.T) {
	s := newStore(t, t.TempDir(), newClock(), nil)
	defer s.Close()
	if s.Baseline() {
		t.Fatal("fresh dir must not have baseline")
	}
}

func TestTornTail(t *testing.T) {
	for _, tc := range []struct {
		name string
		mut  func(path string)
	}{
		{"truncated-mid-record", func(f string) { st, _ := os.Stat(f); os.Truncate(f, st.Size()-5) }},
		{"garbage-appended", func(f string) {
			h, _ := os.OpenFile(f, os.O_APPEND|os.O_WRONLY, 0)
			h.Write([]byte{9, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7})
			h.Close()
		}},
		{"bitflip-last", func(f string) {
			b, _ := os.ReadFile(f)
			b[len(b)-2] ^= 0xff
			os.WriteFile(f, b, 0o600)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := newClock()
			dir := t.TempDir()
			s := newStore(t, dir, clk, nil)
			obs(s, p("a", "x"), 1, clk.Now())
			obs(s, p("a", "y"), 1, clk.Now())
			s.Sync()
			abandon(s)
			tc.mut(filepath.Join(dir, "journal.0"))
			s2 := newStore(t, dir, clk, nil)
			if _, ok := s2.Known(p("a", "x")); !ok {
				t.Fatal("record before the torn one must survive")
			}
			obs(s2, p("a", "n"), 1, clk.Now())
			s2.Sync()
			abandon(s2)
			s3 := newStore(t, dir, clk, nil) // journal must have been truncated, so new appends replay
			defer s3.Close()
			if _, ok := s3.Known(p("a", "n")); !ok {
				t.Fatal("append after torn tail lost")
			}
		})
	}
}

func TestFairnessHeavyVsLight(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	for i := 0; i < 100000; i++ {
		obs(s, p("heavy", fmt.Sprintf("f%d.php", i)), 1, clk.Now())
	}
	clk.Add(500 * time.Millisecond)
	obs(s, p("light", "x.php"), 1, clk.Now())
	clk.Add(10 * time.Second)
	start := time.Now()
	n := 0
	lightAt := -1
	for ; n < 20; n++ {
		it, ok, _ := s.Lease(clk.Now())
		if !ok {
			t.Fatal("expected work")
		}
		if it.Account == "light" {
			lightAt = n
		}
	}
	if lightAt < 0 || lightAt > 1 {
		t.Fatalf("light account served at lease #%d (want within one round)", lightAt)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("lease too slow: %v", d)
	}
}

func TestFairRoundRobinInterleaves(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	for i := 0; i < 5; i++ {
		for _, a := range []string{"a", "b", "c"} {
			obs(s, p(a, fmt.Sprint(i)), 1, clk.Now())
		}
	}
	clk.Add(2 * time.Second)
	var seq string
	for i := 0; i < 15; i++ {
		it, ok, _ := s.Lease(clk.Now())
		if !ok {
			t.Fatal("none")
		}
		seq += it.Account
	}
	for i := 0; i < 15; i += 3 {
		w := seq[i : i+3]
		if w[0] == w[1] || w[1] == w[2] || w[0] == w[2] {
			t.Fatalf("round %d not one-per-account: %s", i/3, seq)
		}
	}
}

func TestBusyAccountDoesNotBlockOthers(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	obs(s, p("a", "x"), 1, clk.Now())
	clk.Add(2 * time.Second)
	it, _, _ := s.Lease(clk.Now())
	s.Release(it, clk.Now().Add(time.Minute)) // a is backing off
	obs(s, p("b", "y"), 1, clk.Now())
	clk.Add(2 * time.Second)
	it, ok, _ := s.Lease(clk.Now())
	if !ok || it.Account != "b" {
		t.Fatalf("%+v %v", it, ok)
	}
}

func TestWakeSignalsEarlierEligibility(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, func(o *Options) { o.DedupWindow = 10 * time.Second })
	defer s.Close()
	s.Lease(clk.Now()) // idle
	obs(s, p("a", "x"), 1, clk.Now())
	select {
	case <-s.Wake():
	default:
		t.Fatal("no wake after idle")
	}
}

func TestCompactionBoundedGrowth(t *testing.T) {
	clk := newClock()
	dir := t.TempDir()
	s := newStore(t, dir, clk, func(o *Options) { o.JournalMax = 8 << 10; o.DedupWindow = time.Millisecond })
	var maxTotal int64
	for i := 0; i < 20000; i++ {
		path := p("a", fmt.Sprint(i%20))
		obs(s, path, int64(i+1), clk.Now())
		clk.Add(2 * time.Millisecond)
		if it, ok, _ := s.Lease(clk.Now()); ok {
			s.Ack(it)
		}
		if i%50 == 0 {
			s.Sync()
			var tot int64
			ents, _ := os.ReadDir(dir)
			for _, e := range ents {
				if fi, err := e.Info(); err == nil {
					tot += fi.Size()
				}
			}
			if tot > maxTotal {
				maxTotal = tot
			}
		}
	}
	if maxTotal > 64<<10 {
		t.Fatalf("on-disk state grew to %d bytes", maxTotal)
	}
	s.Sync()
	s.Close()
	s2 := newStore(t, dir, clk, nil)
	defer s2.Close()
	if st := s2.Stats(); st.Known != 20 || st.Pending != 0 {
		t.Fatalf("after compaction+close+reopen: %+v", st)
	}
	if v, _ := s2.Known(p("a", "19")); v != ver(20000) {
		t.Fatalf("latest version %v", v)
	}
}

func TestSnapshotRestoresPendingAndInflight(t *testing.T) {
	clk := newClock()
	dir := t.TempDir()
	s := newStore(t, dir, clk, func(o *Options) { o.JournalMax = 1 })
	obs(s, p("a", "x"), 1, clk.Now())
	obs(s, p("a", "y"), 1, clk.Now())
	clk.Add(2 * time.Second)
	it, _, _ := s.Lease(clk.Now()) // in flight across the snapshot
	s.Sync()                       // triggers compaction
	if _, err := os.Stat(filepath.Join(dir, "snapshot")); err != nil {
		t.Fatal("no snapshot", err)
	}
	s.Ack(it)
	s.Sync()
	abandon(s)
	s2 := newStore(t, dir, clk, nil)
	defer s2.Close()
	if st := s2.Stats(); st.Pending != 1 {
		t.Fatalf("%+v (acked item must not return, unacked one must)", st)
	}
}

type failFile struct {
	File
	fail *error
	mu   *sync.Mutex
}

func (f failFile) WriteAt(b []byte, off int64) (int, error) {
	f.mu.Lock()
	err := *f.fail
	f.mu.Unlock()
	if err != nil {
		n := len(b) / 2
		f.File.WriteAt(b[:n], off) // partial write, like a real ENOSPC
		return n, err
	}
	return f.File.WriteAt(b, off)
}

func TestStorageFailureKeepsWorkAndRecovers(t *testing.T) {
	clk := newClock()
	dir := t.TempDir()
	var failErr error
	var fmu sync.Mutex
	var logs []string
	s := newStore(t, dir, clk, func(o *Options) {
		o.OpenFile = func(n string, fl int, pm os.FileMode) (File, error) {
			f, err := os.OpenFile(n, fl, pm)
			if err != nil {
				return nil, err
			}
			return failFile{f, &failErr, &fmu}, nil
		}
		o.Logf = func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) }
	})
	x, y := p("a", "x"), p("a", "y")
	obs(s, x, 1, clk.Now())
	s.Sync()
	fmu.Lock()
	failErr = &os.PathError{Op: "write", Path: "journal", Err: syscall.ENOSPC}
	fmu.Unlock()
	obs(s, y, 1, clk.Now())
	obs(s, y, 2, clk.Now())
	if err := s.Sync(); err == nil {
		t.Fatal("expected failure")
	}
	h := s.Health()
	if h == nil || !errors.Is(h, syscall.ENOSPC) {
		t.Fatalf("health %v", h)
	}
	if s.StorageErrors() < 1 || len(logs) == 0 {
		t.Fatalf("counter/log missing: %d %v", s.StorageErrors(), logs)
	}
	// service continues from memory
	clk.Add(2 * time.Second)
	it, ok, _ := s.Lease(clk.Now())
	if !ok {
		t.Fatal("lease must work while storage is failing")
	}
	s.Ack(it)
	it2, ok, _ := s.Lease(clk.Now())
	if !ok {
		t.Fatal("second lease")
	}
	if it2.Path == y && it2.Ver != ver(2) {
		t.Fatal("latest version")
	}
	s.Ack(it2)
	s.Sync() // still failing, keeps retrying
	fmu.Lock()
	failErr = nil
	fmu.Unlock()
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if s.Health() != nil {
		t.Fatal("health must clear")
	}
	abandon(s)
	s2 := newStore(t, dir, clk, nil)
	defer s2.Close()
	if v, ok := s2.Known(y); !ok || v != ver(2) {
		t.Fatalf("buffered records not persisted after recovery: %v %v", v, ok)
	}
	if st := s2.Stats(); st.Pending != 0 {
		t.Fatalf("acks lost: %+v", st)
	}
}

func TestOpenRefusesDirInsideRoot(t *testing.T) {
	r := t.TempDir()
	link := filepath.Join(t.TempDir(), "lnk")
	os.Symlink(r, link)
	for _, d := range []string{filepath.Join(r, "state"), filepath.Join(link, "state"), r, filepath.Join(r, "a", "b", "c")} {
		if _, err := Open(d, r, Options{}); err == nil {
			t.Fatalf("expected refusal for %s", d)
		}
	}
	if _, err := os.Stat(filepath.Join(r, "state")); err == nil {
		t.Fatal("refused dir must not be created")
	}
	s, err := Open(t.TempDir(), r, Options{})
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
}

func TestLockExclusion(t *testing.T) {
	dir := t.TempDir()
	s := newStore(t, dir, newClock(), nil)
	if _, err := Open(dir, root, Options{}); err == nil {
		t.Fatal("second Open must fail")
	}
	s.Close()
	s2, err := Open(dir, root, Options{})
	if err != nil {
		t.Fatal(err)
	}
	s2.Close()
	fi, _ := os.Stat(dir)
	if fi.Mode().Perm() != 0o700 {
		t.Fatalf("perm %v", fi.Mode())
	}
}

func TestOptionsFromEnvAndDefaultDir(t *testing.T) {
	t.Setenv("DETECTOR_DEDUP_WINDOW", "500ms")
	t.Setenv("DETECTOR_SYNC_INTERVAL", "10ms")
	t.Setenv("DETECTOR_JOURNAL_MAX", "2M")
	o := OptionsFromEnv()
	if o.DedupWindow != 500*time.Millisecond || o.SyncInterval != 10*time.Millisecond || o.JournalMax != 2<<20 {
		t.Fatalf("%+v", o)
	}
	t.Setenv("DETECTOR_STATE_DIR", "/x/y")
	if DefaultDir("/r") != "/x/y" {
		t.Fatal("env dir")
	}
}

func TestConcurrentRace(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, func(o *Options) { o.DedupWindow = time.Microsecond; o.SyncInterval = time.Millisecond })
	defer s.Close()
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				obs(s, p(fmt.Sprint("acc", g), fmt.Sprint(i%50)), int64(i+1), clk.Now())
				if i%100 == 0 {
					s.Deleted(p(fmt.Sprint("acc", g), "3"))
				}
			}
		}(g)
	}
	stop := make(chan struct{})
	var cw sync.WaitGroup
	for g := 0; g < 3; g++ {
		cw.Add(1)
		go func() {
			defer cw.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				clk.Add(time.Millisecond)
				it, ok, _ := s.Lease(clk.Now())
				if ok {
					s.Ack(it)
				}
				s.Stats()
				s.Health()
			}
		}()
	}
	wg.Wait()
	close(stop)
	cw.Wait()
}

func TestLateAckOfOldVersionKeepsNewerLease(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	path := p("a", "x")
	obs(s, path, 1, clk.Now())
	clk.Add(2 * time.Second)
	old, _, _ := s.Lease(clk.Now())
	obs(s, path, 2, clk.Now())
	s.Ack(old)
	clk.Add(5 * time.Second)
	cur, ok, _ := s.Lease(clk.Now())
	if !ok || cur.Ver != ver(2) {
		t.Fatalf("%+v", cur)
	}
	s.Ack(old) // duplicate/late ack of the old version
	s.Release(old, clk.Now())
	s.Drop(old)
	if st := s.Stats(); st.InFlight != 1 {
		t.Fatalf("late old ack/release/drop resolved the newer lease: %+v", st)
	}
	if v, _ := s.Known(path); v != ver(2) {
		t.Fatalf("known regressed to %v", v)
	}
	s.Release(cur, clk.Now().Add(time.Second))
	clk.Add(2 * time.Second)
	again, ok, _ := s.Lease(clk.Now())
	if !ok || again.Ver != ver(2) {
		t.Fatal("newer version lost after release")
	}
}

func TestSyncDirFailureAfterRenameStillSwitchesJournal(t *testing.T) {
	clk := newClock()
	dir := t.TempDir()
	failDir := false
	s := newStore(t, dir, clk, func(o *Options) {
		o.JournalMax = 1
		o.SyncDir = func(d string) error {
			if failDir {
				return syscall.EIO
			}
			return syncDir(d)
		}
	})
	obs(s, p("a", "x"), 1, clk.Now())
	failDir = true
	if err := s.Sync(); err == nil || s.Health() == nil {
		t.Fatalf("expected health error, got %v", err)
	}
	obs(s, p("a", "y"), 1, clk.Now())
	failDir = false
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	abandon(s)
	s2 := newStore(t, dir, clk, nil)
	defer s2.Close()
	if _, ok := s2.Known(p("a", "y")); !ok {
		t.Fatal("record appended after failed dir sync was lost with the old journal generation")
	}
	if _, ok := s2.Known(p("a", "x")); !ok {
		t.Fatal("snapshot content lost")
	}
}

func TestCorruptSnapshotFallsBackToPrev(t *testing.T) {
	clk := newClock()
	dir := t.TempDir()
	s := newStore(t, dir, clk, func(o *Options) { o.JournalMax = 1 })
	obs(s, p("a", "x"), 1, clk.Now())
	s.Sync() // snapshot 1
	obs(s, p("a", "y"), 1, clk.Now())
	s.Close() // final snapshot 2, snapshot.prev = snapshot 1
	if _, err := os.Stat(filepath.Join(dir, "snapshot.prev")); err != nil {
		t.Fatal("no snapshot.prev", err)
	}
	b, _ := os.ReadFile(filepath.Join(dir, "snapshot"))
	b[len(b)/2] ^= 0xff
	os.WriteFile(filepath.Join(dir, "snapshot"), b, 0o600)
	var logs []string
	s2 := newStore(t, dir, clk, func(o *Options) { o.Logf = func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) } })
	if s2.Health() == nil || len(logs) == 0 {
		t.Fatalf("fallback must be loud: %v %v", s2.Health(), logs)
	}
	if s2.Baseline() {
		t.Fatal("Baseline must be false after fallback")
	}
	if _, ok := s2.Known(p("a", "x")); !ok {
		t.Fatal("prev snapshot content missing")
	}
	s2.Close()
	s3 := newStore(t, dir, clk, nil) // still owes a reconcile until MarkReconciled
	if s3.Baseline() {
		t.Fatal("baseline must stay false until a reconcile completes")
	}
	s3.MarkReconciled(clk.Now())
	s3.Close()
	s4 := newStore(t, dir, clk, nil)
	defer s4.Close()
	if !s4.Baseline() {
		t.Fatal("baseline after reconcile")
	}
}

func TestAckSentVer(t *testing.T) {
	setup := func() (*JournalStore, *clock, Item, string) {
		clk := newClock()
		s := newStore(t, t.TempDir(), clk, nil)
		path := p("a", "x")
		obs(s, path, 1, clk.Now())
		clk.Add(2 * time.Second)
		it, ok, _ := s.Lease(clk.Now())
		if !ok {
			t.Fatal("lease")
		}
		return s, clk, it, path
	}
	t.Run("a-sent-newer-resolves-and-dedups", func(t *testing.T) {
		s, clk, it, path := setup()
		defer s.Close()
		it.SentVer = ver(2)
		s.Ack(it)
		if st := s.Stats(); st.InFlight != 0 || st.Pending != 0 {
			t.Fatalf("%+v", st)
		}
		s.Observe(Change{Path: path, Ver: ver(2), Reason: "modified", StatAt: clk.Now().UnixNano() + 99})
		if st := s.Stats(); st.Pending != 0 {
			t.Fatal("Observe(v2) after sending v2 must be a no-op")
		}
	})
	t.Run("b-newer-pending-stays", func(t *testing.T) {
		s, clk, it, path := setup()
		defer s.Close()
		obs(s, path, 3, clk.Now())
		it.SentVer = ver(2)
		s.Ack(it)
		if st := s.Stats(); st.InFlight != 0 || st.Pending != 1 {
			t.Fatalf("%+v", st)
		}
		clk.Add(5 * time.Second)
		if n, ok, _ := s.Lease(clk.Now()); !ok || n.Ver != ver(3) {
			t.Fatalf("%+v", n)
		}
	})
	t.Run("c-sent-same-pending-newer", func(t *testing.T) {
		s, clk, it, path := setup()
		defer s.Close()
		obs(s, path, 2, clk.Now())
		s.Ack(it)
		if st := s.Stats(); st.InFlight != 0 || st.Pending != 1 {
			t.Fatalf("%+v", st)
		}
	})
}
