package scanner

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cldetector/internal/model"
	"cldetector/internal/pacer"
	"cldetector/internal/state"
)

// memSource is an in-memory Source obeying the Store rules used by the client (retryAt, in-flight).
type memSource struct {
	mu       sync.Mutex
	items    []*msItem
	wake     chan struct{}
	dupLease int
}

type msItem struct {
	it             state.Item
	retryAt        time.Time
	state          string // pending|inflight|acked|dropped
	releases, acks int
	sent           model.Version
}

func newMemSource(paths []string) *memSource {
	s := &memSource{wake: make(chan struct{}, 1)}
	for _, p := range paths {
		s.items = append(s.items, &msItem{it: state.Item{Path: p, Account: "a", Reason: "created", ObservedAt: 1}, state: "pending"})
	}
	return s
}

func (s *memSource) Lease(now time.Time) (state.Item, bool, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var wake time.Time
	for _, m := range s.items {
		if m.state != "pending" {
			continue
		}
		if !m.retryAt.After(now) {
			m.state = "inflight"
			return m.it, true, time.Time{}
		}
		if wake.IsZero() || m.retryAt.Before(wake) {
			wake = m.retryAt
		}
	}
	return state.Item{}, false, wake
}

func (s *memSource) find(it state.Item) *msItem {
	for _, m := range s.items {
		if m.it.Path == it.Path {
			return m
		}
	}
	return nil
}

func (s *memSource) Ack(it state.Item) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.find(it)
	if m.state != "inflight" {
		s.dupLease++
	}
	m.state, m.acks = "acked", m.acks+1
	if it.Ver != m.it.Ver {
		s.dupLease++ // lease identity must be untouched
	}
	m.sent = it.SentVer
	if m.sent == (model.Version{}) {
		m.sent = it.Ver
	}
}
func (s *memSource) Release(it state.Item, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.find(it)
	if m.state != "inflight" {
		s.dupLease++
	}
	m.state, m.retryAt, m.releases = "pending", at, m.releases+1
}
func (s *memSource) Drop(it state.Item) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.find(it).state = "dropped"
}
func (s *memSource) Wake() <-chan struct{} { return s.wake }
func (s *memSource) count(st string) (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.items {
		if m.state == st {
			n++
		}
	}
	return
}
func (s *memSource) maxReleases() (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.items {
		if m.releases > n {
			n = m.releases
		}
	}
	return
}

func mkFiles(t *testing.T, n int) []string {
	dir := t.TempDir()
	var ps []string
	for i := 0; i < n; i++ {
		p := filepath.Join(dir, fmt.Sprintf("f%d.php", i))
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		ps = append(ps, p)
	}
	return ps
}

// stubScanner models scanner_stub.py: intake queue of qsize drained at rate/s; a line arriving
// with a full queue is answered busy; every line gets one ack; verdicts are interleaved.
type stubScanner struct {
	sock  string
	ln    net.Listener
	rate  atomic.Int64
	qsize int
	mu    sync.Mutex
	q     float64
	last  time.Time
	acc   map[string]int
	bad   map[string]bool
	busy  atomic.Int64
	dials atomic.Int64
	conns []net.Conn
}

func newStub(t *testing.T, rate, qsize int) *stubScanner {
	dir, _ := os.MkdirTemp("", "ss")
	s := &stubScanner{sock: filepath.Join(dir, "s.sock"), qsize: qsize, acc: map[string]int{}, bad: map[string]bool{}}
	s.rate.Store(int64(rate))
	t.Cleanup(func() { s.stop(); os.RemoveAll(dir) })
	s.start(t)
	return s
}

func (s *stubScanner) start(t *testing.T) {
	ln, err := net.Listen("unix", s.sock)
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.ln, s.last = ln, time.Now()
	s.mu.Unlock()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.dials.Add(1)
			s.mu.Lock()
			s.conns = append(s.conns, c)
			s.mu.Unlock()
			go s.serve(c)
		}
	}()
}

// stop closes the listener and every connection (outage); the socket file is removed.
func (s *stubScanner) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln != nil {
		s.ln.Close()
		s.ln = nil
	}
	for _, c := range s.conns {
		c.Close()
	}
	s.conns = nil
	os.Remove(s.sock)
}

func (s *stubScanner) admit() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.q -= now.Sub(s.last).Seconds() * float64(s.rate.Load())
	if s.q < 0 {
		s.q = 0
	}
	s.last = now
	if s.q+1 > float64(s.qsize) {
		return false
	}
	s.q++
	return true
}

func (s *stubScanner) serve(c net.Conn) {
	defer c.Close()
	sc := bufio.NewScanner(c)
	n := 0
	for sc.Scan() {
		var j model.Job
		if json.Unmarshal(sc.Bytes(), &j) != nil {
			c.Write([]byte(`{"path":null,"accepted":false,"reason":"bad_request"}` + "\n"))
			continue
		}
		s.mu.Lock()
		bad := s.bad[j.Path]
		s.mu.Unlock()
		if bad {
			c.Write([]byte(fmt.Sprintf(`{"path":%q,"accepted":false,"reason":"bad_request"}`+"\n", j.Path)))
			continue
		}
		if !s.admit() {
			s.busy.Add(1)
			c.Write([]byte(fmt.Sprintf(`{"path":%q,"accepted":false,"reason":"busy"}`+"\n", j.Path)))
			continue
		}
		s.mu.Lock()
		s.acc[j.Path]++
		s.mu.Unlock()
		out := fmt.Sprintf(`{"path":%q,"accepted":true}`+"\n", j.Path)
		if n++; n%3 == 0 {
			out += fmt.Sprintf(`{"path":%q,"verdict":"clean"}`+"\n", j.Path)
		}
		c.Write([]byte(out))
	}
}

func (s *stubScanner) accepted() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.acc)
}

func srcClient(sock string) *Client {
	return &Client{Socket: sock, AckTimeout: 2 * time.Second, BusyBase: 100 * time.Millisecond, BusyMax: time.Second,
		ReconnBase: 100 * time.Millisecond, ReconnMax: 5 * time.Second, Logf: func(string, ...any) {}}
}

func startSrc(t *testing.T, c *Client, src Source, p *pacer.Pacer) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.RunSource(ctx, src, p); close(done) }()
	var once sync.Once
	stop := func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return stop
}

func waitUntil(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func checkNoLoss(t *testing.T, src *memSource, st *stubScanner, n int) {
	t.Helper()
	if src.dupLease != 0 {
		t.Errorf("store protocol violations: %d", src.dupLease)
	}
	if got := src.count("acked"); got != n {
		t.Errorf("acked=%d want %d (pending=%d inflight=%d dropped=%d)", got, n, src.count("pending"), src.count("inflight"), src.count("dropped"))
	}
	if got := st.accepted(); got != n {
		t.Errorf("scanner received %d distinct paths, want %d", got, n)
	}
}

func TestSourceStableCapacity(t *testing.T) {
	if testing.Short() {
		t.Skip("long")
	}
	const n, R = 5000, 100
	st := newStub(t, R, 1000)
	src := newMemSource(mkFiles(t, n))
	p := pacer.New(pacer.Config{Initial: 20, Max: 400})
	startSrc(t, srcClient(st.sock), src, p)
	start := time.Now()
	waitUntil(t, 120*time.Second, "delivery", func() bool { return src.count("acked") == n })
	t.Logf("R=%d n=%d took %v busy=%d pacer=%+v", R, n, time.Since(start).Round(time.Second), st.busy.Load(), p.Stats())
	checkNoLoss(t, src, st, n)
	if b := st.busy.Load(); b > 100 {
		t.Errorf("busy=%d, want a small bound", b)
	}
}

func TestSourceSlowMode(t *testing.T) {
	const n = 300
	st := newStub(t, 20, 1000)
	src := newMemSource(mkFiles(t, n))
	p := pacer.New(pacer.Config{Initial: 20, Max: 20}) // slow mode pinned
	startSrc(t, srcClient(st.sock), src, p)
	waitUntil(t, 60*time.Second, "delivery", func() bool { return src.count("acked") == n })
	t.Logf("slow mode busy=%d", st.busy.Load())
	checkNoLoss(t, src, st, n)
	if st.busy.Load() != 0 {
		t.Errorf("busy=%d at pinned slow-mode rate", st.busy.Load())
	}
}

func TestSourceCapacityDrop(t *testing.T) {
	const n = 1000
	st := newStub(t, 200, 150) // small intake queue so the drop shows quickly
	src := newMemSource(mkFiles(t, n))
	p := pacer.New(pacer.Config{Initial: 150, Max: 300})
	cc := srcClient(st.sock)
	cc.Logf = t.Logf
	startSrc(t, cc, src, p)
	waitUntil(t, 20*time.Second, "warmup", func() bool { return src.count("acked") >= 300 })
	busyBefore := st.busy.Load()
	st.rate.Store(20)
	waitUntil(t, 30*time.Second, "busy after drop", func() bool { return st.busy.Load() > busyBefore })
	waitUntil(t, 30*time.Second, "rate decrease", func() bool { return p.Rate() < 100 })
	ps := p.Stats()
	t.Logf("after drop: busy=%d pacer=%+v", st.busy.Load(), ps)
	if ps.Episodes == 0 || ps.Episodes > 40 {
		t.Errorf("episodes=%d", ps.Episodes)
	}
	waitUntil(t, 120*time.Second, "delivery", func() bool { return src.count("acked") == n })
	t.Logf("final busy=%d pacer=%+v", st.busy.Load(), p.Stats())
	checkNoLoss(t, src, st, n)
	if src.maxReleases() == 0 {
		t.Error("expected some busy releases")
	}
}

func TestSourceOutageNoLossNoStorm(t *testing.T) {
	const n = 200
	st := newStub(t, 1000, 1000)
	src := newMemSource(mkFiles(t, n))
	p := pacer.New(pacer.Config{Initial: 20, Max: 40})
	c := srcClient(st.sock)
	var logs atomic.Int64
	c.Logf = func(string, ...any) { logs.Add(1) }
	startSrc(t, c, src, p)
	waitUntil(t, 10*time.Second, "some delivery", func() bool { return src.count("acked") >= 20 })
	st.stop()
	time.Sleep(200 * time.Millisecond)
	mid := src.count("acked")
	l0, c0 := logs.Load(), c.Stats().Connects
	time.Sleep(5 * time.Second) // outage
	if got := src.count("acked"); got > mid+1 {
		t.Errorf("acked grew during outage: %d -> %d", mid, got)
	}
	if src.count("inflight") != 0 {
		t.Errorf("inflight items stuck during outage: %d", src.count("inflight"))
	}
	t.Logf("outage 5s: log lines=%d connects during outage=%d", logs.Load()-l0, c.Stats().Connects-c0)
	if d := logs.Load() - l0; d > 12 {
		t.Errorf("log lines during outage = %d", d)
	}
	st.start(t)
	waitUntil(t, 40*time.Second, "resume", func() bool { return src.count("acked") == n })
	checkNoLoss(t, src, st, n)
}

func TestSourceDialAttemptsBounded(t *testing.T) {
	src := newMemSource(mkFiles(t, 5))
	dir := t.TempDir()
	c := srcClient(filepath.Join(dir, "none.sock"))
	var dials atomic.Int64
	c.Logf = func(f string, a ...any) { dials.Add(1) }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c.RunSource(ctx, src, pacer.New(pacer.Config{}))
	t.Logf("log lines in 5s outage: %d", dials.Load())
	if dials.Load() > 3 { // 10 s log limiter => first failure only
		t.Errorf("log lines=%d", dials.Load())
	}
	if src.count("pending") != 5 {
		t.Error("items must stay pending")
	}
}

func TestSourceBadRequestDroppedOnce(t *testing.T) {
	st := newStub(t, 1000, 1000)
	ps := mkFiles(t, 10)
	st.bad[ps[3]] = true
	src := newMemSource(ps)
	var rej atomic.Int64
	c := srcClient(st.sock)
	c.OnResult = func(j model.Job, o string) {
		if o == "rejected" {
			rej.Add(1)
		}
	}
	startSrc(t, c, src, pacer.New(pacer.Config{Initial: 100}))
	waitUntil(t, 10*time.Second, "done", func() bool { return src.count("acked") == 9 && src.count("dropped") == 1 })
	time.Sleep(1500 * time.Millisecond)
	if rej.Load() != 1 || src.count("pending") != 0 {
		t.Errorf("rejected=%d pending=%d", rej.Load(), src.count("pending"))
	}
}

func TestSourceBusyNeverDrops(t *testing.T) {
	const n = 400
	st := newStub(t, 10, 5) // tiny intake: guaranteed busy
	src := newMemSource(mkFiles(t, n/4))
	p := pacer.New(pacer.Config{Initial: 200, Max: 200})
	startSrc(t, srcClient(st.sock), src, p)
	waitUntil(t, 60*time.Second, "delivery", func() bool { return src.count("acked") == n/4 })
	if st.busy.Load() == 0 {
		t.Fatal("expected busy")
	}
	t.Logf("busy=%d pacer=%+v", st.busy.Load(), p.Stats())
	checkNoLoss(t, src, st, n/4)
	if src.count("dropped") != 0 {
		t.Error("busy dropped an item")
	}
}

func TestSourceGoneDropped(t *testing.T) {
	st := newStub(t, 1000, 1000)
	ps := mkFiles(t, 4)
	os.Remove(ps[1])
	src := newMemSource(ps)
	startSrc(t, srcClient(st.sock), src, pacer.New(pacer.Config{Initial: 100}))
	waitUntil(t, 10*time.Second, "done", func() bool { return src.count("acked") == 3 && src.count("dropped") == 1 })
}

func TestSourceRateMaxEqualsCapacityZeroBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("long")
	}
	const n, R = 15000, 100
	st := newStub(t, R, 1000)
	src := newMemSource(mkFiles(t, n))
	p := pacer.New(pacer.Config{Initial: 20, Max: R}) // DETECTOR_RATE_MAX = scanner rate
	startSrc(t, srcClient(st.sock), src, p)
	waitUntil(t, 300*time.Second, "delivery", func() bool { return src.count("acked") == n })
	t.Logf("RATE_MAX=R=100 n=%d: busy=%d pacer=%+v", n, st.busy.Load(), p.Stats())
	checkNoLoss(t, src, st, n)
	if st.busy.Load() != 0 {
		t.Fatalf("GUARANTEE violated: busy=%d with RATE_MAX == scanner rate", st.busy.Load())
	}
}

func TestSourceTransientErrorReleasedNotDropped(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores permissions")
	}
	st := newStub(t, 1000, 1000)
	dir := t.TempDir()
	sub := filepath.Join(dir, "d")
	os.Mkdir(sub, 0o755)
	f := filepath.Join(sub, "x.php")
	os.WriteFile(f, []byte("x"), 0o644)
	os.Chmod(sub, 0) // lstat => EACCES
	defer os.Chmod(sub, 0o755)
	src := newMemSource([]string{f})
	startSrc(t, srcClient(st.sock), src, pacer.New(pacer.Config{Initial: 100}))
	waitUntil(t, 5*time.Second, "release", func() bool { src.mu.Lock(); defer src.mu.Unlock(); return src.items[0].releases > 0 })
	if src.count("dropped") != 0 {
		t.Fatal("transient error dropped the item")
	}
	os.Chmod(sub, 0o755)
	waitUntil(t, 15*time.Second, "delivery after recovery", func() bool { return src.count("acked") == 1 })
}

func TestSourceSymlinkWireMetadataAndSentVer(t *testing.T) {
	st := newStub(t, 1000, 1000)
	ps := mkFiles(t, 1)
	src := newMemSource(ps)
	src.items[0].it.Ver = model.Version{Ino: 42, Size: 7} // lease identity differs from disk
	startSrc(t, srcClient(st.sock), src, pacer.New(pacer.Config{Initial: 100}))
	waitUntil(t, 5*time.Second, "ack", func() bool { return src.count("acked") == 1 })
	src.mu.Lock()
	defer src.mu.Unlock()
	if src.items[0].it.Ver != (model.Version{Ino: 42, Size: 7}) || src.dupLease != 0 {
		t.Fatalf("lease Ver was modified (dup=%d)", src.dupLease)
	}
	if src.items[0].sent.Size != 1 || src.items[0].sent.Ino == 0 {
		t.Fatalf("SentVer not from disk: %+v", src.items[0].sent)
	}
}

func TestSourceCancelReleasesInflightNoLeak(t *testing.T) {
	dir, _ := os.MkdirTemp("", "mute")
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var got atomic.Int64
	go func() { // reads, never acks
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				sc := bufio.NewScanner(c)
				for sc.Scan() {
					got.Add(1)
				}
			}()
		}
	}()
	before := runtime.NumGoroutine()
	src := newMemSource(mkFiles(t, 20))
	c := srcClient(sock)
	c.AckTimeout = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		c.RunSource(ctx, src, pacer.New(pacer.Config{Initial: 100, Max: 100, MaxInflight: 8}))
		close(done)
	}()
	waitUntil(t, 5*time.Second, "inflight", func() bool { return src.count("inflight") >= 5 })
	cancel()
	<-done
	if n := src.count("inflight"); n != 0 {
		t.Fatalf("%d items left leased after cancel", n)
	}
	if src.count("pending") != 20 || src.dupLease != 0 {
		t.Fatalf("pending=%d dup=%d", src.count("pending"), src.dupLease)
	}
	var after int
	for i := 0; i < 50; i++ { // goroutines wind down
		if after = runtime.NumGoroutine(); after <= before+2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Logf("goroutines before=%d after=%d", before, after)
	if after > before+2 {
		t.Fatalf("goroutine leak: %d -> %d", before, after)
	}
}
