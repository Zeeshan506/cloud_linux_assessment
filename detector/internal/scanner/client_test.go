package scanner

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cldetector/internal/job"
	"cldetector/internal/model"
	"cldetector/internal/queue"
)

// fake is an in-process scanner on a temp unix socket. handle is called for every received
// line (conn index starting at 0, line index per conn, global receive count) and returns the
// raw lines to write back; closeNow closes the connection after writing them.
type fake struct {
	t      *testing.T
	sock   string
	ln     net.Listener
	mu     sync.Mutex
	recv   []model.Job
	nconns int
	handle func(conn, idx, global int, j model.Job) (out []string, closeNow bool)
}

func newFake(t *testing.T, h func(conn, idx, global int, j model.Job) ([]string, bool)) *fake {
	dir, err := os.MkdirTemp("", "fs")
	if err != nil {
		t.Fatal(err)
	}
	f := &fake{t: t, sock: filepath.Join(dir, "s.sock"), handle: h}
	f.ln, err = net.Listen("unix", f.sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.ln.Close(); os.RemoveAll(dir) })
	go func() {
		for {
			c, err := f.ln.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			ci := f.nconns
			f.nconns++
			f.mu.Unlock()
			go f.serve(c, ci)
		}
	}()
	return f
}

func ackOK(p string) string { return fmt.Sprintf(`{"path":%q,"accepted":true}`, p) }
func ackBusy(p string) string {
	return fmt.Sprintf(`{"path":%q,"accepted":false,"reason":"busy"}`, p)
}
func verdict(p string) string { return fmt.Sprintf(`{"path":%q,"verdict":"clean"}`, p) }

func (f *fake) serve(c net.Conn, ci int) {
	defer c.Close()
	sc := bufio.NewScanner(c)
	idx := 0
	for sc.Scan() {
		var j model.Job
		if err := json.Unmarshal(sc.Bytes(), &j); err != nil {
			f.t.Errorf("bad json from client: %q", sc.Text())
			return
		}
		f.mu.Lock()
		f.recv = append(f.recv, j)
		g := len(f.recv) - 1
		f.mu.Unlock()
		out, closeNow := f.handle(ci, idx, g, j)
		idx++
		for _, l := range out {
			c.Write([]byte(l + "\n"))
		}
		if closeNow {
			return
		}
	}
}

func (f *fake) received() []model.Job {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]model.Job(nil), f.recv...)
}

func fastClient(sock string) *Client {
	return &Client{Socket: sock, Window: 8, AckTimeout: 300 * time.Millisecond,
		BusyBase: 20 * time.Millisecond, BusyMax: 100 * time.Millisecond,
		ReconnBase: 10 * time.Millisecond, ReconnMax: 50 * time.Millisecond,
		Logf: func(string, ...any) {}}
}

func run(t *testing.T, c *Client, q queue.Queue) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx, q); close(done) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func jobN(i int) model.Job {
	return model.Job{Path: fmt.Sprintf("/s/public_html/f%d.php", i), Reason: "created", Size: int64(i), MTime: 1, ObservedAt: 2}
}

func TestAcceptedWithInterleavedVerdicts(t *testing.T) {
	// Verdict lines (for earlier jobs) are interleaved before and after acks. Job 3 is busy:
	// if a verdict were taken as an ack, the busy would be attributed to the wrong job.
	var busyDone sync.Once
	f := newFake(t, func(conn, idx, g int, j model.Job) ([]string, bool) {
		out := []string{verdict("/earlier")}
		if j.Size == 3 {
			first := false
			busyDone.Do(func() { first = true })
			if first {
				return append(out, ackBusy(j.Path), verdict("/x")), false
			}
		}
		return append(out, ackOK(j.Path), verdict(j.Path)), false
	})
	q := queue.New()
	c := fastClient(f.sock)
	run(t, c, q)
	for i := 1; i <= 6; i++ {
		q.Push(jobN(i))
	}
	waitFor(t, "6 accepted", func() bool { return c.Stats().Accepted == 6 })
	if s := c.Stats(); s.Busy != 1 {
		t.Fatalf("%+v", s)
	}
	n3 := 0
	for _, j := range f.received() {
		if j.Size == 3 {
			n3++
		}
	}
	if n3 != 2 {
		t.Fatalf("job 3 should have been sent exactly twice, got %d", n3)
	}
}

func TestBusyBackoffNoBusyLoop(t *testing.T) {
	f := newFake(t, func(conn, idx, g int, j model.Job) ([]string, bool) {
		if g < 4 {
			return []string{ackBusy(j.Path)}, false
		}
		return []string{ackOK(j.Path)}, false
	})
	q := queue.New()
	c := fastClient(f.sock)
	c.Window = 1
	c.BusyBase, c.BusyMax = 50*time.Millisecond, 200*time.Millisecond
	start := time.Now()
	run(t, c, q)
	q.Push(jobN(1))
	waitFor(t, "accepted", func() bool { return c.Stats().Accepted == 1 })
	el := time.Since(start)
	// 4 busies with jittered backoff 25..50, 50..100, 100..200, 100..200 (capped) ms >= ~150ms
	if el < 150*time.Millisecond {
		t.Fatalf("busy retries not backed off: %v", el)
	}
	if got := len(f.received()); got != 5 {
		t.Fatalf("expected 5 sends (4 busy + 1 ok), got %d", got)
	}
}

func TestBusyPausesPipeline(t *testing.T) {
	// Window 8, first ack busy: remaining already-sent jobs get their acks, but nothing new
	// is sent until the pause expires.
	f := newFake(t, func(conn, idx, g int, j model.Job) ([]string, bool) {
		if g == 0 {
			return []string{ackBusy(j.Path)}, false
		}
		return []string{ackOK(j.Path)}, false
	})
	q := queue.New()
	c := fastClient(f.sock)
	c.BusyBase, c.BusyMax = 300*time.Millisecond, 300*time.Millisecond
	run(t, c, q)
	q.Push(jobN(1))
	waitFor(t, "busy", func() bool { return c.Stats().Busy == 1 })
	before := len(f.received())
	q.Push(jobN(2))
	time.Sleep(100 * time.Millisecond) // pause is >= 150ms (jitter floor)
	if len(f.received()) != before {
		t.Fatal("sent while paused after busy")
	}
	waitFor(t, "all accepted", func() bool { return c.Stats().Accepted == 2 })
}

func TestConnectionLossBeforeAck(t *testing.T) {
	// Connection 0 reads 3 jobs and dies without acking any. Nothing may be lost.
	f := newFake(t, func(conn, idx, g int, j model.Job) ([]string, bool) {
		if conn == 0 {
			return nil, idx == 2
		}
		return []string{ackOK(j.Path)}, false
	})
	q := queue.New()
	c := fastClient(f.sock)
	for i := 1; i <= 5; i++ {
		q.Push(jobN(i))
	}
	run(t, c, q)
	waitFor(t, "5 accepted", func() bool { return c.Stats().Accepted == 5 })
	got := map[int64]bool{}
	for _, j := range f.received() {
		got[j.Size] = true
	}
	if len(got) != 5 || c.Stats().Connects < 2 || c.Stats().Uncertain < 3 {
		t.Fatalf("got=%v stats=%+v", got, c.Stats())
	}
	waitFor(t, "queue drained", func() bool { return q.Len() == 0 })
}

func TestAckTimeoutRequeuesAndReconnects(t *testing.T) {
	f := newFake(t, func(conn, idx, g int, j model.Job) ([]string, bool) {
		if conn == 0 {
			return nil, false // black hole: never acks
		}
		return []string{ackOK(j.Path)}, false
	})
	q := queue.New()
	c := fastClient(f.sock)
	c.AckTimeout = 100 * time.Millisecond
	q.Push(jobN(1))
	run(t, c, q)
	waitFor(t, "accepted after timeout", func() bool { return c.Stats().Accepted == 1 })
	if c.Stats().Connects < 2 {
		t.Fatalf("%+v", c.Stats())
	}
}

func TestReconnectWhenScannerStartsLate(t *testing.T) {
	dir, _ := os.MkdirTemp("", "fs")
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "s.sock")
	q := queue.New()
	c := fastClient(sock)
	q.Push(jobN(1))
	run(t, c, q)
	time.Sleep(80 * time.Millisecond)
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		cn, err := ln.Accept()
		if err != nil {
			return
		}
		sc := bufio.NewScanner(cn)
		for sc.Scan() {
			var j model.Job
			json.Unmarshal(sc.Bytes(), &j)
			cn.Write([]byte(ackOK(j.Path) + "\n"))
		}
	}()
	waitFor(t, "accepted", func() bool { return c.Stats().Accepted == 1 })
}

func TestDuplicatePathsInFlightMatchedFIFO(t *testing.T) {
	// Same path five times, distinguished by Size. The 2nd send is answered busy: the job
	// retried must be Size 2, which proves acks are matched by order, not by path.
	f := newFake(t, func(conn, idx, g int, j model.Job) ([]string, bool) {
		if g == 1 {
			return []string{ackBusy(j.Path)}, false
		}
		return []string{ackOK(j.Path)}, false
	})
	q := queue.New()
	q.NoCoalesce = true // same path must stay queued 5 times to test FIFO ack matching
	c := fastClient(f.sock)
	for i := 1; i <= 5; i++ {
		j := jobN(0)
		j.Size = int64(i)
		q.Push(j)
	}
	run(t, c, q)
	waitFor(t, "5 accepted", func() bool { return c.Stats().Accepted == 5 })
	rc := f.received()
	if len(rc) != 6 {
		t.Fatalf("sends=%d", len(rc))
	}
	if rc[5].Size != 2 {
		t.Fatalf("retried job should be size 2, got %d", rc[5].Size)
	}
}

func TestBadRequestNotRetriedAndNullPath(t *testing.T) {
	f := newFake(t, func(conn, idx, g int, j model.Job) ([]string, bool) {
		if j.Size == 2 {
			return []string{`{"path":null,"accepted":false,"reason":"bad_request"}`}, false
		}
		return []string{ackOK(j.Path)}, false
	})
	q := queue.New()
	c := fastClient(f.sock)
	for i := 1; i <= 3; i++ {
		q.Push(jobN(i))
	}
	run(t, c, q)
	waitFor(t, "settled", func() bool { s := c.Stats(); return s.Accepted == 2 && s.Rejected == 1 })
	time.Sleep(150 * time.Millisecond)
	if n := len(f.received()); n != 3 {
		t.Fatalf("bad_request job was retried: %d sends", n)
	}
	if q.Len() != 0 {
		t.Fatal("queue not empty")
	}
}

func TestPrepareDropsDeletedAndUpdatesReplaced(t *testing.T) {
	f := newFake(t, func(conn, idx, g int, j model.Job) ([]string, bool) {
		return []string{ackOK(j.Path)}, false
	})
	root := t.TempDir()
	doc := filepath.Join(root, "public_html")
	os.MkdirAll(doc, 0o755)
	keep, gone, repl := filepath.Join(doc, "keep.php"), filepath.Join(doc, "gone.php"), filepath.Join(doc, "repl.php")
	for _, p := range []string{keep, gone, repl} {
		os.WriteFile(p, []byte("abc"), 0o644)
	}
	q := queue.New()
	for _, p := range []string{keep, gone, repl} {
		j, err := job.Build(p, "created", 1)
		if err != nil {
			t.Fatal(err)
		}
		q.Push(j)
	}
	os.Remove(gone)
	os.WriteFile(repl, []byte("abcdefgh"), 0o644)
	c := fastClient(f.sock)
	c.Prepare = job.Prepare
	run(t, c, q)
	waitFor(t, "2 accepted", func() bool { return c.Stats().Accepted == 2 })
	if c.Stats().Dropped != 1 {
		t.Fatalf("%+v", c.Stats())
	}
	for _, j := range f.received() {
		if j.Path == gone {
			t.Fatal("deleted file was submitted")
		}
		if j.Path == repl && j.Size != 8 {
			t.Fatalf("stale size sent: %d", j.Size)
		}
	}
}

func TestPrepareDropsExternalSymlink(t *testing.T) {
	f := newFake(t, func(conn, idx, g int, j model.Job) ([]string, bool) {
		return []string{ackOK(j.Path)}, false
	})
	root := t.TempDir()
	doc := filepath.Join(root, "public_html")
	os.MkdirAll(doc, 0o755)
	p := filepath.Join(doc, "a.php")
	os.WriteFile(p, []byte("x"), 0o644)
	j, _ := job.Build(p, "created", 1)
	os.Remove(p)
	os.Symlink("/etc/hostname", p) // swapped for an escaping link while queued
	q := queue.New()
	q.Push(j)
	c := fastClient(f.sock)
	c.Prepare = job.Prepare
	run(t, c, q)
	waitFor(t, "dropped", func() bool { return c.Stats().Dropped == 1 })
	if len(f.received()) != 0 {
		t.Fatal("escaping symlink submitted")
	}
}
