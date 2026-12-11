package events

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cldetector/internal/model"
)

func tmpRoot(t *testing.T) string {
	r, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestInotifyCreateCloseWrite(t *testing.T) {
	root := tmpRoot(t)
	mkdirs(t, root+"/pub")
	c, _ := startBackend(t, &Inotify{}, root, nil)
	f := root + "/pub/a.php"
	write(t, f, "1")
	waitFor(t, "create+closewrite", func() bool { return c.has(f, model.KindCreate) && c.has(f, model.KindCloseWrite) })
	// append -> CloseWrite again
	n := 0
	for _, e := range c.snapshot() {
		if e.Path == f && e.Kind.Has(model.KindCloseWrite) {
			n++
		}
	}
	fh, _ := os.OpenFile(f, os.O_APPEND|os.O_WRONLY, 0)
	fh.WriteString("2")
	fh.Close()
	waitFor(t, "second closewrite", func() bool {
		m := 0
		for _, e := range c.snapshot() {
			if e.Path == f && e.Kind.Has(model.KindCloseWrite) {
				m++
			}
		}
		return m > n
	})
}

func TestInotifyAtomicReplaceAndHardlink(t *testing.T) {
	root := tmpRoot(t)
	mkdirs(t, root+"/d")
	write(t, root+"/d/x.php", "1")
	c, _ := startBackend(t, &Inotify{}, root, nil)
	write(t, root+"/d/x.php.tmp1", "2")
	if err := os.Rename(root+"/d/x.php.tmp1", root+"/d/x.php"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "moved_to x.php", func() bool { return c.has(root+"/d/x.php", model.KindMovedTo) })
	if err := os.Link(root+"/d/x.php", root+"/d/h.php"); err != nil {
		t.Fatal(err)
	}
	write(t, root+"/d/h.php", "3")
	waitFor(t, "closewrite via hardlink name", func() bool { return c.has(root+"/d/h.php", model.KindCloseWrite) })
}

func TestInotifyMovedInDirNested(t *testing.T) {
	root := tmpRoot(t)
	out := tmpRoot(t)
	mkdirs(t, out+"/d/e/f")
	write(t, out+"/d/m.php", "1")
	write(t, out+"/d/e/f/n.php", "1")
	c, _ := startBackend(t, &Inotify{}, root, nil)
	if err := os.Rename(out+"/d", root+"/d"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "enumerated moved-in files", func() bool {
		return c.has(root+"/d/m.php", model.KindMovedTo) && c.has(root+"/d/e/f/n.php", model.KindMovedTo)
	})
	// nested dir is watched afterwards
	write(t, root+"/d/e/f/late.php", "x")
	waitFor(t, "write in moved-in nested dir", func() bool { return c.has(root+"/d/e/f/late.php", model.KindCloseWrite) })
}

func TestInotifyNewDirRace(t *testing.T) {
	root := tmpRoot(t)
	c, _ := startBackend(t, &Inotify{}, root, nil)
	for i := 0; i < 50; i++ { // makedirs then immediately write, repeatedly
		d := fmt.Sprintf("%s/uploads/%d/06", root, i)
		mkdirs(t, d)
		write(t, d+"/f.php", "x")
	}
	waitFor(t, "all 50 files seen", func() bool {
		for i := 0; i < 50; i++ {
			p := fmt.Sprintf("%s/uploads/%d/06/f.php", root, i)
			if !c.has(p, model.KindCloseWrite) && !c.has(p, model.KindMovedTo) {
				return false
			}
		}
		return true
	})
}

func TestInotifyDirRenameThenWrite(t *testing.T) {
	root := tmpRoot(t)
	mkdirs(t, root+"/a/sub")
	c, _ := startBackend(t, &Inotify{}, root, nil)
	if err := os.Rename(root+"/a", root+"/b"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	write(t, root+"/b/sub/w.php", "x")
	waitFor(t, "write under renamed dir has new path", func() bool { return c.has(root+"/b/sub/w.php", model.KindCloseWrite) })
	if c.has(root+"/a/sub/w.php", model.KindCloseWrite) {
		t.Fatal("stale path emitted")
	}
}

func TestInotifySymlinkNotFollowed(t *testing.T) {
	root := tmpRoot(t)
	outside := tmpRoot(t)
	mkdirs(t, outside+"/x")
	write(t, outside+"/x/o.php", "1")
	if err := os.Symlink(outside, root+"/link"); err != nil {
		t.Fatal(err)
	}
	c, _ := startBackend(t, &Inotify{}, root, nil)
	write(t, outside+"/x/o2.php", "2")
	// symlinked dir moved/created in later must not be walked either
	if err := os.Symlink(outside, root+"/link2"); err != nil {
		t.Fatal(err)
	}
	write(t, root+"/marker.php", "m")
	waitFor(t, "marker", func() bool { return c.has(root+"/marker.php", model.KindCloseWrite) })
	time.Sleep(200 * time.Millisecond)
	for _, e := range c.snapshot() {
		if len(e.Path) >= len(outside) && e.Path[:len(outside)] == outside {
			t.Fatalf("event outside root: %v", e)
		}
		if e.Kind.Has(model.KindMovedTo) && (e.Path == root+"/link/x/o.php" || e.Path == root+"/link2/x/o.php") {
			t.Fatalf("followed symlink: %v", e)
		}
	}
}

func TestInotifyChmodAttrib(t *testing.T) {
	root := tmpRoot(t)
	write(t, root+"/s.php", "1")
	c, _ := startBackend(t, &Inotify{}, root, nil)
	if err := os.Chmod(root+"/s.php", 0o755); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "attrib", func() bool { return c.has(root+"/s.php", model.KindAttrib) })
}

func TestInotifyBurstSlowConsumerNoLoss(t *testing.T) {
	root := tmpRoot(t)
	mkdirs(t, root+"/b")
	c, _ := startBackend(t, &Inotify{}, root, nil)
	const n = 20000
	for i := 0; i < n; i++ {
		write(t, fmt.Sprintf("%s/b/f%05d.php", root, i), "x")
	}
	waitFor(t, "all closewrites", func() bool { return c.count(model.KindCloseWrite) >= n })
	seen := map[string]bool{}
	for _, e := range c.snapshot() {
		if e.Kind.Has(model.KindCloseWrite) {
			seen[e.Path] = true
		}
	}
	if len(seen) < n {
		t.Fatalf("missed %d", n-len(seen))
	}
	if c.count(model.KindOverflow) != 0 {
		t.Fatal("unexpected overflow with draining reader")
	}
}

// Consumer fully stalled while 20000 files are written: reader must still drain the kernel.
func TestInotifyStalledConsumerNoLoss(t *testing.T) {
	root := tmpRoot(t)
	mkdirs(t, root+"/b")
	ctxOut := make(chan model.Event) // unbuffered, nobody reads until released
	ctx, cancel := ctxCancel()
	defer cancel()
	go (&Inotify{}).Run(ctx, root, ctxOut)
	time.Sleep(300 * time.Millisecond)
	const n = 20000
	for i := 0; i < n; i++ {
		write(t, fmt.Sprintf("%s/b/f%05d.php", root, i), "x")
	}
	seen := map[string]bool{}
	over := 0
	deadline := time.After(20 * time.Second)
	for len(seen) < n {
		select {
		case e := <-ctxOut:
			if e.Kind.Has(model.KindOverflow) {
				over++
			}
			if e.Kind.Has(model.KindCloseWrite) {
				seen[e.Path] = true
			}
		case <-deadline:
			t.Fatalf("missed %d (overflow events %d)", n-len(seen), over)
		}
	}
	if over != 0 {
		t.Fatalf("overflow reported %d times despite draining reader", over)
	}
}

func TestInotifyForcedOverflowReported(t *testing.T) {
	root := tmpRoot(t)
	mkdirs(t, root+"/b")
	gate := make(chan struct{})
	c, _ := startBackendNoHandshake(&Inotify{gate: gate}, root)
	time.Sleep(200 * time.Millisecond)
	for i := 0; i < 20000; i++ { // >16384 queued events while reader is gated
		write(t, fmt.Sprintf("%s/b/f%05d.php", root, i), "x")
	}
	close(gate)
	waitFor(t, "overflow event", func() bool { return c.count(model.KindOverflow) >= 1 })
}

// QA fix 2: a dir moved out and recreated at the same path inside the pending window keeps
// its fresh watches; the moved-out subtree stops emitting immediately.
func TestInotifyMoveOutThenRecreateSamePath(t *testing.T) {
	root := tmpRoot(t)
	out := tmpRoot(t)
	mkdirs(t, root+"/d/sub")
	c, _ := startBackend(t, &Inotify{}, root, nil)
	if err := os.Rename(root+"/d", out+"/d"); err != nil {
		t.Fatal(err)
	}
	mkdirs(t, root+"/d")
	time.Sleep(100 * time.Millisecond)
	write(t, root+"/d/f.php", "x")
	waitFor(t, "write in recreated dir", func() bool { return c.has(root+"/d/f.php", model.KindCloseWrite) })
	time.Sleep(700 * time.Millisecond) // old pending entry expires
	write(t, root+"/d/g.php", "x")
	waitFor(t, "write after pending expiry", func() bool { return c.has(root+"/d/g.php", model.KindCloseWrite) })
	write(t, out+"/d/sub/o.php", "x") // moved-out subtree: must not surface under root
	write(t, root+"/marker2", "x")
	waitFor(t, "marker2", func() bool { return c.has(root+"/marker2", model.KindCloseWrite) })
	for _, e := range c.snapshot() {
		if e.Path == root+"/d/sub/o.php" {
			t.Fatalf("event for moved-out subtree: %v", e)
		}
	}
}

// QA fix 4: root that is itself a symlink is watched via its target, reported under given root.
func TestInotifySymlinkRoot(t *testing.T) {
	real := tmpRoot(t)
	mkdirs(t, real+"/s")
	link := tmpRoot(t) + "/rootlink"
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	c, _ := startBackend(t, &Inotify{}, link, nil)
	write(t, link+"/s/a.php", "x")
	waitFor(t, "event under given root", func() bool { return c.has(link+"/s/a.php", model.KindCloseWrite) })
}

// QA fix 3: Run returns promptly after cancel even with walks in flight.
func TestInotifyCancelStopsWalkers(t *testing.T) {
	root := tmpRoot(t)
	src := tmpRoot(t)
	for i := 0; i < 200; i++ {
		mkdirs(t, fmt.Sprintf("%s/d/%d", src, i))
		write(t, fmt.Sprintf("%s/d/%d/f", src, i), "x")
	}
	ctx, cancel := ctxCancel()
	done := make(chan struct{})
	go func() { (&Inotify{}).Run(ctx, root, make(chan model.Event)); close(done) }()
	time.Sleep(200 * time.Millisecond)
	os.Rename(src+"/d", root+"/d")
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}
