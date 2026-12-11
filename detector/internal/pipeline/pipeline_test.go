package pipeline

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"cldetector/internal/model"
	"cldetector/internal/state"
)

func setup(t *testing.T) (string, *Pipeline, *fakeStore) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "u1", "public_html", "wp-content", "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	q := newFake()
	return root, New(root, q, t.Logf), q
}

func write(t *testing.T, p string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(p, []byte("x"), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, mode); err != nil {
		t.Fatal(err)
	}
}

func drain(q *fakeStore) []state.Change { return q.take() }

func TestExecGainOverridesExclusionsAndUtimeIgnored(t *testing.T) {
	root, p, q := setup(t)
	log := filepath.Join(root, "u1", "public_html", "wp-content", "cache", "x.log")
	write(t, log, 0o644)
	p.handle(model.Event{Kind: model.KindAttrib, Path: log}) // utime-like ATTRIB, not executable
	if n := len(drain(q)); n != 0 {
		t.Fatalf("non-exec ATTRIB submitted %d jobs", n)
	}
	_ = os.Chmod(log, 0o755)
	p.handle(model.Event{Kind: model.KindAttrib, Path: log, At: 1})
	if js := drain(q); len(js) != 1 || js[0].Reason != model.ReasonModified {
		t.Fatalf("exec gain on excluded .log in cache/: %+v", js)
	}
	p.handle(model.Event{Kind: model.KindAttrib, Path: log}) // utime on already-exec file
	if n := len(drain(q)); n != 0 {
		t.Fatalf("utime on known-exec file submitted %d jobs", n)
	}
}

func TestSeededExecStateSuppressesUtimeButNotNewGain(t *testing.T) {
	root, p, q := setup(t)
	f := filepath.Join(root, "u1", "public_html", "run.php")
	write(t, f, 0o755)
	p.BeginSeeding()
	p.SeedExec(f)
	p.EndSeeding()
	p.handle(model.Event{Kind: model.KindAttrib, Path: f})
	if n := len(drain(q)); n != 0 {
		t.Fatalf("pre-existing +x file re-submitted on ATTRIB: %d", n)
	}
	if len(drain(q)) != 0 {
		t.Fatal("startup seeding must never submit")
	}
}

func TestCreateThenCloseWriteIsOneCreatedJob(t *testing.T) {
	root, p, q := setup(t)
	f := filepath.Join(root, "u1", "public_html", "new.PHP")
	write(t, f, 0o644)
	p.handle(model.Event{Kind: model.KindCreate, Path: f, At: 5})
	if len(q.take()) != 0 {
		t.Fatal("create must wait for close-write")
	}
	p.handle(model.Event{Kind: model.KindCloseWrite, Path: f, At: 6})
	js := drain(q)
	if len(js) != 1 || js[0].Reason != model.ReasonCreated || js[0].ObservedAt != 5 {
		t.Fatalf("got %+v", js)
	}
}

func TestCreateWithoutCloseFlushesAfterSettle(t *testing.T) {
	root, p, q := setup(t)
	f := filepath.Join(root, "u1", "public_html", "link.php")
	write(t, f, 0o644)
	p.handle(model.Event{Kind: model.KindCreate, Path: f})
	p.flushDue()
	if len(q.take()) != 0 {
		t.Fatal("flushed before settle")
	}
	p.mu.Lock()
	pe := p.pending[f]
	pe.deadline = time.Now().Add(-time.Second)
	p.pending[f] = pe
	p.mu.Unlock()
	p.flushDue()
	if js := drain(q); len(js) != 1 || js[0].Reason != model.ReasonCreated {
		t.Fatalf("got %+v", js)
	}
}

func TestIrrelevantVanishedDirAndOverflow(t *testing.T) {
	root, p, q := setup(t)
	pub := filepath.Join(root, "u1", "public_html")
	img := filepath.Join(pub, "a.jpg")
	write(t, img, 0o644)
	p.handle(model.Event{Kind: model.KindCloseWrite, Path: img})
	p.handle(model.Event{Kind: model.KindCloseWrite, Path: filepath.Join(pub, "gone.php")}) // vanished
	p.handle(model.Event{Kind: model.KindCreate | model.KindDir, Path: filepath.Join(pub, "sub")})
	if n := len(drain(q)); n != 0 {
		t.Fatalf("expected no jobs, got %d", n)
	}
	p.handle(model.Event{Kind: model.KindOverflow})
	if p.Overflows.Load() != 1 || len(q.take()) != 0 {
		t.Fatal("overflow must be counted and never observed")
	}
	if len(q.DeletedP) != 1 || filepath.Base(q.DeletedP[0]) != "gone.php" {
		t.Fatalf("vanished file must be Deleted: %v", q.DeletedP)
	}
	tr := &fakeTrig{}
	p.Reconcile = tr
	p.handle(model.Event{Kind: model.KindOverflow})
	if tr.n != 1 {
		t.Fatalf("overflow must trigger reconcile, got %d", tr.n)
	}
}

func TestMovedToIsReplaced(t *testing.T) {
	root, p, q := setup(t)
	f := filepath.Join(root, "u1", "public_html", "m.js")
	write(t, f, 0o644)
	p.handle(model.Event{Kind: model.KindMovedTo, Path: f})
	if js := drain(q); len(js) != 1 || js[0].Reason != model.ReasonReplaced || js[0].Ver.Size != 1 {
		t.Fatalf("got %+v", js)
	}
}

func TestExecGainDuringSeedingNotSuppressedByInventory(t *testing.T) {
	// Race: the startup walk stats the file AFTER chmod +x and records it before the ATTRIB event is
	// processed. While seeding, that ATTRIB must still submit (duplicate is safe, a miss is not).
	root, p, q := setup(t)
	f := filepath.Join(root, "u1", "public_html", "gain.php")
	write(t, f, 0o755)
	p.BeginSeeding()
	p.mu.Lock()
	p.exec[f] = struct{}{} // inventory got there first
	p.mu.Unlock()
	p.handle(model.Event{Kind: model.KindAttrib, Path: f})
	if js := drain(q); len(js) != 1 {
		t.Fatalf("exec gain during seeding suppressed: %+v", js)
	}
	p.EndSeeding()
	p.handle(model.Event{Kind: model.KindAttrib, Path: f})
	if n := len(drain(q)); n != 0 {
		t.Fatalf("after seeding a known-exec file must not resubmit, got %d", n)
	}
}

type fakeTrig struct{ n int }

func (f *fakeTrig) Trigger(string) { f.n++ }

func TestSubmitStampsStatAtAndVersion(t *testing.T) {
	root, p, q := setup(t)
	f := filepath.Join(root, "u1", "public_html", "v.php")
	write(t, f, 0o644)
	before := time.Now().UnixNano()
	p.handle(model.Event{Kind: model.KindCloseWrite, Path: f, At: 7})
	cs := drain(q)
	if len(cs) != 1 || cs[0].StatAt < before || cs[0].Ver.Size != 1 || cs[0].ObservedAt != 7 {
		t.Fatalf("got %+v", cs)
	}
}

func TestSeedExecSkipsPathsTouchedByLiveEventsWhileSeeding(t *testing.T) {
	root, p, q := setup(t)
	f := filepath.Join(root, "u1", "public_html", "run.php")
	write(t, f, 0o755)
	p.BeginSeeding()
	_ = os.Chmod(f, 0o644)
	p.handle(model.Event{Kind: model.KindAttrib, Path: f}) // live chmod -x
	p.SeedExec(f)                                          // walk's stale lstat said +x
	p.EndSeeding()
	drain(q)
	_ = os.Chmod(f, 0o755)
	p.handle(model.Event{Kind: model.KindAttrib, Path: f})
	if len(drain(q)) != 1 {
		t.Fatal("stale seed re-marked file exec, so later +x gain was missed")
	}
}

func TestSubmitSymlinkReplacementDeletes(t *testing.T) {
	root, p, q := setup(t)
	f := filepath.Join(root, "u1", "public_html", "s.php")
	write(t, f, 0o644)
	p.handle(model.Event{Kind: model.KindCloseWrite, Path: f})
	drain(q)
	os.Remove(f)
	os.Symlink("/etc/hostname", f)
	p.submit(f, model.ReasonModified, 1)
	if len(q.DeletedP) == 0 {
		t.Fatal("symlink replacement must Delete")
	}
}
