package events

import (
	"fmt"
	"os"
	"testing"

	"cldetector/internal/model"
)

// Fanotify tests need CAP_SYS_ADMIN on the mount; run inside `unshare -Urm` on a private tmpfs
// (see specs/2026-12-12-f2-events/validation.md). They skip when the capability is missing.
func fanRoot(t *testing.T) (string, *Fanotify) {
	root := tmpRoot(t)
	if m := os.Getenv("F2_FAN_ROOT"); m != "" {
		root = m + "/" + fmt.Sprint(os.Getpid(), "-", t.Name())
		mkdirs(t, root)
	}
	f, err := NewFanotify(root)
	if err != nil {
		t.Skipf("fanotify unavailable: %v", err)
	}
	return root, f
}

func TestFanotifyBasic(t *testing.T) {
	root, f := fanRoot(t)
	mkdirs(t, root+"/d")
	c, _ := startBackend(t, f, root, nil)
	p := root + "/d/a.php"
	write(t, p, "1")
	waitFor(t, "create+closewrite", func() bool { return c.has(p, model.KindCreate) && c.has(p, model.KindCloseWrite) })
	os.Link(p, root+"/d/h.php")
	write(t, root+"/d/h.php", "2")
	waitFor(t, "hardlink closewrite", func() bool { return c.has(root+"/d/h.php", model.KindCloseWrite) })
	write(t, p+".tmp9", "3")
	os.Rename(p+".tmp9", p)
	waitFor(t, "atomic replace", func() bool { return c.has(p, model.KindMovedTo) })
	os.Chmod(p, 0o755)
	waitFor(t, "chmod attrib", func() bool { return c.has(p, model.KindAttrib) })
	for _, e := range c.snapshot() {
		if e.Kind.Has(model.KindAttrib) && e.Path == "" {
			t.Fatal("nameless attrib leaked")
		}
	}
}

func TestFanotifyMovedInDirAndNewDir(t *testing.T) {
	root, f := fanRoot(t)
	out := root + "/outside-src"
	mkdirs(t, out+"/m/e")
	write(t, out+"/m/e/n.php", "1")
	mkdirs(t, root+"/in")
	c, _ := startBackend(t, f, root+"/in", nil)
	if err := os.Rename(out+"/m", root+"/in/m"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "enumerate moved-in", func() bool { return c.has(root+"/in/m/e/n.php", model.KindMovedTo) })
	mkdirs(t, root+"/in/up/2025/06")
	write(t, root+"/in/up/2025/06/f.php", "x")
	waitFor(t, "new dir write", func() bool { return c.has(root+"/in/up/2025/06/f.php", model.KindCloseWrite) })
	// events outside root (the filesystem mark covers the whole mount) must be dropped
	write(t, out+"/o.php", "x")
	write(t, root+"/in/marker", "x")
	waitFor(t, "marker", func() bool { return c.has(root+"/in/marker", model.KindCloseWrite) })
	for _, e := range c.snapshot() {
		if len(e.Path) < len(root+"/in") || e.Path[:len(root+"/in")] != root+"/in" {
			t.Fatalf("event outside root: %v", e)
		}
	}
}

func TestFanotifyBurst(t *testing.T) {
	root, f := fanRoot(t)
	mkdirs(t, root+"/b")
	c, _ := startBackend(t, f, root, nil)
	const n = 20000
	for i := 0; i < n; i++ {
		write(t, fmt.Sprintf("%s/b/f%05d.php", root, i), "x")
	}
	waitFor(t, "burst", func() bool { return c.count(model.KindCloseWrite) >= n })
}

func TestSelectFallbackLogs(t *testing.T) {
	t.Setenv("DETECTOR_BACKEND", "auto")
	var msgs []string
	sroot := tmpRoot(t)
	if m := os.Getenv("F2_FAN_ROOT"); m != "" {
		sroot = m
	}
	b, err := Select(sroot, func(f string, a ...any) { msgs = append(msgs, fmt.Sprintf(f, a...)) })
	if err != nil || b == nil || len(msgs) == 0 {
		t.Fatalf("b=%v err=%v msgs=%v", b, err, msgs)
	}
	t.Logf("selected %s: %v", b.Name(), msgs)
	t.Setenv("DETECTOR_BACKEND", "inotify")
	if b, _ := Select(tmpRoot(t), nil); b.Name() != "inotify" {
		t.Fatal("forced inotify")
	}
	t.Setenv("DETECTOR_BACKEND", "bogus")
	if _, err := Select(tmpRoot(t), nil); err == nil {
		t.Fatal("expected error")
	}
}

// QA fix 1: merged masks (CLOSE_WRITE|ATTRIB|CREATE for one name) yield one event per bit.
func TestFanotifyMergedMaskKeepsAttrib(t *testing.T) {
	root, f := fanRoot(t)
	mkdirs(t, root+"/m")
	c, _ := startBackend(t, f, root, nil)
	const n = 300
	for i := 0; i < n; i++ {
		p := fmt.Sprintf("%s/m/f%d.php", root, i)
		write(t, p, "x")
		os.Chmod(p, 0o755)
	}
	waitFor(t, "attrib and closewrite for all", func() bool {
		a, w := map[string]bool{}, map[string]bool{}
		for _, e := range c.snapshot() {
			if e.Kind.Has(model.KindAttrib) {
				a[e.Path] = true
			}
			if e.Kind.Has(model.KindCloseWrite) {
				w[e.Path] = true
			}
		}
		return len(a) >= n && len(w) >= n
	})
}
