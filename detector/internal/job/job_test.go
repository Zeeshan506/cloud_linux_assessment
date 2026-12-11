package job

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cldetector/internal/model"
)

func tree(t *testing.T) (root, doc string) {
	t.Helper()
	root = t.TempDir()
	doc = filepath.Join(root, "u1", "domains", "a.com", "public_html")
	if err := os.MkdirAll(doc, 0o755); err != nil {
		t.Fatal(err)
	}
	return
}

func write(t *testing.T, p, s string) {
	t.Helper()
	if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestBuild(t *testing.T) {
	_, doc := tree(t)
	p := filepath.Join(doc, "a.php")
	write(t, p, "12345")
	mt := time.Unix(1700000000, 250_000_000)
	os.Chtimes(p, mt, mt)
	j, err := Build(p, model.ReasonCreated, 42.5)
	if err != nil {
		t.Fatal(err)
	}
	if j.Size != 5 || math.Abs(j.MTime-1700000000.25) > 1e-3 || j.ObservedAt != 42.5 || j.Path != p || j.Reason != "created" {
		t.Fatalf("%+v", j)
	}
	if _, err := Build(p, "bogus", 1); !errors.Is(err, ErrReason) {
		t.Fatal(err)
	}
	if _, err := Build(doc, "created", 1); !errors.Is(err, ErrNotRegular) {
		t.Fatalf("dir: %v", err)
	}
	if _, err := Build(filepath.Join(doc, "nope.php"), "created", 1); !errors.Is(err, ErrGone) {
		t.Fatalf("missing: %v", err)
	}
}

func TestSymlinkContainment(t *testing.T) {
	root, doc := tree(t)
	outside := filepath.Join(root, "secret.php")
	write(t, outside, "x")
	inside := filepath.Join(doc, "real.php")
	write(t, inside, "yy")
	// file symlink escaping the docroot
	esc := filepath.Join(doc, "esc.php")
	os.Symlink(outside, esc)
	if _, err := Build(esc, "created", 1); !errors.Is(err, ErrOutside) {
		t.Fatalf("external symlink must be rejected: %v", err)
	}
	// symlink to a file inside the same docroot is fine (and reports the target's size)
	ok := filepath.Join(doc, "ok.php")
	os.Symlink(inside, ok)
	j, err := Build(ok, "created", 1)
	if err != nil || j.Size != 2 {
		t.Fatalf("internal symlink: %+v %v", j, err)
	}
	// directory symlink escaping: path looks contained but a component escapes
	os.Symlink(root, filepath.Join(doc, "up"))
	if _, err := Build(filepath.Join(doc, "up", "secret.php"), "created", 1); !errors.Is(err, ErrOutside) {
		t.Fatalf("dir symlink escape: %v", err)
	}
	// ../ style target leaving the docroot
	os.Symlink("../../../../secret.php", filepath.Join(doc, "rel.php"))
	if _, err := Build(filepath.Join(doc, "rel.php"), "created", 1); !errors.Is(err, ErrOutside) {
		t.Fatalf("relative escape: %v", err)
	}
	// symlink pointing into a sibling docroot is also outside "its" docroot
	other := filepath.Join(root, "u2", "public_html")
	os.MkdirAll(other, 0o755)
	write(t, filepath.Join(other, "o.php"), "o")
	os.Symlink(filepath.Join(other, "o.php"), filepath.Join(doc, "sib.php"))
	if _, err := Build(filepath.Join(doc, "sib.php"), "created", 1); !errors.Is(err, ErrOutside) {
		t.Fatalf("sibling docroot: %v", err)
	}
	// dangling symlink
	os.Symlink(filepath.Join(doc, "missing"), filepath.Join(doc, "dang.php"))
	if _, err := Build(filepath.Join(doc, "dang.php"), "created", 1); err == nil {
		t.Fatal("dangling symlink accepted")
	}
}

func TestRevalidate(t *testing.T) {
	_, doc := tree(t)
	p := filepath.Join(doc, "a.php")
	write(t, p, "abc")
	j, _ := Build(p, "created", 1)
	if _, o := Revalidate(j); o != Unchanged {
		t.Fatalf("got %v", o)
	}
	// replaced/size-changed while queued
	write(t, p, "abcdef")
	nj, o := Revalidate(j)
	if o != Updated || nj.Size != 6 {
		t.Fatalf("got %v %+v", o, nj)
	}
	// atomic replace with same size, new mtime
	tmp := p + ".tmp1"
	write(t, tmp, "abcdef")
	later := time.Now().Add(time.Hour)
	os.Chtimes(tmp, later, later)
	os.Rename(tmp, p)
	nj2, o := Revalidate(nj)
	if o != Updated || nj2.MTime == nj.MTime {
		t.Fatalf("got %v", o)
	}
	// deleted
	os.Remove(p)
	if _, o := Revalidate(j); o != Gone {
		t.Fatalf("got %v", o)
	}
	// replaced by a directory
	os.Mkdir(p, 0o755)
	if _, o := Revalidate(j); o != Invalid {
		t.Fatalf("got %v", o)
	}
	// replaced by an escaping symlink
	os.Remove(p)
	os.Symlink("/etc/passwd", p)
	if _, o := Revalidate(j); o != Invalid {
		t.Fatalf("got %v", o)
	}
	if _, keep := Prepare(j); keep {
		t.Fatal("Prepare must drop invalid")
	}
}
