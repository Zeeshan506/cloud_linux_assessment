package scanner

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"cldetector/internal/pacer"
)

// TestRealStubRunSource drives RunSource against the supplied scanner stub (rate 100, queue 1000)
// with 3000 jobs and reports busy and delivered counts.
func TestRealStubRunSource(t *testing.T) {
	if testing.Short() {
		t.Skip("long")
	}
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 missing")
	}
	if _, err := os.Stat(challenge); err != nil {
		t.Skip("challenge runner missing")
	}
	dir, _ := os.MkdirTemp("", "stub")
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "s.sock")
	cmd := exec.Command(py, "-I", challenge, "scanner", "--socket", sock, "--rate", "100", "--queue-size", "1000")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { cmd.Process.Kill(); cmd.Wait() }()
	waitFor(t, "stub socket", func() bool { _, err := os.Stat(sock); return err == nil })

	const n = 3000
	src := newMemSource(mkFiles(t, n))
	p := pacer.New(pacer.Config{Initial: 20, Max: 400})
	c := srcClient(sock)
	startSrc(t, c, src, p)
	waitUntil(t, 150*time.Second, "delivery", func() bool { return src.count("acked") == n })
	s := c.Stats()
	t.Logf("REAL STUB rate=100 n=%d: delivered=%d busy=%d pacer=%+v", n, src.count("acked"), s.Busy, p.Stats())
	if src.count("dropped") != 0 || src.dupLease != 0 {
		t.Fatal("loss or protocol violation")
	}
}
