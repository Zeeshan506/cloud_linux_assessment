package scanner

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"cldetector/internal/queue"
)

const challenge = "/home/zeshan6a/Projects/CloudLinux/pkg-extract/challenge-package/challenge"

// TestRealStubBusy runs the supplied scanner stub with rate 1 and intake size 1, logs the raw
// ack lines (including a real busy), then checks the client delivers every job.
func TestRealStubBusy(t *testing.T) {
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
	cmd := exec.Command(py, "-I", challenge, "scanner", "--socket", sock, "--rate", "1", "--queue-size", "1")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { cmd.Process.Kill(); cmd.Wait() }()
	waitFor(t, "stub socket", func() bool { _, err := os.Stat(sock); return err == nil })

	// Raw observation: fire 6 jobs back to back and log what comes back.
	conn, err := net.DialTimeout("unix", sock, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		fmt.Fprintf(conn, `{"path":"/s/public_html/raw%d.php","reason":"created","size":1,"mtime":1.5,"observed_at":2.5}`+"\n", i)
	}
	conn.SetReadDeadline(time.Now().Add(1500 * time.Millisecond))
	sc := bufio.NewScanner(conn)
	sawBusy := false
	for sc.Scan() {
		t.Logf("RAW %s", sc.Text())
		if len(sc.Text()) > 0 && containsBusy(sc.Text()) {
			sawBusy = true
		}
	}
	conn.Close()
	if !sawBusy {
		t.Fatal("real stub never answered busy")
	}

	// Client end to end against the real stub.
	q := queue.New()
	c := &Client{Socket: sock, Window: 6, BusyBase: 100 * time.Millisecond, BusyMax: 500 * time.Millisecond,
		Logf: func(f string, a ...any) { t.Logf(f, a...) }}
	for i := 0; i < 5; i++ {
		j := jobN(i)
		q.Push(j)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx, q); close(done) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(30 * time.Second)
	for c.Stats().Accepted < 5 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	s := c.Stats()
	t.Logf("client stats: %+v", s)
	if s.Accepted != 5 || s.Busy == 0 {
		t.Fatalf("expected 5 accepted and >=1 busy, got %+v", s)
	}
}

func containsBusy(s string) bool {
	for i := 0; i+4 <= len(s); i++ {
		if s[i:i+4] == "busy" {
			return true
		}
	}
	return false
}
