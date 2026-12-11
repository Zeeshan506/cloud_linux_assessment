package state

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func obsP(s *JournalStore, path string, n int64, at time.Time, prio int) {
	s.Observe(Change{Path: path, Ver: ver(n), Reason: "modified", ObservedAt: float64(at.Unix()), StatAt: at.UnixNano() + n, Priority: prio})
}

func TestLiveLeasedBeforeBulkBacklog(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	for i := 0; i < 10000; i++ {
		obsP(s, p("a", fmt.Sprintf("b%d", i)), 1, clk.Now(), 1)
	}
	clk.Add(time.Second)
	live := p("a", "live")
	obsP(s, live, 1, clk.Now(), 0)
	clk.Add(2*time.Second - time.Second) // baseline eligible since t+2s; live eligible at t+3s
	if it, ok, _ := s.Lease(clk.Now()); !ok || it.Path == live {
		t.Fatalf("baseline only should lease before live window elapses: %v %v", it, ok)
	}
	clk.Add(time.Second) // live window elapsed
	it, ok, _ := s.Lease(clk.Now())
	if !ok || it.Path != live {
		t.Fatalf("live must lease first once eligible, got %q", it.Path)
	}
	if s.Stats().Pending != 9999 {
		t.Fatalf("pending %d", s.Stats().Pending)
	}
}

func TestPriorityFairnessAcrossAccounts(t *testing.T) {
	clk := newClock()
	s := newStore(t, t.TempDir(), clk, nil)
	defer s.Close()
	for i := 0; i < 50; i++ {
		obsP(s, p("a", fmt.Sprintf("x%d", i)), 1, clk.Now(), 1)
		obsP(s, p("b", fmt.Sprintf("x%d", i)), 1, clk.Now(), i%2)
	}
	clk.Add(3 * time.Second)
	counts := map[string]int{}
	var order []string
	for i := 0; i < 20; i++ {
		it, ok, _ := s.Lease(clk.Now())
		if !ok {
			t.Fatal("expected item")
		}
		counts[it.Account]++
		order = append(order, it.Account)
	}
	if counts["a"] != 10 || counts["b"] != 10 {
		t.Fatalf("round robin broken: %v", order)
	}
	// within account b, priority-0 items (even k) lease before any priority-1 item
	var bk []int
	for {
		it, ok, _ := s.Lease(clk.Now())
		if !ok {
			break
		}
		if it.Account == "b" {
			var k int
			fmt.Sscan(strings.TrimPrefix(filepath.Base(it.Path), "x"), &k)
			bk = append(bk, k%2)
		}
	}
	sawBulk := false
	for _, c := range bk {
		if c == 1 {
			sawBulk = true
		} else if sawBulk {
			t.Fatalf("priority 0 leased after bulk in same account: %v", bk)
		}
	}
}

func TestLiveUpgradesBulkNeverDowngrades(t *testing.T) {
	clk := newClock()
	dir := t.TempDir()
	s := newStore(t, dir, clk, nil)
	x, y, z := p("a", "x"), p("a", "y"), p("a", "z")
	obsP(s, x, 1, clk.Now(), 1)
	obsP(s, y, 1, clk.Now(), 1)
	obsP(s, z, 1, clk.Now(), 0)
	obsP(s, x, 1, clk.Now(), 0) // same version live sighting upgrades
	obsP(s, z, 2, clk.Now(), 1) // bulk never downgrades
	s.Sync()
	abandon(s)
	s2 := newStore(t, dir, clk, nil) // replay keeps priority
	defer s2.Close()
	if s2.Stats().Pending != 3 {
		t.Fatalf("replay lost pending: %d", s2.Stats().Pending)
	}
	clk.Add(5 * time.Second)
	got := map[string]bool{}
	for i := 0; i < 2; i++ {
		it, ok, _ := s2.Lease(clk.Now())
		if !ok {
			t.Fatal("no lease")
		}
		got[it.Path] = true
	}
	if !got[x] || !got[z] || got[y] {
		t.Fatalf("first two leases must be the priority-0 paths x,z: %v", got)
	}
}

func TestEmptyRootFileAdoptedMismatchRefused(t *testing.T) {
	dir := t.TempDir()
	r1, r2 := t.TempDir(), t.TempDir()
	o := Options{Logf: func(string, ...any) {}}
	for _, content := range []string{"", " \n"} {
		if err := os.WriteFile(filepath.Join(dir, "root"), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		s, err := Open(dir, r1, o)
		if err != nil {
			t.Fatalf("empty root file must be adopted: %v", err)
		}
		s.Close()
		b, _ := os.ReadFile(filepath.Join(dir, "root"))
		if strings.TrimSpace(string(b)) == "" {
			t.Fatal("root file not rewritten")
		}
	}
	_, err := Open(dir, r2, o)
	if err == nil || !strings.Contains(err.Error(), "delete "+filepath.Join(dir, "root")) {
		t.Fatalf("mismatch must be refused naming the file: %v", err)
	}
}
