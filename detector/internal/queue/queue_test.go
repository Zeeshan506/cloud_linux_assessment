package queue

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"cldetector/internal/model"
)

func TestFIFOManyPaths(t *testing.T) {
	q := New()
	for i := 0; i < 5000; i++ {
		q.Push(model.Job{Path: "p" + strconv.Itoa(i), Size: int64(i)})
	}
	if q.Len() != 5000 || q.HighWater() != 5000 {
		t.Fatalf("len=%d hw=%d", q.Len(), q.HighWater())
	}
	for i := 0; i < 5000; i++ {
		j, err := q.Next(context.Background())
		if err != nil || j.Size != int64(i) {
			t.Fatalf("i=%d got %v %v", i, j, err)
		}
	}
	if q.Len() != 0 {
		t.Fatal("not empty")
	}
}

func TestNextBlocksAndCancels(t *testing.T) {
	q := New()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := q.Next(ctx); err == nil {
		t.Fatal("expected ctx error")
	}
	go func() { time.Sleep(30 * time.Millisecond); q.Push(model.Job{Path: "a"}) }()
	j, err := q.Next(context.Background())
	if err != nil || j.Path != "a" {
		t.Fatal(j, err)
	}
}

func TestRequeueAfter(t *testing.T) {
	q := New()
	q.RequeueAfter(model.Job{Path: "d"}, 80*time.Millisecond)
	if q.Len() != 1 {
		t.Fatal("delayed job must count in Len")
	}
	start := time.Now()
	j, _ := q.Next(context.Background())
	if j.Path != "d" || time.Since(start) < 70*time.Millisecond {
		t.Fatalf("delivered too early: %v", time.Since(start))
	}
	if q.Len() != 0 {
		t.Fatal(q.Len())
	}
}

func TestConcurrentNoLossNoBlock(t *testing.T) {
	q := New()
	const n = 20000
	var wg sync.WaitGroup
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < n/4; i++ {
				q.Push(model.Job{Path: strconv.Itoa(p) + "/" + strconv.Itoa(i)})
			}
		}(p)
	}
	seen := map[string]bool{}
	var mu sync.Mutex
	var cw sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	for c := 0; c < 3; c++ {
		cw.Add(1)
		go func() {
			defer cw.Done()
			for {
				j, err := q.Next(ctx)
				if err != nil {
					return
				}
				mu.Lock()
				seen[j.Path] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		l := len(seen)
		mu.Unlock()
		if l == n {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	cw.Wait()
	if len(seen) != n {
		t.Fatalf("got %d of %d", len(seen), n)
	}
}

func TestCoalesceWaitingPathOnly(t *testing.T) {
	q := New()
	q.Push(model.Job{Path: "/a"})
	q.Push(model.Job{Path: "/a"}) // covered by the waiting entry
	q.Push(model.Job{Path: "/b"})
	if q.Len() != 2 {
		t.Fatalf("len=%d want 2", q.Len())
	}
	j, _ := q.Next(context.Background()) // /a now in flight, no longer waiting
	if j.Path != "/a" {
		t.Fatalf("got %s", j.Path)
	}
	q.Push(model.Job{Path: "/a"}) // change after send must be queued again
	if q.Len() != 2 {
		t.Fatalf("len=%d want 2 after re-push of in-flight path", q.Len())
	}
}
