package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"cldetector/internal/events"
	"cldetector/internal/job"
	"cldetector/internal/model"
	"cldetector/internal/pipeline"
	"cldetector/internal/queue"
	"cldetector/internal/scanner"
)

func main() {
	root, sock := os.Getenv("SEED_TREE"), os.Getenv("SCANNER_SOCKET")
	if root == "" || sock == "" {
		fmt.Fprintln(os.Stderr, "SEED_TREE and SCANNER_SOCKET must be set")
		os.Exit(2)
	}
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	logf := func(f string, a ...any) { log.Printf(f, a...) }
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	be, err := events.Select(root, logf)
	if err != nil {
		log.Fatalf("no usable event backend: %v", err)
	}
	logf("backend=%s tree=%s socket=%s", be.Name(), root, sock)

	q := queue.New()
	p := pipeline.New(root, q, logf)
	evc := make(chan model.Event, 8192)

	// Optional outcome log (debug/testing): one NDJSON line per attempt/accepted/busy/rejected/uncertain.
	var jl *json.Encoder
	var jlMu sync.Mutex
	if path := os.Getenv("DETECTOR_JOBLOG"); path != "" {
		if f, err := os.Create(path); err == nil {
			defer f.Close()
			jl = json.NewEncoder(f)
		}
	}
	c := &scanner.Client{Socket: sock, Logf: logf, Prepare: job.Prepare,
		OnResult: func(j model.Job, outcome string) {
			if jl == nil {
				return
			}
			jlMu.Lock()
			_ = jl.Encode(map[string]any{"event": outcome, "t": job.Now(), "path": j.Path, "reason": j.Reason,
				"size": j.Size, "mtime": j.MTime, "observed_at": j.ObservedAt})
			jlMu.Unlock()
		}}

	errc := make(chan error, 1)
	go func() { errc <- be.Run(ctx, root, evc) }()
	p.BeginSeeding()
	go p.Run(ctx, evc)
	go p.SeedExecState(ctx, func(r string, fn func(string, os.FileInfo)) error {
		return filepath.WalkDir(r, func(path string, d fs.DirEntry, err error) error {
			if err == nil && d.Type().IsRegular() {
				if fi, e := d.Info(); e == nil {
					fn(path, fi)
				}
			}
			return nil
		})
	})
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				st := c.Stats()
				logf("stats events=%d submitted=%d dropped=%d overflows=%d queue=%d (high %d) %+v",
					p.Events.Load(), p.Submitted.Load(), p.Dropped.Load(), p.Overflows.Load(), q.Len(), q.HighWater(), st)
			}
		}
	}()
	go func() {
		select {
		case err := <-errc:
			if err != nil && ctx.Err() == nil {
				log.Printf("backend stopped: %v", err)
				stop()
			}
		case <-ctx.Done():
		}
	}()
	_ = c.Run(ctx, q)
	logf("final-stats events=%d submitted=%d dropped=%d overflows=%d queue=%d queue_high_water=%d client=%+v",
		p.Events.Load(), p.Submitted.Load(), p.Dropped.Load(), p.Overflows.Load(), q.Len(), q.HighWater(), c.Stats())
	logf("shutdown: queue=%d unsent jobs", q.Len())
}
