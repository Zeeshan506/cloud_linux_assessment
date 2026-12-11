package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"cldetector/internal/events"
	"cldetector/internal/job"
	"cldetector/internal/model"
	"cldetector/internal/pacer"
	"cldetector/internal/pipeline"
	"cldetector/internal/reconcile"
	"cldetector/internal/scanner"
	"cldetector/internal/state"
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

	if r, err := reconcile.ResolveRoot(root); err == nil {
		root = r
	}

	// Durable state: journal + snapshot in a directory OUTSIDE the watched tree (no recursive events).
	dir := os.Getenv("DETECTOR_STATE_DIR")
	if dir == "" {
		dir = state.DefaultDir(root)
	}
	st, err := state.Open(dir, root, state.OptionsFromEnv())
	if err != nil {
		log.Fatalf("cannot open state dir %q: %v", dir, err)
	}
	defer st.Close()
	logf("state dir=%s baseline_inventory=%v replayed_pending=%d", dir, st.Baseline(), st.Stats().Replayed)

	be, err := events.Select(root, logf)
	if err != nil {
		log.Fatalf("no usable event backend: %v", err)
	}
	logf("backend=%s tree=%s socket=%s", be.Name(), root, sock)

	p := pipeline.New(root, st, logf)
	rc := reconcile.New(root, st, logf)
	rc.Pace, rc.PaceEvery = reconcile.PaceFromEnv()
	rc.OnExec = p.SeedExec
	rc.OnDone = func(bool) { p.EndSeeding() }
	p.Reconcile = rc
	evc := make(chan model.Event, 8192)

	// Optional outcome log (debug/testing): one NDJSON line per attempt/accepted/busy/rejected/uncertain.
	var jl *json.Encoder
	var jlMu sync.Mutex
	if path := os.Getenv("DETECTOR_JOBLOG"); path != "" {
		if f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); err == nil {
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
	pc := pacer.PacerFromEnv()

	p.BeginSeeding()
	errc := make(chan error, 1)
	go func() { errc <- be.Run(ctx, root, evc) }()
	go p.Run(ctx, evc)
	go rc.Run(ctx)
	rc.Trigger("startup") // first launch: baseline of every relevant file; later: reconcile vs inventory
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				logStats(logf, "stats", p, st, c, pc, rc)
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
	_ = c.RunSource(ctx, st, pc)
	_ = st.Sync()
	logStats(logf, "final-stats", p, st, c, pc, rc)
	if err := st.Health(); err != nil {
		logf("ERROR storage unhealthy at shutdown: %v", err)
	}
}

func logStats(logf func(string, ...any), tag string, p *pipeline.Pipeline, st state.Store, c *scanner.Client, pc *pacer.Pacer, rc *reconcile.Reconciler) {
	s := st.Stats()
	logf("%s events=%d submitted=%d dropped=%d overflows=%d store=%+v client=%+v rate=%.1f pacer=%+v reconcile{walks=%d seen=%d observed=%d deleted=%d incomplete=%d running=%v} health=%v",
		tag, p.Events.Load(), p.Submitted.Load(), p.Dropped.Load(), p.Overflows.Load(), s, c.Stats(), pc.Rate(), pc.Stats(),
		rc.Walks.Load(), rc.FilesSeen.Load(), rc.Observed.Load(), rc.Deleted.Load(), rc.Incomplete.Load(), rc.Running(), st.Health())
}
