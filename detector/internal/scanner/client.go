// Package scanner owns the single persistent UNIX socket connection to the scanner.
//
// Protocol: newline-delimited JSON. Jobs are pipelined (bounded in-flight window). Acks are
// matched to sends strictly FIFO per connection, never by path (duplicate paths can be in
// flight and a bad_request ack may carry path:null). Lines carrying a "verdict" key are
// asynchronous verdicts and are skipped.
package scanner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"cldetector/internal/model"
	"cldetector/internal/queue"
)

// Result of one submission attempt.
type Result int

const (
	Accepted  Result = iota // {"accepted":true}
	Busy                    // {"accepted":false,"reason":"busy"}: retry later
	Rejected                // bad_request: job invalid, do not retry
	Uncertain               // connection failure before ack: requeue
)

// Submitter sends jobs; acks are matched FIFO per connection, verdict lines are skipped.
type Submitter interface {
	Submit(ctx context.Context, j model.Job) Result
}

// Stats are cumulative counters (safe to read concurrently).
type Stats struct {
	Sent, Accepted, Busy, Rejected, Uncertain, Dropped, Connects int64
}

// Client submits jobs from a queue over one persistent connection.
type Client struct {
	Socket       string
	Window       int           // max unacked sends (default 64)
	DialTimeout  time.Duration // default 5s
	WriteTimeout time.Duration // default 10s
	AckTimeout   time.Duration // default 10s
	BusyBase     time.Duration // first busy backoff (default 200ms)
	BusyMax      time.Duration // cap (default 10s)
	ReconnBase   time.Duration // first reconnect backoff (default 100ms)
	ReconnMax    time.Duration // cap (default 5s)
	// Prepare runs before every send (job.Prepare). keep=false drops the job silently.
	Prepare func(model.Job) (model.Job, bool)
	Logf    func(format string, args ...any)
	// OnResult, if set, is told every outcome for a job: "attempt" (written to the socket),
	// "accepted", "busy", "rejected" or "uncertain" (connection lost before an ack).
	OnResult func(j model.Job, outcome string)

	sent, accepted, busy, rejected, uncertain, dropped, connects atomic.Int64
}

func (c *Client) note(j model.Job, outcome string) {
	if c.OnResult != nil {
		c.OnResult(j, outcome)
	}
}

// Stats returns a snapshot of the counters.
func (c *Client) Stats() Stats {
	return Stats{c.sent.Load(), c.accepted.Load(), c.busy.Load(), c.rejected.Load(),
		c.uncertain.Load(), c.dropped.Load(), c.connects.Load()}
}

func (c *Client) defaults() {
	set := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	if c.Window <= 0 {
		c.Window = 64
	}
	set(&c.DialTimeout, 5*time.Second)
	set(&c.WriteTimeout, 10*time.Second)
	set(&c.AckTimeout, 10*time.Second)
	set(&c.BusyBase, 200*time.Millisecond)
	set(&c.BusyMax, 10*time.Second)
	set(&c.ReconnBase, 100*time.Millisecond)
	set(&c.ReconnMax, 5*time.Second)
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
}

// backoff returns base*2^(n-1) capped at max, with jitter in [d/2, d].
func backoff(base, max time.Duration, n int) time.Duration {
	d := base
	for i := 1; i < n && d < max; i++ {
		d *= 2
	}
	if d > max {
		d = max
	}
	return d/2 + time.Duration(rand.Int63n(int64(d/2)+1))
}

type ack struct {
	accepted bool
	reason   string
}

type line struct {
	Accepted *bool           `json:"accepted"`
	Reason   string          `json:"reason"`
	Verdict  json.RawMessage `json:"verdict"`
}

type pending struct {
	j  model.Job
	at time.Time
}

// Run submits jobs from q until ctx is done. It reconnects forever; the only error is ctx's.
func (c *Client) Run(ctx context.Context, q queue.Queue) error {
	c.defaults()
	fails := 0
	for ctx.Err() == nil {
		d := net.Dialer{Timeout: c.DialTimeout}
		conn, err := d.DialContext(ctx, "unix", c.Socket)
		if err == nil {
			c.connects.Add(1)
			got := c.session(ctx, q, conn)
			if got {
				fails = 0
			}
		} else if ctx.Err() == nil {
			c.Logf("scanner: dial: %v", err)
		}
		fails++
		select {
		case <-ctx.Done():
		case <-time.After(backoff(c.ReconnBase, c.ReconnMax, fails)):
		}
	}
	return ctx.Err()
}

// session runs one connection until it fails or ctx ends. All unacked jobs are requeued.
// It reports whether at least one ack was received (the connection was healthy).
func (c *Client) session(ctx context.Context, q queue.Queue, conn net.Conn) (healthy bool) {
	sctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	acks := make(chan ack, c.Window+1)
	rerr := make(chan error, 1)
	jobs := make(chan model.Job)
	var inflight []pending
	defer func() {
		cancel()
		conn.Close()
		wg.Wait()
		for _, p := range inflight { // uncertain: requeue everything unacked
			c.uncertain.Add(1)
			c.note(p.j, "uncertain")
			q.Requeue(p.j)
		}
	}()

	wg.Add(2)
	go func() { // reader
		defer wg.Done()
		sc := bufio.NewScanner(conn)
		sc.Buffer(make([]byte, 64*1024), 1<<20)
		for sc.Scan() {
			var l line
			if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
				c.Logf("scanner: unparsable line %q", sc.Text())
				continue
			}
			if l.Verdict != nil { // async verdict: never an ack
				continue
			}
			if l.Accepted == nil {
				c.Logf("scanner: unknown line %q", sc.Text())
				continue
			}
			select {
			case acks <- ack{*l.Accepted, l.Reason}:
			case <-sctx.Done():
				return
			}
		}
		err := sc.Err()
		if err == nil {
			err = errors.New("EOF")
		}
		rerr <- err
	}()
	go func() { // fetcher: holds at most one job; returns it if the session ends first
		defer wg.Done()
		for {
			j, err := q.Next(sctx)
			if err != nil {
				return
			}
			select {
			case jobs <- j:
			case <-sctx.Done():
				q.Requeue(j)
				return
			}
		}
	}()

	var pauseUntil time.Time
	streak := 0
	var curDelay time.Duration
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()

	for {
		var sendCh <-chan model.Job
		if len(inflight) < c.Window && !time.Now().Before(pauseUntil) {
			sendCh = jobs
		}
		var pauseCh <-chan time.Time
		if sendCh == nil && len(inflight) < c.Window {
			pauseCh = time.After(time.Until(pauseUntil))
		}
		d := time.Hour
		if len(inflight) > 0 {
			d = time.Until(inflight[0].at.Add(c.AckTimeout))
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(d)
		select {
		case <-ctx.Done():
			return healthy
		case err := <-rerr:
			c.Logf("scanner: connection lost (%v), %d unacked", err, len(inflight))
			return healthy
		case <-timer.C:
			c.Logf("scanner: ack timeout, %d unacked", len(inflight))
			return healthy
		case <-pauseCh:
		case j := <-sendCh:
			if c.Prepare != nil {
				var keep bool
				if j, keep = c.Prepare(j); !keep {
					c.dropped.Add(1)
					continue
				}
			}
			b, _ := json.Marshal(j)
			conn.SetWriteDeadline(time.Now().Add(c.WriteTimeout))
			// Record before writing: a failed/partial write is uncertain and requeued.
			inflight = append(inflight, pending{j, time.Now()})
			if _, err := conn.Write(append(b, '\n')); err != nil {
				c.Logf("scanner: write: %v", err)
				return healthy
			}
			c.sent.Add(1)
			c.note(j, "attempt")
		case a := <-acks:
			healthy = true
			if len(inflight) == 0 {
				c.Logf("scanner: ack with nothing in flight, ignored")
				continue
			}
			p := inflight[0]
			inflight = inflight[1:]
			switch {
			case a.accepted:
				c.accepted.Add(1)
				c.note(p.j, "accepted")
				if !time.Now().Before(pauseUntil) {
					streak = 0
				}
			case a.reason == "busy":
				c.busy.Add(1)
				c.note(p.j, "busy")
				now := time.Now()
				if !now.Before(pauseUntil) { // new busy episode
					streak++
					curDelay = backoff(c.BusyBase, c.BusyMax, streak)
					pauseUntil = now.Add(curDelay)
				}
				q.RequeueAfter(p.j, curDelay)
			case a.reason == "bad_request":
				c.rejected.Add(1)
				c.note(p.j, "rejected")
				c.Logf("scanner: bad_request for %s (%s); dropped, not retried", p.j.Path, fmt.Sprint(p.j.Reason))
			default:
				// Unknown rejection: not provably transient. Retrying forever could loop,
				// so treat like bad_request.
				c.rejected.Add(1)
				c.note(p.j, "rejected")
				c.Logf("scanner: rejected %s: %q; dropped", p.j.Path, a.reason)
			}
		}
	}
}
