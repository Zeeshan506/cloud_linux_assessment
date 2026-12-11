package scanner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"net"
	"sync"
	"time"

	"cldetector/internal/job"
	"cldetector/internal/model"
	"cldetector/internal/pacer"
	"cldetector/internal/state"
)

// Source is the subset of state.Store the client needs (lease protocol).
type Source interface {
	Lease(now time.Time) (it state.Item, ok bool, wake time.Time)
	Ack(it state.Item)
	Release(it state.Item, retryAt time.Time)
	Drop(it state.Item)
	Wake() <-chan struct{}
}

type sent struct {
	j  model.Job
	it state.Item
	at time.Time
}

// logLimiter lets a message through at most once per interval (outage log rate limit).
type logLimiter struct {
	mu   sync.Mutex
	last time.Time
	gap  time.Duration
}

func (l *logLimiter) ok() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if time.Since(l.last) < l.gap {
		return false
	}
	l.last = time.Now()
	return true
}

// RunSource delivers leased items to the scanner until ctx ends, over one persistent connection
// with a pipelined window bounded by p.MaxInflight. Outcomes: accepted -> Ack; busy -> Release
// with backoff (never dropped); bad_request/unknown -> Drop; connection loss -> every unacked
// item is Released shortly (uncertain). Reconnects use capped exponential backoff and, while the
// scanner is down, nothing is leased, so work stays in the store.
func (c *Client) RunSource(ctx context.Context, src Source, p *pacer.Pacer) error {
	c.defaults()
	if p == nil {
		p = pacer.New(pacer.Config{})
	}
	if p.MaxInflight() < c.Window {
		c.Window = p.MaxInflight()
	}
	lim := &logLimiter{gap: 10 * time.Second}
	fails := 0
	for ctx.Err() == nil {
		d := net.Dialer{Timeout: c.DialTimeout}
		conn, err := d.DialContext(ctx, "unix", c.Socket)
		if err == nil {
			c.connects.Add(1)
			if c.sourceSession(ctx, src, p, conn) {
				fails = 0
			}
		} else if ctx.Err() == nil && (fails == 0 || lim.ok()) {
			c.Logf("scanner: dial failed (%d consecutive): %v", fails+1, err)
		}
		fails++
		select {
		case <-ctx.Done():
		case <-time.After(backoff(c.ReconnBase, c.ReconnMax, fails)):
		}
	}
	return ctx.Err()
}

func uncertainRetry() time.Time {
	return time.Now().Add(50*time.Millisecond + time.Duration(rand.Int63n(int64(200*time.Millisecond))))
}

// prepareItem revalidates the file and builds the wire job from ONE stat; the version of that
// same stat goes into SentVer (Ver stays the lease identity). Only Gone/Invalid conditions
// drop; any other error (EACCES, EMFILE, transient) is retried.
func prepareItem(it state.Item) (j model.Job, out state.Item, v verdictKind) {
	j, fi, err := job.BuildInfo(it.Path, it.Reason, it.ObservedAt)
	switch {
	case err == nil:
	case errors.Is(err, job.ErrGone), errors.Is(err, job.ErrNotRegular), errors.Is(err, job.ErrOutside), errors.Is(err, job.ErrReason):
		return j, it, vDrop
	default:
		return j, it, vRetry
	}
	it.SentVer = job.VersionOf(fi)
	return j, it, vSend
}

type verdictKind int

const (
	vSend verdictKind = iota
	vDrop
	vRetry
)

func (c *Client) sourceSession(ctx context.Context, src Source, p *pacer.Pacer, conn net.Conn) (healthy bool) {
	sctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	acks := make(chan ack, c.Window+1)
	rerr := make(chan error, 1)
	type prepared struct {
		j  model.Job
		it state.Item
	}
	jobs := make(chan prepared)
	var inflight []sent
	defer func() {
		cancel()
		conn.Close()
		wg.Wait()
		for _, s := range inflight {
			c.uncertain.Add(1)
			c.note(s.j, "uncertain")
			src.Release(s.it, uncertainRetry())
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
				continue
			}
			if l.Verdict != nil || l.Accepted == nil {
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
	go func() { // fetcher: lease -> pace -> prepare; holds at most one item
		defer wg.Done()
		for sctx.Err() == nil {
			it, ok, wake := src.Lease(time.Now())
			if !ok {
				d := time.Second
				if !wake.IsZero() {
					if w := time.Until(wake); w < d {
						d = w
					}
				}
				if d < time.Millisecond {
					d = time.Millisecond
				}
				t := time.NewTimer(d)
				select {
				case <-sctx.Done():
				case <-t.C:
				case <-src.Wake():
				}
				t.Stop()
				continue
			}
			if err := p.Wait(sctx); err != nil {
				src.Release(it, time.Now())
				return
			}
			j, it2, vk := prepareItem(it)
			if vk == vDrop {
				c.dropped.Add(1)
				src.Drop(it)
				continue
			}
			if vk == vRetry {
				src.Release(it, time.Now().Add(backoff(time.Second, 30*time.Second, it.Attempts+1)))
				continue
			}
			select {
			case jobs <- prepared{j, it2}:
			case <-sctx.Done():
				src.Release(it, time.Now())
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
		var sendCh <-chan prepared
		if len(inflight) < c.Window {
			sendCh = jobs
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
		case pr := <-sendCh:
			b, _ := json.Marshal(pr.j)
			conn.SetWriteDeadline(time.Now().Add(c.WriteTimeout))
			inflight = append(inflight, sent{pr.j, pr.it, time.Now()})
			if _, err := conn.Write(append(b, '\n')); err != nil {
				c.Logf("scanner: write: %v", err)
				return healthy
			}
			c.sent.Add(1)
			c.note(pr.j, "attempt")
		case a := <-acks:
			healthy = true
			if len(inflight) == 0 {
				continue
			}
			s := inflight[0]
			inflight = inflight[1:]
			switch {
			case a.accepted:
				c.accepted.Add(1)
				c.note(s.j, "accepted")
				src.Ack(s.it)
				p.OnAccept()
				if !time.Now().Before(pauseUntil) {
					streak = 0
				}
			case a.reason == "busy":
				c.busy.Add(1)
				c.note(s.j, "busy")
				now := time.Now()
				if !now.Before(pauseUntil) {
					streak++
					curDelay = backoff(c.BusyBase, c.BusyMax, streak)
					pauseUntil = now.Add(curDelay)
				}
				src.Release(s.it, now.Add(curDelay))
				p.OnBusy()
			default: // bad_request or unknown: not provably transient
				c.rejected.Add(1)
				c.note(s.j, "rejected")
				c.Logf("scanner: rejected %s: %q; dropped", s.j.Path, a.reason)
				src.Drop(s.it)
			}
		}
	}
}
