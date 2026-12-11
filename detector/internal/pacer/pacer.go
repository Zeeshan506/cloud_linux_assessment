// Package pacer limits how fast jobs are sent to the scanner (P2-03, D-034).
//
// Why acks cannot signal capacity: the scanner acknowledges a line when it enters its intake
// queue (1000 entries), long before the file is scanned. A fast ack therefore says nothing about
// scan throughput; the only capacity signal is "busy" (intake queue full). The pacer therefore
// starts conservatively (default 20 jobs/s = the stub's slow mode), probes upward additively
// only while the pacer itself is the bottleneck, and backs off multiplicatively on a busy
// EPISODE. It remembers the rate that caused busy and approaches it cautiously afterwards.
// Zero busy is not promised under unannounced capacity drops: such a drop surfaces as one busy
// episode, the busy jobs are retained by the caller, and the rate is cut.
package pacer

import (
	"context"
	"os"
	"strconv"
	"sync"
	"time"
)

// Config holds the pacer parameters.
type Config struct {
	Initial     float64 // jobs/s at start (default 20)
	Max         float64 // ceiling (default 400)
	Min         float64 // floor (default 1)
	MaxInflight int     // unacked window (default 64)
	Burst       float64 // token bucket size (default 5)
	Now         func() time.Time
	// Sleep waits d or until ctx ends. Injectable for tests.
	Sleep func(ctx context.Context, d time.Duration) error
}

// Stats are diagnostics counters.
type Stats struct {
	Rate, Ceiling                                  float64
	Accepts, Busies, Episodes, Increases, Throttle int64
}

// Pacer is a paced token bucket with AIMD rate control. Safe for concurrent use.
type Pacer struct {
	cfg Config

	mu       sync.Mutex
	rate     float64
	tokens   float64
	last     time.Time
	lastAdj  time.Time
	limited  time.Time // last time Wait had to sleep
	holdTill time.Time // no increase before this
	epEnd    time.Time // busies before this belong to the current episode
	ceiling  float64   // rate that last caused busy (0 = unknown)
	ceilAt   time.Time
	accW     time.Time // start of current accept window
	accCur   int
	accPrev  int
	st       Stats
}

const (
	holdOff     = time.Second
	ceilingTTL  = 60 * time.Second
	nearCeiling = 0.8
)

// PacerFromEnv builds a Pacer from DETECTOR_RATE_INITIAL/MAX/MIN and DETECTOR_MAX_INFLIGHT.
func PacerFromEnv() *Pacer {
	f := func(k string, d float64) float64 {
		if v, err := strconv.ParseFloat(os.Getenv(k), 64); err == nil && v > 0 {
			return v
		}
		return d
	}
	return New(Config{Initial: f("DETECTOR_RATE_INITIAL", 20), Max: f("DETECTOR_RATE_MAX", 400),
		Min: f("DETECTOR_RATE_MIN", 1), MaxInflight: int(f("DETECTOR_MAX_INFLIGHT", 64))})
}

// New builds a Pacer, filling defaults.
func New(c Config) *Pacer {
	if c.Initial <= 0 {
		c.Initial = 20
	}
	if c.Max <= 0 {
		c.Max = 400
	}
	if c.Min <= 0 {
		c.Min = 1
	}
	if c.Min > c.Max {
		c.Min = c.Max
	}
	if c.Initial > c.Max {
		c.Initial = c.Max
	}
	if c.Initial < c.Min {
		c.Initial = c.Min
	}
	if c.MaxInflight <= 0 {
		c.MaxInflight = 64
	}
	if c.Burst <= 0 {
		c.Burst = 5
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Sleep == nil {
		c.Sleep = func(ctx context.Context, d time.Duration) error {
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				return nil
			}
		}
	}
	now := c.Now()
	return &Pacer{cfg: c, rate: c.Initial, tokens: 1, last: now, lastAdj: now, accW: now}
}

// MaxInflight is the bound on unacked sends.
func (p *Pacer) MaxInflight() int { return p.cfg.MaxInflight }

// Rate returns the current jobs/s.
func (p *Pacer) Rate() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rate
}

// Stats returns a snapshot.
func (p *Pacer) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.st
	s.Rate, s.Ceiling = p.rate, p.ceiling
	return s
}

func (p *Pacer) refill(now time.Time) {
	if dt := now.Sub(p.last).Seconds(); dt > 0 {
		p.tokens += dt * p.rate
		if p.tokens > p.cfg.Burst {
			p.tokens = p.cfg.Burst
		}
		p.last = now
	}
}

// tick performs the additive increase once per second, only while the pacer is the limiter.
func (p *Pacer) tick(now time.Time) {
	el := now.Sub(p.lastAdj)
	if el < time.Second {
		return
	}
	p.lastAdj = now
	if el > 2*time.Second {
		el = 2 * time.Second
	}
	if now.Before(p.holdTill) || now.Sub(p.limited) > time.Second {
		return // hold-off after busy, or not actually rate-limited by us
	}
	step := p.rate * 0.1
	if step < 2 {
		step = 2
	}
	if p.ceiling > 0 && now.Sub(p.ceilAt) < ceilingTTL && p.rate >= nearCeiling*p.ceiling {
		step = 1 // probe near/above the rate that caused busy only slowly
	}
	step *= el.Seconds()
	if p.rate+step > p.cfg.Max {
		step = p.cfg.Max - p.rate
	}
	if step > 0 {
		p.rate += step
		p.st.Increases++
	}
}

// Wait blocks until one job may be sent (paced; bursts <= Burst tokens).
func (p *Pacer) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	now := p.cfg.Now()
	p.refill(now)
	p.tick(now)
	if p.tokens >= 1 {
		p.tokens--
		p.mu.Unlock()
		return nil
	}
	d := time.Duration((1 - p.tokens) / p.rate * float64(time.Second))
	p.tokens-- // reserve
	p.limited = now
	p.st.Throttle++
	p.mu.Unlock()
	return p.cfg.Sleep(ctx, d)
}

// OnAccept records a scanner acceptance (intake only; not a capacity signal by itself).
func (p *Pacer) OnAccept() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	p.rollAcc(now)
	p.accCur++
	p.st.Accepts++
	p.tick(now)
}

func (p *Pacer) rollAcc(now time.Time) {
	for now.Sub(p.accW) >= time.Second {
		p.accPrev, p.accCur = p.accCur, 0
		p.accW = p.accW.Add(time.Second)
		if now.Sub(p.accW) >= 2*time.Second {
			p.accPrev, p.accW = 0, now
		}
	}
}

// OnBusy records a busy ack. Busies within one second of an episode start count once.
func (p *Pacer) OnBusy() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	p.st.Busies++
	p.holdTill = now.Add(holdOff)
	if now.Before(p.epEnd) {
		return
	}
	p.epEnd = now.Add(holdOff)
	p.st.Episodes++
	p.rollAcc(now)
	// While the intake queue is full the scanner accepts exactly its processing rate, so the
	// accepts seen over the last full second bound capacity; never remember more than current.
	c := p.rate
	if p.accPrev > 0 && float64(p.accPrev) < c {
		c = float64(p.accPrev)
	}
	if c < p.cfg.Min {
		c = p.cfg.Min
	}
	p.ceiling, p.ceilAt = c, now
	p.rate *= 0.5
	if p.rate < p.cfg.Min {
		p.rate = p.cfg.Min
	}
	if p.tokens > 0 {
		p.tokens = 0
	}
}
