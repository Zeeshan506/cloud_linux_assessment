package pacer

import (
	"context"
	"testing"
	"time"
)

type clk struct{ t time.Time }

func (c *clk) now() time.Time { return c.t }
func (c *clk) sleep(_ context.Context, d time.Duration) error {
	c.t = c.t.Add(d)
	return nil
}

func newT(c Config) (*Pacer, *clk) {
	k := &clk{time.Unix(1000, 0)}
	c.Now, c.Sleep = k.now, k.sleep
	return New(c), k
}

// drive sends for dur at the pacer's pace, one OnAccept per send.
func drive(p *Pacer, k *clk, dur time.Duration) {
	end := k.t.Add(dur)
	for k.t.Before(end) {
		p.Wait(context.Background())
		p.OnAccept()
	}
}

func TestDefaultsAndEnv(t *testing.T) {
	t.Setenv("DETECTOR_RATE_INITIAL", "7")
	t.Setenv("DETECTOR_MAX_INFLIGHT", "9")
	p := PacerFromEnv()
	if p.Rate() != 7 || p.MaxInflight() != 9 || p.cfg.Max != 400 || p.cfg.Min != 1 {
		t.Fatalf("%+v rate=%v", p.cfg, p.Rate())
	}
	q, _ := newT(Config{})
	if q.Rate() != 20 || q.MaxInflight() != 64 {
		t.Fatal("defaults")
	}
}

func TestPacedNoBigBursts(t *testing.T) {
	p, k := newT(Config{Initial: 10, Max: 10})
	k.t = k.t.Add(time.Hour) // long idle must not build a big burst
	start := k.t
	for i := 0; i < 50; i++ {
		p.Wait(context.Background())
	}
	if el := k.t.Sub(start).Seconds(); el < 4.0 || el > 5.2 { // 50 sends, 5 burst, 10/s -> ~4.5s
		t.Fatalf("elapsed %.2fs", el)
	}
}

func TestAdditiveIncreaseOnlyWhenLimited(t *testing.T) {
	p, k := newT(Config{Initial: 20, Max: 400})
	drive(p, k, 5*time.Second)
	if p.Rate() <= 25 {
		t.Fatalf("rate %v should have grown", p.Rate())
	}
	// idle: no Wait sleeps -> no growth
	q, k2 := newT(Config{Initial: 20, Max: 400})
	for i := 0; i < 10; i++ {
		k2.t = k2.t.Add(2 * time.Second)
		q.OnAccept()
	}
	if q.Rate() != 20 {
		t.Fatalf("idle rate changed to %v", q.Rate())
	}
}

func TestBusyEpisodeCountsOnceAndHoldOff(t *testing.T) {
	p, k := newT(Config{Initial: 100, Max: 400})
	for i := 0; i < 10; i++ { // several busies in one RTT
		p.OnBusy()
		k.t = k.t.Add(10 * time.Millisecond)
	}
	s := p.Stats()
	if s.Episodes != 1 || s.Busies != 10 || p.Rate() != 50 || s.Ceiling != 80 {
		t.Fatalf("%+v rate=%v", s, p.Rate())
	}
	drive(p, k, 14*time.Second) // hold-off 15 s: no increase
	if p.Rate() != 50 {
		t.Fatalf("increased during hold-off: %v", p.Rate())
	}
	drive(p, k, 3*time.Second)
	if p.Rate() <= 50 {
		t.Fatalf("no increase after hold-off: %v", p.Rate())
	}
}

func TestHoldOffGrowsAndCeilingCapsProbe(t *testing.T) {
	p, k := newT(Config{Initial: 100, Max: 400})
	holds := []time.Duration{}
	for i := 0; i < 6; i++ {
		p.OnBusy()
		holds = append(holds, p.holdTill.Sub(k.t))
		k.t = p.holdTill.Add(time.Second) // next busy comes after hold-off: probe-induced
	}
	want := []time.Duration{15, 30, 60, 120, 240, 300}
	for i, w := range want {
		if holds[i] != w*time.Second {
			t.Fatalf("hold %d = %v want %v", i, holds[i], w*time.Second)
		}
	}
	// never above 0.9x ceiling while probing
	p2, k2 := newT(Config{Initial: 100, Max: 400})
	p2.OnBusy() // ceiling 80
	drive(p2, k2, 5*time.Minute)
	if p2.Rate() > 0.9*80+0.001 || p2.Rate() < 60 {
		t.Fatalf("rate %v", p2.Rate())
	}
}

func TestBusyWithinHoldOffDoesNotEscalate(t *testing.T) {
	p, k := newT(Config{Initial: 200, Max: 400})
	p.OnBusy()
	k.t = k.t.Add(1500 * time.Millisecond) // still draining queue: second episode, same overshoot
	p.OnBusy()
	if p.streak != 1 || p.holdTill.Sub(k.t) != 15*time.Second {
		t.Fatalf("streak=%d hold=%v", p.streak, p.holdTill.Sub(k.t))
	}
	if p.Rate() != 50 {
		t.Fatalf("rate %v", p.Rate())
	}
}

func TestLongBusyFreeStretchRelaxes(t *testing.T) {
	p, k := newT(Config{Initial: 100, Max: 400})
	p.OnBusy() // ceiling 80, streak 1
	drive(p, k, 11*time.Minute)
	if c := p.Stats().Ceiling; c < 87 || c > 89 || p.streak != 0 {
		t.Fatalf("not relaxed: %+v streak=%d", p.Stats(), p.streak)
	}
	if p.Rate() > 0.9*88+0.01 {
		t.Fatalf("probed beyond relaxed ceiling: %v", p.Rate())
	}
}

// sim models the scanner: intake queue of qsize drained at capacity(t); a send into a full queue
// is busy. The sender is always backlogged. Returns episode start times (seconds).
func sim(cfg Config, dur time.Duration, capacity func(el time.Duration) float64, qsize float64) (eps []time.Duration, busy, sent int, p *Pacer) {
	k := &clk{time.Unix(1000, 0)}
	start := k.t
	var q float64
	last := k.t
	drain := func() {
		el := k.t.Sub(start)
		q -= k.t.Sub(last).Seconds() * capacity(el)
		if q < 0 {
			q = 0
		}
		last = k.t
	}
	cfg.Now = k.now
	cfg.Sleep = func(_ context.Context, d time.Duration) error { k.t = k.t.Add(d); return nil }
	p = New(cfg)
	for k.t.Sub(start) < dur {
		p.Wait(context.Background())
		drain()
		sent++
		if q+1 > qsize {
			busy++
			before := p.Stats().Episodes
			p.OnBusy()
			if p.Stats().Episodes > before {
				eps = append(eps, k.t.Sub(start))
			}
			continue
		}
		q++
		p.OnAccept()
	}
	return
}

// clusters merges episodes closer than 10 s (one overshoot draining the queue) into one.
func clusters(eps []time.Duration) (c []time.Duration) {
	for i, e := range eps {
		if i == 0 || e-eps[i-1] > 10*time.Second {
			c = append(c, e)
		}
	}
	return
}

func TestSimStableCapacityDecays(t *testing.T) {
	eps, busy, sent, p := sim(Config{Initial: 20, Max: 400}, time.Hour, func(time.Duration) float64 { return 100 }, 1000)
	t.Logf("R=100 default MAX, 1h: episodes=%d at %v busy=%d sent=%d rate=%.1f", len(eps), eps, busy, sent, p.Rate())
	cl := clusters(eps)
	if len(cl) > 3 {
		t.Fatalf("overshoot clusters %d: %v", len(cl), cl)
	}
	if p.Rate() > 100 {
		t.Fatalf("rate above capacity at end: %v", p.Rate())
	}
	for i := 2; i < len(cl); i++ {
		if cl[i]-cl[i-1] <= cl[i-1]-cl[i-2] {
			t.Fatalf("frequency not strictly decaying: %v", cl)
		}
	}
}

func TestSimRateMaxEqualsCapacityZeroBusy(t *testing.T) {
	_, busy, sent, p := sim(Config{Initial: 20, Max: 100}, time.Hour, func(time.Duration) float64 { return 100 }, 1000)
	t.Logf("R=100 MAX=100, 1h: busy=%d sent=%d rate=%.1f", busy, sent, p.Rate())
	if busy != 0 {
		t.Fatalf("busy=%d, guarantee is zero", busy)
	}
}

func TestSimSlowMode(t *testing.T) {
	eps, busy, _, p := sim(Config{Initial: 20, Max: 400}, time.Hour, func(time.Duration) float64 { return 20 }, 1000)
	t.Logf("slow 20/s from 20: episodes=%d at %v busy=%d final rate=%.1f", len(eps), eps, busy, p.Rate())
	if len(clusters(eps)) > 3 || p.Rate() > 21 {
		t.Fatalf("clusters=%d rate=%v", len(clusters(eps)), p.Rate())
	}
}

func TestSimCapacityDrop(t *testing.T) {
	cap := func(el time.Duration) float64 {
		if el < 5*time.Minute {
			return 200
		}
		return 20
	}
	eps, busy, _, p := sim(Config{Initial: 20, Max: 400}, 2*time.Hour, cap, 1000)
	t.Logf("drop 200->20 at 5m: episodes=%d at %v busy=%d final rate=%.1f", len(eps), eps, busy, p.Rate())
	cl := clusters(eps)
	if len(cl) > 6 || p.Rate() > 20.5 {
		t.Fatalf("clusters=%d rate=%v", len(cl), p.Rate())
	}
	for i := 4; i < len(cl); i++ { // after the drop is absorbed, probes are >= 30 min apart
		if cl[i]-cl[i-1] < 30*time.Minute {
			t.Fatalf("oscillation not decaying: %v", cl)
		}
	}
}

func TestMinimumAndMaximum(t *testing.T) {
	p, k := newT(Config{Initial: 4, Min: 3, Max: 6})
	for i := 0; i < 5; i++ {
		p.OnBusy()
		k.t = k.t.Add(2 * time.Second)
	}
	if p.Rate() != 3 {
		t.Fatalf("min violated %v", p.Rate())
	}
	drive(p, k, 60*time.Second)
	if p.Rate() > 6 {
		t.Fatalf("max violated %v", p.Rate())
	}
}

func TestWaitHonoursContext(t *testing.T) {
	p := New(Config{Initial: 1, Max: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var err error
	for i := 0; i < 10 && err == nil; i++ {
		err = p.Wait(ctx)
	}
	if err == nil {
		t.Fatal("expected ctx error")
	}
}
