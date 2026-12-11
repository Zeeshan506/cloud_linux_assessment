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
	if s.Episodes != 1 || s.Busies != 10 || p.Rate() != 50 || s.Ceiling != 100 {
		t.Fatalf("%+v rate=%v", s, p.Rate())
	}
	// hold-off: no increase within 1 s of the last busy
	drive(p, k, 900*time.Millisecond)
	if p.Rate() != 50 {
		t.Fatalf("increased during hold-off: %v", p.Rate())
	}
	// next episode after the window halves again
	k.t = k.t.Add(2 * time.Second)
	p.OnBusy()
	if p.Rate() != 25 {
		t.Fatalf("second episode rate %v", p.Rate())
	}
}

func TestSlowProbeNearCeiling(t *testing.T) {
	p, k := newT(Config{Initial: 100, Max: 400})
	p.OnBusy() // ceiling 100, rate 50
	drive(p, k, 10*time.Second)
	// 50 -> 80 quickly (+10%/s), then +1/s: after 10 s must be well below ceiling*1.2
	r1 := p.Rate()
	drive(p, k, 20*time.Second)
	r2 := p.Rate()
	if r1 < 60 || r2-r1 > 22 || r2 <= r1 {
		t.Fatalf("r1=%v r2=%v", r1, r2)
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
