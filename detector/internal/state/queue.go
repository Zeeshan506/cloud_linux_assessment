package state

import (
	"container/heap"
	"time"

	"cldetector/internal/model"
)

// entry is the per-path state. Fields are guarded by JournalStore.mu.
type entry struct {
	path string
	acct *account

	known     model.Version // newest observed version
	knownStat int64

	hasAcked bool
	acked    model.Version
	lastSent time.Time

	pend     bool // a version awaits delivery (not yet leased)
	pVer     model.Version
	pReason  string
	pObs     float64
	eligible time.Time
	seq      uint64 // FIFO tie-break
	attempts int

	inflight bool
	ifVer    model.Version
	ifReason string
	ifObs    float64
	prio     int // 0 live, 1 bulk/reconcile (scheduling class)
	inHeap   bool
	inReady  bool // in account.ready (eligible) rather than account.h (waiting)
	hidx     int
}

// readyHeap orders an account's already-eligible entries by (prio, eligible, seq).
type readyHeap []*entry

func (h readyHeap) Len() int { return len(h) }
func (h readyHeap) Less(i, j int) bool {
	if h[i].prio != h[j].prio {
		return h[i].prio < h[j].prio
	}
	if !h[i].eligible.Equal(h[j].eligible) {
		return h[i].eligible.Before(h[j].eligible)
	}
	return h[i].seq < h[j].seq
}
func (h readyHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i]; h[i].hidx = i; h[j].hidx = j }
func (h *readyHeap) Push(x any)   { e := x.(*entry); e.hidx = len(*h); *h = append(*h, e) }
func (h *readyHeap) Pop() any {
	o := *h
	n := len(o)
	e := o[n-1]
	o[n-1] = nil
	*h = o[:n-1]
	return e
}

// entryHeap orders an account's leaseable entries by eligibility.
type entryHeap []*entry

func (h entryHeap) Len() int { return len(h) }
func (h entryHeap) Less(i, j int) bool {
	if h[i].eligible.Equal(h[j].eligible) {
		return h[i].seq < h[j].seq
	}
	return h[i].eligible.Before(h[j].eligible)
}
func (h entryHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i]; h[i].hidx = i; h[j].hidx = j }
func (h *entryHeap) Push(x any)   { e := x.(*entry); e.hidx = len(*h); *h = append(*h, e) }
func (h *entryHeap) Pop() any {
	o := *h
	n := len(o)
	e := o[n-1]
	o[n-1] = nil
	*h = o[:n-1]
	return e
}

const (
	accNone = iota
	accHeap // waiting in the global heap keyed by its earliest eligibility
	accRing // in the ready ring (head believed eligible; validated lazily)
)

type account struct {
	name  string
	n     int       // entries tracked
	h     entryHeap // waiting entries by eligibility
	ready readyHeap // entries with eligible <= some past now, by priority class
	state int
	key   time.Time // key while state==accHeap
	gidx  int
}

// promote moves every entry eligible at now from the waiting heap to the ready heap (amortised
// O(log n) per entry over its lifetime; Lease never scans).
func (a *account) promote(now time.Time) {
	for len(a.h) > 0 && !a.h[0].eligible.After(now) {
		e := heap.Pop(&a.h).(*entry)
		e.inReady = true
		heap.Push(&a.ready, e)
	}
}

// accountHeap orders accounts by earliest eligible head.
type accountHeap []*account

func (h accountHeap) Len() int           { return len(h) }
func (h accountHeap) Less(i, j int) bool { return h[i].key.Before(h[j].key) }
func (h accountHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].gidx = i; h[j].gidx = j }
func (h *accountHeap) Push(x any)        { a := x.(*account); a.gidx = len(*h); *h = append(*h, a) }
func (h *accountHeap) Pop() any {
	o := *h
	n := len(o)
	a := o[n-1]
	o[n-1] = nil
	*h = o[:n-1]
	return a
}

// scheduler = per-account heaps + global heap of waiting accounts + FIFO ring of ready accounts.
// Lease cost is O(log n) per call. Not goroutine-safe (callers hold the store lock).
type scheduler struct {
	wait accountHeap
	ring []*account
	rh   int // ring head index
}

func (s *scheduler) ringPush(a *account) { a.state = accRing; s.ring = append(s.ring, a) }
func (s *scheduler) ringPop() *account {
	if s.rh >= len(s.ring) {
		return nil
	}
	a := s.ring[s.rh]
	s.ring[s.rh] = nil
	s.rh++
	if s.rh > 1024 && s.rh*2 > len(s.ring) {
		s.ring = append([]*account(nil), s.ring[s.rh:]...)
		s.rh = 0
	}
	return a
}

// reindex repositions a after its entry heap changed.
func (s *scheduler) reindex(a *account) {
	if a.state == accRing {
		return // validated lazily on pop
	}
	if len(a.h) == 0 && len(a.ready) == 0 {
		if a.state == accHeap {
			heap.Remove(&s.wait, a.gidx)
			a.state = accNone
		}
		return
	}
	if len(a.ready) > 0 {
		a.key = time.Time{} // already eligible
	} else {
		a.key = a.h[0].eligible
	}
	if a.state == accHeap {
		heap.Fix(&s.wait, a.gidx)
	} else {
		a.state = accHeap
		heap.Push(&s.wait, a)
	}
}

func (s *scheduler) add(e *entry) {
	e.inHeap = true
	heap.Push(&e.acct.h, e)
	s.reindex(e.acct)
}

func (s *scheduler) remove(e *entry) {
	if !e.inHeap {
		return
	}
	e.inHeap = false
	if e.inReady {
		e.inReady = false
		heap.Remove(&e.acct.ready, e.hidx)
	} else {
		heap.Remove(&e.acct.h, e.hidx)
	}
	s.reindex(e.acct)
}

func (s *scheduler) fix(e *entry) {
	if e.inHeap {
		if e.inReady {
			heap.Fix(&e.acct.ready, e.hidx)
		} else {
			heap.Fix(&e.acct.h, e.hidx)
		}
		s.reindex(e.acct)
	}
}

// next pops the next eligible entry round-robin; otherwise returns the wake time (zero = idle).
func (s *scheduler) next(now time.Time) (*entry, time.Time) {
	for len(s.wait) > 0 && !s.wait[0].key.After(now) {
		a := heap.Pop(&s.wait).(*account)
		s.ringPush(a)
	}
	for {
		a := s.ringPop()
		if a == nil {
			break
		}
		a.state = accNone
		a.promote(now)
		if len(a.ready) == 0 {
			s.reindex(a)
			continue
		}
		e := heap.Pop(&a.ready).(*entry)
		e.inHeap, e.inReady = false, false
		a.promote(now)
		if len(a.ready) > 0 {
			s.ringPush(a)
		} else {
			s.reindex(a)
		}
		return e, time.Time{}
	}
	if len(s.wait) > 0 {
		return nil, s.wait[0].key
	}
	return nil, time.Time{}
}
