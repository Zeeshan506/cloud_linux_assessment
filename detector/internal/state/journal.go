package state

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"cldetector/internal/model"
)

// File is the subset of *os.File the journal writer needs (test seam for ENOSPC/EIO injection).
type File interface {
	WriteAt(p []byte, off int64) (int, error)
	Sync() error
	Truncate(size int64) error
	Close() error
}

// Options configure a JournalStore. Zero values select defaults.
type Options struct {
	DedupWindow  time.Duration // default 2s
	SyncInterval time.Duration // group-commit period, default 50ms
	JournalMax   int64         // journal bytes that trigger snapshot compaction, default 64MB
	Now          func() time.Time
	Logf         func(format string, args ...any) // rate-limited ERROR sink; default: stderr via log-less fmt
	// OpenFile opens journal/snapshot files; default os.OpenFile. Tests inject failing writers.
	OpenFile func(name string, flag int, perm os.FileMode) (File, error)
	// SyncDir fsyncs a directory; default opens and fsyncs it. Test seam.
	SyncDir func(dir string) error
}

func (o *Options) fill() {
	if o.DedupWindow <= 0 {
		o.DedupWindow = 2 * time.Second
	}
	if o.SyncInterval <= 0 {
		o.SyncInterval = 50 * time.Millisecond
	}
	if o.JournalMax <= 0 {
		o.JournalMax = 64 << 20
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logf == nil {
		o.Logf = func(f string, a ...any) { fmt.Fprintf(os.Stderr, f+"\n", a...) }
	}
	if o.SyncDir == nil {
		o.SyncDir = syncDir
	}
	if o.OpenFile == nil {
		o.OpenFile = func(n string, fl int, p os.FileMode) (File, error) { return os.OpenFile(n, fl, p) }
	}
}

// Durability notes (known limits, by design):
//   - Recovery uses CRC-stop semantics: a corrupt record in the middle of the journal (bit rot)
//     ends replay there; later records are dropped with a WARN log and the tail is truncated.
//   - After an fsync error the kernel may have dropped dirty pages, so a bare retry of fsync
//     proves nothing. The writer therefore keeps the whole unsynced buffer and, on retry, rewrites
//     it from the last known-durable offset before fsyncing again (offset advances only after
//     write+fsync both succeed).
//   - Compaction keeps the previous snapshot as snapshot.prev. If the newest snapshot is corrupt,
//     Open logs ERROR, sets a Health error and falls back to snapshot.prev with Baseline()==false
//     so the next reconcile re-submits everything (safe direction).
//
// JournalStore implements Store with an append-only journal plus snapshot compaction.
type JournalStore struct {
	o    Options
	dir  string
	root string
	lock *os.File

	mu       sync.Mutex
	entries  map[string]*entry
	accts    map[string]*account
	sched    scheduler
	seq      uint64
	buf      []byte // framed records awaiting write+fsync
	st       Stats
	nPend    int
	nInfl    int
	recon    time.Time
	baseln   bool
	closed   bool
	wakeCh   chan struct{}
	wakeOK   bool // lastWake is meaningful
	lastWk   time.Time
	healthE  error
	fellBack bool
	degraded error // snapshot fallback in effect; cleared by the next successful compaction
	errCnt   int64
	lastLog  time.Time

	// writer state, guarded by ioMu
	ioMu     sync.Mutex
	f        File
	gen      uint64
	goodOff  int64
	snapSize int64
	jbytes   int64 // mirror of goodOff for Stats (atomic-ish under mu)

	kick chan struct{}
	stop chan struct{}
	done chan struct{}
}

var _ Store = (*JournalStore)(nil)

// Open opens (creating if needed) the state directory dir for watch root root.
func Open(dir, root string, o Options) (*JournalStore, error) {
	o.fill()
	if root != "" {
		if err := checkNotInside(dir, root); err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("state dir %s: %w", dir, err)
	}
	_ = os.Chmod(dir, 0o700)
	lk, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("state dir lock: %w", err)
	}
	if err := syscall.Flock(int(lk.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lk.Close()
		return nil, fmt.Errorf("state dir %s is locked by another detector instance: %w", dir, err)
	}
	if err := checkRootFile(dir, root); err != nil {
		lk.Close()
		return nil, err
	}
	s := &JournalStore{
		o: o, dir: dir, root: filepath.Clean(root), lock: lk,
		entries: map[string]*entry{}, accts: map[string]*account{},
		wakeCh: make(chan struct{}, 1), kick: make(chan struct{}, 1),
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	if err := s.recover(); err != nil {
		lk.Close()
		return nil, err
	}
	// Only a completed reconcile counts: a first launch killed mid-walk has entries but no baseline.
	s.baseln = !s.recon.IsZero() && !s.fellBack
	s.st.Replayed = s.nPend
	go s.loop()
	return s, nil
}

// checkNotInside refuses a state directory inside the watched root (self-event recursion).
func checkNotInside(dir, root string) error {
	d, err := resolve(dir)
	if err != nil {
		return fmt.Errorf("state dir %s: %w", dir, err)
	}
	r, err := resolve(root)
	if err != nil {
		return fmt.Errorf("root %s: %w", root, err)
	}
	if d == r || strings.HasPrefix(d, r+string(filepath.Separator)) {
		return fmt.Errorf("state dir %s (resolved %s) is inside the watched root %s: refusing, state writes would generate detector events", dir, d, r)
	}
	return nil
}

// resolve makes p absolute and resolves symlinks of its longest existing prefix.
func resolve(p string) (string, error) {
	p, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	rest := ""
	cur := p
	for {
		if r, err := filepath.EvalSymlinks(cur); err == nil {
			return filepath.Join(r, rest), nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return p, nil
		}
		rest = filepath.Join(filepath.Base(cur), rest)
		cur = parent
	}
}

func (s *JournalStore) accountOf(path string) string {
	if s.root != "" && s.root != "." {
		if rel, ok := strings.CutPrefix(path, s.root+"/"); ok {
			if i := strings.IndexByte(rel, '/'); i >= 0 {
				return rel[:i]
			}
			return "."
		}
	}
	return "?"
}

func (s *JournalStore) newEntry(path string) *entry {
	name := s.accountOf(path)
	a := s.accts[name]
	if a == nil {
		a = &account{name: name}
		s.accts[name] = a
	}
	a.n++
	e := &entry{path: path, acct: a}
	s.entries[path] = e
	return e
}

func (s *JournalStore) setPend(e *entry, v bool) {
	if e.pend != v {
		e.pend = v
		if v {
			s.nPend++
		} else {
			s.nPend--
		}
	}
}

func (s *JournalStore) setInflight(e *entry, v bool) {
	if e.inflight != v {
		e.inflight = v
		if v {
			s.nInfl++
		} else {
			s.nInfl--
		}
	}
}

func (s *JournalStore) removeEntry(e *entry) {
	s.sched.remove(e)
	s.setPend(e, false)
	s.setInflight(e, false)
	delete(s.entries, e.path)
	e.acct.n--
	if e.acct.n == 0 && e.acct.state == accNone {
		delete(s.accts, e.acct.name)
	}
}

// signal wakes a waiting Lease caller when an item may now be eligible sooner than it was told.
func (s *JournalStore) signal(at time.Time) {
	if !s.wakeOK || at.Before(s.lastWk) {
		select {
		case s.wakeCh <- struct{}{}:
		default:
		}
	}
}

func (s *JournalStore) schedule(e *entry) {
	if e.pend && !e.inflight {
		if e.inHeap {
			s.sched.fix(e)
		} else {
			s.sched.add(e)
		}
		s.signal(e.eligible)
	}
}

// --- journal record emission (mu held) ---

func (s *JournalStore) emit(p []byte) {
	s.buf = frame(s.buf, p)
	if len(s.buf) > 1<<20 {
		select {
		case s.kick <- struct{}{}:
		default:
		}
	}
}

func (s *JournalStore) emitObs(e *entry) {
	var w enc
	w.b = append(w.b, recObs)
	w.s(e.path)
	w.ver(e.pVer)
	w.s(e.pReason)
	w.f(e.pObs)
	w.i(e.knownStat)
	w.i(e.eligible.UnixNano())
	w.u(uint64(e.prio)) // trailing, optional on replay (absent = 0)
	s.emit(w.b)
}

func (s *JournalStore) emitAck(path string, v model.Version, sent time.Time) {
	var w enc
	w.b = append(w.b, recAck)
	w.s(path)
	w.ver(v)
	w.i(sent.UnixNano())
	s.emit(w.b)
}

func (s *JournalStore) emitDel(path string) {
	var w enc
	w.b = append(w.b, recDel)
	w.s(path)
	s.emit(w.b)
}

func (s *JournalStore) emitDrop(path string, v model.Version) {
	var w enc
	w.b = append(w.b, recDrop)
	w.s(path)
	w.ver(v)
	s.emit(w.b)
}

// --- Store ---

func (s *JournalStore) Observe(c Change) {
	now := s.o.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	e := s.entries[c.Path]
	if e != nil {
		if c.StatAt < e.knownStat {
			return // stale (e.g. slow reconcile walk)
		}
		if c.Ver == e.known || (e.hasAcked && c.Ver == e.acked && !e.pend && !e.inflight) {
			if c.StatAt > e.knownStat {
				e.knownStat = c.StatAt
			}
			if e.pend && c.Priority < e.prio {
				e.prio = c.Priority // live sighting of an already-pending bulk item
				s.emitObs(e)
				s.schedule(e)
			}
			return
		}
	} else {
		e = s.newEntry(c.Path)
	}
	s.st.Observed++
	e.known, e.knownStat = c.Ver, c.StatAt
	if e.pend {
		s.st.Coalesced++
		e.pVer, e.pReason = c.Ver, c.Reason
		if c.ObservedAt < e.pObs {
			e.pObs = c.ObservedAt
		}
		if c.Priority < e.prio {
			e.prio = c.Priority
		}
	} else {
		s.setPend(e, true)
		e.pVer, e.pReason, e.pObs, e.attempts = c.Ver, c.Reason, c.ObservedAt, 0
		e.prio = c.Priority
		w := s.o.DedupWindow
		if !e.lastSent.IsZero() && now.Before(e.lastSent.Add(w)) {
			e.eligible = e.lastSent.Add(w)
		} else {
			e.eligible = now.Add(w)
		}
		s.seq++
		e.seq = s.seq
	}
	s.emitObs(e)
	s.schedule(e)
}

func (s *JournalStore) Deleted(path string) { s.DeletedAt(path, math.MaxInt64) }

func (s *JournalStore) DeletedAt(path string, statAt int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if e := s.entries[path]; e != nil && statAt >= e.knownStat {
		s.removeEntry(e)
		s.emitDel(path)
	}
}

func (s *JournalStore) Known(path string) (model.Version, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.entries[path]; e != nil {
		return e.known, true
	}
	return model.Version{}, false
}

func (s *JournalStore) ForEachKnown(fn func(path string, v model.Version)) {
	s.mu.Lock()
	type kv struct {
		p string
		v model.Version
	}
	all := make([]kv, 0, len(s.entries))
	for p, e := range s.entries {
		all = append(all, kv{p, e.known})
	}
	s.mu.Unlock()
	for _, x := range all {
		fn(x.p, x.v)
	}
}

func (s *JournalStore) Lease(now time.Time) (Item, bool, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, wake := s.sched.next(now)
	if e == nil {
		s.wakeOK, s.lastWk = !wake.IsZero(), wake
		return Item{}, false, wake
	}
	s.wakeOK = false
	s.setPend(e, false)
	s.setInflight(e, true)
	e.ifVer, e.ifReason, e.ifObs = e.pVer, e.pReason, e.pObs
	e.attempts++
	e.lastSent = now
	return Item{Path: e.path, Account: e.acct.name, Reason: e.ifReason, Ver: e.ifVer, ObservedAt: e.ifObs, Attempts: e.attempts}, true, time.Time{}
}

func (s *JournalStore) Ack(it Item) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries[it.Path]
	if e == nil {
		return
	}
	av := it.SentVer
	if av == (model.Version{}) {
		av = it.Ver
	}
	if !e.inflight && !(e.pend && e.pVer == av) {
		return
	}
	s.st.Acked++
	stale := e.inflight && it.Ver != e.ifVer // late ack of an older version: lease of the newer one stays
	if !stale {
		s.setInflight(e, false)
		e.attempts = 0
	}
	e.hasAcked, e.acked = true, av
	if e.pend && e.pVer == av {
		if e.inHeap {
			s.sched.remove(e)
		}
		s.setPend(e, false)
	}
	if !e.pend && !e.inflight {
		e.known = av
	}
	s.emitAck(e.path, av, e.lastSent)
	s.schedule(e) // a newer pending version becomes leaseable
}

func (s *JournalStore) Release(it Item, retryAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries[it.Path]
	if e == nil || !e.inflight || it.Ver != e.ifVer {
		return // not the lease being held: must not disturb a newer one
	}
	s.st.Released++
	s.setInflight(e, false)
	if e.pend {
		if retryAt.After(e.eligible) {
			e.eligible = retryAt
		}
	} else {
		s.setPend(e, true)
		e.pVer, e.pReason, e.pObs, e.eligible = e.ifVer, e.ifReason, e.ifObs, retryAt
		s.seq++
		e.seq = s.seq
	}
	s.emitObs(e)
	s.schedule(e)
}

func (s *JournalStore) Drop(it Item) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries[it.Path]
	if e == nil {
		return
	}
	if e.inflight && it.Ver != e.ifVer {
		return
	}
	s.st.Dropped++
	if e.inflight {
		s.setInflight(e, false)
	}
	if e.pend && e.pVer == it.Ver {
		s.sched.remove(e)
		s.setPend(e, false)
	}
	e.attempts = 0
	s.emitDrop(e.path, it.Ver)
	s.schedule(e)
}

func (s *JournalStore) Wake() <-chan struct{} { return s.wakeCh }
func (s *JournalStore) Baseline() bool        { return s.baseln }

func (s *JournalStore) MarkReconciled(at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recon = at
	s.fellBack = false
	var w enc
	w.b = append(w.b, recRecon)
	w.i(at.UnixNano())
	s.emit(w.b)
}

func (s *JournalStore) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.st
	st.Pending, st.InFlight, st.Known = s.nPend, s.nInfl, len(s.entries)
	for _, a := range s.accts {
		if a.n > 0 {
			st.Accounts++
		}
	}
	st.JournalBytes = s.jbytes + int64(len(s.buf))
	return st
}

func (s *JournalStore) Health() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.healthE != nil {
		return s.healthE
	}
	return s.degraded
}

// StorageErrors is the count of persistence failures observed (diagnostics counter).
func (s *JournalStore) StorageErrors() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.errCnt
}

func (s *JournalStore) setErr(err error) {
	now := s.o.Now()
	s.mu.Lock()
	first := s.healthE == nil
	s.healthE = fmt.Errorf("state storage: %w", err)
	s.errCnt++
	logIt := first || now.Sub(s.lastLog) >= 10*time.Second || s.lastLog.IsZero()
	if logIt {
		s.lastLog = now
	}
	n := len(s.buf)
	s.mu.Unlock()
	if logIt {
		s.o.Logf("ERROR state persistence failing (work kept in memory, retrying, %d bytes buffered): %v", n, err)
	}
}

func (s *JournalStore) clearErr() {
	s.mu.Lock()
	if s.healthE != nil {
		s.healthE = nil
		s.lastLog = time.Time{} // next failure is a transition: log immediately
		s.mu.Unlock()
		s.o.Logf("INFO state persistence recovered")
		return
	}
	s.mu.Unlock()
}

var errClosed = errors.New("store closed")
