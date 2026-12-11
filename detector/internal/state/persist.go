package state

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"cldetector/internal/model"
)

// ---------- recovery ----------

func (s *JournalStore) snapPath() string { return filepath.Join(s.dir, "snapshot") }
func (s *JournalStore) jPath(g uint64) string {
	return filepath.Join(s.dir, "journal."+strconv.FormatUint(g, 10))
}

func (s *JournalStore) recover() error {
	if b, err := os.ReadFile(s.snapPath()); err == nil {
		if lerr := s.loadSnapshot(b); lerr != nil {
			s.resetState()
			pb, perr := os.ReadFile(s.snapPath() + ".prev")
			if perr != nil || s.loadSnapshot(pb) != nil {
				return fmt.Errorf("state snapshot %s unreadable and no usable snapshot.prev: %w", s.snapPath(), lerr)
			}
			_ = os.Rename(s.snapPath(), s.snapPath()+".corrupt")
			s.degraded = fmt.Errorf("state snapshot corrupt (%v): fell back to snapshot.prev, full reconcile required", lerr)
			s.o.Logf("ERROR %v", s.degraded)
			s.fellBack = true
			s.snapSize = int64(len(pb))
		} else {
			s.snapSize = int64(len(b))
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("state snapshot: %w", err)
	}
	// drop journals of other generations (leftover of an interrupted compaction)
	ents, _ := os.ReadDir(s.dir)
	for _, de := range ents {
		n := de.Name()
		if strings.HasPrefix(n, "journal.") && n != filepath.Base(s.jPath(s.gen)) {
			_ = os.Remove(filepath.Join(s.dir, n))
		}
		if n == "snapshot.tmp" {
			_ = os.Remove(filepath.Join(s.dir, n))
		}
	}
	jp := s.jPath(s.gen)
	b, err := os.ReadFile(jp)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("state journal: %w", err)
	}
	good := int64(0)
	rest := b
	for len(rest) > 0 {
		p, r, ok := nextFrame(rest)
		if !ok {
			break // torn/corrupt tail: stop at first bad record
		}
		s.applyRecord(p)
		good += int64(len(rest) - len(r))
		rest = r
	}
	f, err := s.o.OpenFile(jp, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("state journal open: %w", err)
	}
	if int64(len(b)) != good {
		s.o.Logf("WARN state journal %s: truncating %d torn/corrupt tail bytes", jp, int64(len(b))-good)
		if err := f.Truncate(good); err != nil {
			f.Close()
			return fmt.Errorf("state journal truncate: %w", err)
		}
		_ = f.Sync()
	}
	s.f, s.goodOff, s.jbytes = f, good, good
	_ = s.o.SyncDir(s.dir)
	return nil
}

func (s *JournalStore) resetState() {
	s.entries, s.accts = map[string]*entry{}, map[string]*account{}
	s.sched, s.seq, s.nPend, s.nInfl = scheduler{}, 0, 0, 0
	s.recon, s.gen, s.fellBack = time.Time{}, 0, false
}

func (s *JournalStore) loadSnapshot(b []byte) error {
	sawEnd := false
	for len(b) > 0 {
		p, r, ok := nextFrame(b)
		if !ok {
			return fmt.Errorf("corrupt record")
		}
		b = r
		if len(p) > 0 && p[0] == recEnd {
			sawEnd = true
			break
		}
		s.applyRecord(p)
	}
	if !sawEnd {
		return fmt.Errorf("missing end marker")
	}
	return nil
}

// applyRecord replays one record into memory (no emission, no scheduling side effects beyond the heaps).
func (s *JournalStore) applyRecord(p []byte) {
	d := dec{b: p[1:]}
	switch p[0] {
	case recHead:
		s.gen = d.u()
		s.baseln = d.bl()
		if ns := d.i(); ns != 0 {
			s.recon = time.Unix(0, ns)
		}
		if len(d.b) > 0 && d.bl() {
			s.fellBack = true // snapshot written from a fallback state: reconcile still owed
		}
	case recObs:
		path := d.s()
		v := d.ver()
		reason := d.s()
		obs := d.f()
		stat := d.i()
		el := d.i()
		prio := 0
		if len(d.b) > 0 {
			prio = int(d.u())
		}
		if d.err != nil {
			return
		}
		e := s.entries[path]
		if e == nil {
			e = s.newEntry(path)
		}
		e.prio = prio
		e.known = v
		if stat > e.knownStat {
			e.knownStat = stat
		}
		s.setPend(e, true)
		e.pVer, e.pReason, e.pObs, e.eligible = v, reason, obs, time.Unix(0, el)
		s.seq++
		e.seq = s.seq
		if e.inHeap {
			s.sched.fix(e)
		} else {
			s.sched.add(e)
		}
	case recAck:
		path := d.s()
		v := d.ver()
		sent := d.i()
		if d.err != nil {
			return
		}
		if e := s.entries[path]; e != nil {
			e.hasAcked, e.acked, e.lastSent = true, v, time.Unix(0, sent)
			if e.pend && e.pVer == v {
				s.sched.remove(e)
				s.setPend(e, false)
			}
			if !e.pend {
				e.known = v
			}
		}
	case recDel:
		if e := s.entries[d.s()]; e != nil {
			s.removeEntry(e)
		}
	case recDrop:
		path := d.s()
		v := d.ver()
		if e := s.entries[path]; e != nil && e.pend && e.pVer == v && d.err == nil {
			s.sched.remove(e)
			s.setPend(e, false)
		}
	case recRecon:
		s.recon = time.Unix(0, d.i())
		s.fellBack = false
	case recEntry:
		path := d.s()
		e := s.newEntry(path)
		e.known = d.ver()
		e.knownStat = d.i()
		if e.hasAcked = d.bl(); e.hasAcked {
			e.acked = d.ver()
		}
		if ns := d.i(); ns != 0 {
			e.lastSent = time.Unix(0, ns)
		}
		if d.bl() {
			s.setPend(e, true)
			e.pVer = d.ver()
			e.pReason = d.s()
			e.pObs = d.f()
			e.eligible = time.Unix(0, d.i())
			if len(d.b) > 0 {
				e.prio = int(d.u())
			}
			s.seq++
			e.seq = s.seq
			s.sched.add(e)
		}
	}
}

// encodeSnapshot serializes the full state (mu held). In-flight work is written as pending so a
// crash returns it to the queue; a later ACK record in the new journal clears it again.
func (s *JournalStore) encodeSnapshot(gen uint64) []byte {
	var out []byte
	var w enc
	w.b = append(w.b, recHead)
	w.u(gen)
	w.bl(s.baseln || len(s.entries) > 0 || !s.recon.IsZero())
	if s.recon.IsZero() {
		w.i(0)
	} else {
		w.i(s.recon.UnixNano())
	}
	w.bl(s.fellBack)
	out = frame(out, w.b)
	for _, e := range s.entries {
		w = enc{}
		w.b = append(w.b, recEntry)
		w.s(e.path)
		w.ver(e.known)
		w.i(e.knownStat)
		w.bl(e.hasAcked)
		if e.hasAcked {
			w.ver(e.acked)
		}
		if e.lastSent.IsZero() {
			w.i(0)
		} else {
			w.i(e.lastSent.UnixNano())
		}
		switch {
		case e.pend:
			w.bl(true)
			w.ver(e.pVer)
			w.s(e.pReason)
			w.f(e.pObs)
			w.i(e.eligible.UnixNano())
			w.u(uint64(e.prio))
		case e.inflight:
			w.bl(true)
			w.ver(e.ifVer)
			w.s(e.ifReason)
			w.f(e.ifObs)
			w.i(e.lastSent.UnixNano())
			w.u(uint64(e.prio))
		default:
			w.bl(false)
		}
		out = frame(out, w.b)
	}
	return frame(out, []byte{recEnd})
}

// ---------- writer ----------

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (s *JournalStore) loop() {
	defer close(s.done)
	t := time.NewTicker(s.o.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
		case <-s.kick:
		}
		_ = s.Sync()
	}
}

// Sync flushes buffered records and fsyncs them now (and compacts when the journal is over limit).
// On failure the records stay buffered, Health reports the error and the next call retries.
func (s *JournalStore) Sync() error {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()
	return s.flushLocked(false)
}

func (s *JournalStore) flushLocked(forceCompact bool) error {
	s.mu.Lock()
	data := s.buf
	s.buf = nil
	s.mu.Unlock()
	if err := s.writeLocked(data); err != nil {
		s.mu.Lock()
		s.buf = append(data, s.buf...) // keep order, never discard
		s.mu.Unlock()
		s.setErr(err)
		return err
	}
	if forceCompact && s.goodOff == 0 && s.snapSize > 0 && !s.needsRecon() {
		s.clearErr()
		return nil
	}
	if forceCompact || s.goodOff > max64(s.o.JournalMax, s.snapSize) {
		if err := s.compactLocked(); err != nil {
			s.setErr(err)
			return err
		}
	}
	s.clearErr()
	return nil
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (s *JournalStore) writeLocked(data []byte) error {
	if s.f == nil {
		f, err := s.o.OpenFile(s.jPath(s.gen), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		s.f, s.goodOff = f, 0
		if err := s.o.SyncDir(s.dir); err != nil {
			return err
		}
	}
	if len(data) == 0 {
		return nil
	}
	// WriteAt at the last known-good offset: a failed/partial earlier attempt is simply overwritten.
	if _, err := s.f.WriteAt(data, s.goodOff); err != nil {
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	s.goodOff += int64(len(data))
	s.mu.Lock()
	s.jbytes = s.goodOff
	s.mu.Unlock()
	return nil
}

// compactLocked writes a full snapshot atomically and starts a fresh journal generation.
func (s *JournalStore) compactLocked() error {
	s.mu.Lock()
	gen := s.gen + 1
	snap := s.encodeSnapshot(gen)
	data := s.buf // already part of the snapshot; kept until the snapshot is durable
	s.buf = nil
	s.mu.Unlock()
	restore := func() {
		s.mu.Lock()
		s.buf = append(data, s.buf...)
		s.mu.Unlock()
	}
	tmp := filepath.Join(s.dir, "snapshot.tmp")
	f, err := s.o.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		restore()
		return err
	}
	_, err = f.WriteAt(snap, 0)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		_ = os.Remove(s.snapPath() + ".prev")
		_ = os.Link(s.snapPath(), s.snapPath()+".prev") // keep previous generation as fallback
		err = os.Rename(tmp, s.snapPath())
	}
	if err != nil {
		restore()
		_ = os.Remove(tmp)
		return err
	}
	// Rename succeeded: the snapshot of generation gen is authoritative from now on, so switch
	// journals regardless of whether the directory fsync below succeeds (that is a Health error,
	// not a rollback: appending to the old generation would be deleted by recovery).
	dirErr := s.o.SyncDir(s.dir)
	old := s.jPath(s.gen)
	if s.f != nil {
		_ = s.f.Close()
		s.f = nil
	}
	_ = os.Remove(old)
	s.gen, s.goodOff, s.snapSize = gen, 0, int64(len(snap))
	s.mu.Lock()
	s.jbytes = 0
	s.degraded = nil
	s.mu.Unlock()
	if err := s.writeLocked(nil); err != nil { // create the new journal
		return err
	}
	return dirErr
}

// Close flushes, writes a final snapshot, releases the directory lock. Idempotent.
func (s *JournalStore) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	close(s.stop)
	<-s.done
	s.ioMu.Lock()
	err := s.flushLocked(true)
	if s.f != nil {
		if cerr := s.f.Close(); err == nil {
			err = cerr
		}
		s.f = nil
	}
	s.ioMu.Unlock()
	if err == nil {
		s.mu.Lock()
		err = s.healthE
		s.mu.Unlock()
	}
	syscall.Flock(int(s.lock.Fd()), syscall.LOCK_UN)
	s.lock.Close()
	return err
}

// ---------- env helpers ----------

// OptionsFromEnv builds Options from DETECTOR_DEDUP_WINDOW, DETECTOR_SYNC_INTERVAL (Go durations)
// and DETECTOR_JOURNAL_MAX (bytes, optional K/M/G suffix). Invalid values fall back to defaults.
func OptionsFromEnv() Options {
	var o Options
	if v := os.Getenv("DETECTOR_DEDUP_WINDOW"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d >= 0 {
			o.DedupWindow = d
		}
	}
	if v := os.Getenv("DETECTOR_SYNC_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			o.SyncInterval = d
		}
	}
	if v := os.Getenv("DETECTOR_JOURNAL_MAX"); v != "" {
		mult := int64(1)
		switch {
		case strings.HasSuffix(v, "K"):
			mult, v = 1<<10, strings.TrimSuffix(v, "K")
		case strings.HasSuffix(v, "M"):
			mult, v = 1<<20, strings.TrimSuffix(v, "M")
		case strings.HasSuffix(v, "G"):
			mult, v = 1<<30, strings.TrimSuffix(v, "G")
		}
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			o.JournalMax = n * mult
		}
	}
	return o
}

// DefaultDir picks the state directory: DETECTOR_STATE_DIR, else /var/lib/cldetector when writable,
// else ${TMPDIR:-/tmp}/cldetector-<hash of realpath(root)>.
func DefaultDir(root string) string {
	if d := os.Getenv("DETECTOR_STATE_DIR"); d != "" {
		return d
	}
	rp, err := resolve(root)
	if err != nil {
		rp = root
	}
	h := sha256.Sum256([]byte(rp))
	sub := hex.EncodeToString(h[:6])
	const sys = "/var/lib/cldetector"
	if err := os.MkdirAll(sys, 0o700); err == nil {
		probe := filepath.Join(sys, ".w")
		if f, err := os.OpenFile(probe, os.O_CREATE|os.O_WRONLY, 0o600); err == nil {
			f.Close()
			os.Remove(probe)
			return filepath.Join(sys, sub)
		}
	}
	tmp := os.Getenv("TMPDIR")
	if tmp == "" {
		tmp = "/tmp"
	}
	return filepath.Join(tmp, "cldetector-"+sub)
}

// State dirs written by the previous build (no root file) are adopted on first open: the file is
// created for the root given then. An empty root file (crash artifact) is treated as missing.
// checkRootFile binds a state dir to one watched tree: the resolved root is persisted in
// <dir>/root on first use and a later Open for a different root is refused.
func checkRootFile(dir, root string) error {
	if root == "" {
		return nil
	}
	rp, err := resolve(root)
	if err != nil {
		rp = filepath.Clean(root)
	}
	p := filepath.Join(dir, "root")
	if b, err := os.ReadFile(p); err == nil {
		got := strings.TrimSpace(string(b))
		if got == rp {
			return nil
		}
		if got != "" {
			return fmt.Errorf("state dir %s was written for root %q, not %q: refusing to share state across trees (use a different DETECTOR_STATE_DIR, or if %q is really the same tree delete %s)", dir, got, rp, rp, p)
		}
		// empty/whitespace-only: a crash between create and data write; treat as missing.
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("state dir root file: %w", err)
	}
	tmp := p + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("state dir root file: %w", err)
	}
	if _, err := f.WriteString(rp + "\n"); err != nil {
		f.Close()
		return fmt.Errorf("state dir root file: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("state dir root file: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("state dir root file: %w", err)
	}
	if err := os.Rename(tmp, p); err != nil {
		return fmt.Errorf("state dir root file: %w", err)
	}
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
	return nil
}

var _ = model.Version{}

func (s *JournalStore) needsRecon() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fellBack
}
