package events

import (
	"context"
	"encoding/binary"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"cldetector/internal/model"
)

const inMask = syscall.IN_CLOSE_WRITE | syscall.IN_CREATE | syscall.IN_MOVED_TO |
	syscall.IN_MOVED_FROM | syscall.IN_ATTRIB

// Inotify is the portable fallback backend (one watch per directory).
type Inotify struct {
	gate <-chan struct{} // test hook: reader waits for close before reading
}

func (*Inotify) Name() string { return "inotify" }

// pendingMove is a directory subtree detached by IN_MOVED_FROM: its watches (by wd, with
// path relative to the moved dir) are kept so a matching MOVED_TO can re-attach them, or
// they are removed individually on expiry. Detaching immediately stops emission for them.
type pendingMove struct {
	path string
	at   time.Time
	wds  map[int32]string
}

type inState struct {
	fd   int
	buf  *buffer
	mu   sync.Mutex
	wd2p map[int32]string
	root string // path as given by the caller (events are reported under it)
	real string // root with symlinks resolved (what is actually watched)
	wk   *walkers
	full atomic.Bool // ENOSPC reported once
}

func (s *inState) addWatch(path string) {
	target := path
	if path == s.root {
		target = s.real // a symlinked root must be watched via its resolved path
	}
	wd, err := syscall.InotifyAddWatch(s.fd, target, inMask|syscall.IN_ONLYDIR|syscall.IN_DONT_FOLLOW)
	if err != nil {
		if err == syscall.ENOSPC && s.full.CompareAndSwap(false, true) { // watch limit: coverage incomplete, tell the consumer once
			s.buf.push(model.Event{Kind: model.KindOverflow, At: nowF()})
		}
		return
	}
	s.mu.Lock()
	s.wd2p[int32(wd)] = path
	s.mu.Unlock()
}

// detach removes old and its subtree from the wd->path map (so nothing is emitted for it)
// and returns the detached watches keyed by wd with paths relative to old.
func (s *inState) detach(old string) map[int32]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := map[int32]string{}
	for wd, p := range s.wd2p {
		if p == old || strings.HasPrefix(p, old+"/") {
			m[wd] = p[len(old):]
			delete(s.wd2p, wd)
		}
	}
	return m
}

func (s *inState) attach(newp string, m map[int32]string) {
	s.mu.Lock()
	for wd, rel := range m {
		s.wd2p[wd] = newp + rel
	}
	s.mu.Unlock()
}

// release removes exactly the given kernel watches (identity-safe: fresh watches on a
// recreated path have different wds and are untouched).
func (s *inState) release(m map[int32]string) {
	for wd := range m {
		syscall.InotifyRmWatch(s.fd, uint32(wd))
	}
}

// scanDir installs watches under dir and, when emit is set, reports every regular file as MovedTo.
func (s *inState) scanDir(dir string, emit bool) {
	s.addWatch(dir) // watch first, then list: closes the mkdir-then-write race
	walkTree(s.wk.ctx, dir, s.addWatch, func(p string) {
		if emit {
			s.buf.push(model.Event{Kind: model.KindMovedTo, Path: p, At: nowF()})
		}
	})
}

func (b *Inotify) Run(ctx context.Context, root string, out chan<- model.Event) error {
	root = filepath.Clean(root)
	fd, err := syscall.InotifyInit1(syscall.IN_CLOEXEC | syscall.IN_NONBLOCK)
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	// Events are reported under the root as given; if root is a symlink the resolved path is
	// what gets watched.
	real, err := filepath.EvalSymlinks(root)
	if err != nil {
		return err
	}
	s := &inState{fd: fd, buf: newBuffer(), wd2p: map[int32]string{}, root: root, real: real,
		wk: &walkers{ctx: ctx}}
	defer s.wk.wait() // runs before Close(fd): no walker touches a closed fd
	pl, err := newPoller(fd)
	if err != nil {
		return err
	}
	defer pl.close()
	s.scanDir(root, false)
	go s.buf.forward(ctx, out)

	if b.gate != nil {
		select {
		case <-b.gate:
		case <-ctx.Done():
			return nil
		}
	}
	pending := map[uint32]pendingMove{}
	flush := func(force bool) {
		for c, p := range pending {
			if force || time.Since(p.at) > 500*time.Millisecond {
				delete(pending, c)
				s.release(p.wds)
			}
		}
	}
	rb := make([]byte, 256*1024)
	for {
		if !pl.wait(ctx, 200) {
			return nil
		}
		for {
			n, err := syscall.Read(fd, rb)
			if err != nil || n <= 0 {
				break
			}
			s.parse(rb[:n], root, pending)
		}
		flush(false)
	}
}

func (s *inState) parse(b []byte, root string, pending map[uint32]pendingMove) {
	now := nowF()
	for off := 0; off+syscall.SizeofInotifyEvent <= len(b); {
		wd := int32(binary.LittleEndian.Uint32(b[off:]))
		mask := binary.LittleEndian.Uint32(b[off+4:])
		cookie := binary.LittleEndian.Uint32(b[off+8:])
		nlen := int(binary.LittleEndian.Uint32(b[off+12:]))
		name := ""
		if nlen > 0 {
			raw := b[off+16 : off+16+nlen]
			if i := indexNUL(raw); i >= 0 {
				raw = raw[:i]
			}
			name = string(raw)
		}
		off += syscall.SizeofInotifyEvent + nlen

		if mask&syscall.IN_Q_OVERFLOW != 0 {
			s.buf.push(model.Event{Kind: model.KindOverflow, At: now})
			// Directories created while events were lost have no watch: repair (no emit).
			s.wk.async(func() { s.scanDir(root, false) })
			continue
		}
		if mask&syscall.IN_IGNORED != 0 {
			s.mu.Lock()
			delete(s.wd2p, wd)
			s.mu.Unlock()
			continue
		}
		if name == "" {
			continue
		}
		s.mu.Lock()
		dir, ok := s.wd2p[wd]
		s.mu.Unlock()
		if !ok {
			continue
		}
		p := dir + "/" + name
		isDir := mask&syscall.IN_ISDIR != 0
		switch {
		case mask&syscall.IN_MOVED_FROM != 0:
			if isDir {
				pending[cookie] = pendingMove{p, time.Now(), s.detach(p)}
			}
		case mask&(syscall.IN_CREATE|syscall.IN_MOVED_TO) != 0 && isDir:
			k := model.KindCreate | model.KindDir
			if mask&syscall.IN_MOVED_TO != 0 {
				k = model.KindMovedTo | model.KindDir
				if old, ok := pending[cookie]; ok {
					delete(pending, cookie)
					s.attach(p, old.wds)
				}
			}
			s.buf.push(model.Event{Kind: k, Path: p, At: now})
			s.addWatch(p) // synchronous: watch before anything else is read
			s.wk.async(func() { s.scanDir(p, true) })
		case isDir:
			// attribute changes on directories are not interesting
		case mask&syscall.IN_CLOSE_WRITE != 0:
			s.buf.push(model.Event{Kind: model.KindCloseWrite, Path: p, At: now})
		case mask&syscall.IN_MOVED_TO != 0:
			s.buf.push(model.Event{Kind: model.KindMovedTo, Path: p, At: now})
		case mask&syscall.IN_CREATE != 0:
			s.buf.push(model.Event{Kind: model.KindCreate, Path: p, At: now})
		case mask&syscall.IN_ATTRIB != 0:
			s.buf.push(model.Event{Kind: model.KindAttrib, Path: p, At: now})
		}
	}
}

func indexNUL(b []byte) int {
	for i, c := range b {
		if c == 0 {
			return i
		}
	}
	return -1
}

func nowF() float64 { return float64(time.Now().UnixNano()) / 1e9 }
