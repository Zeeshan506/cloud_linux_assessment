package events

import (
	"context"
	"encoding/binary"
	"path/filepath"
	"strings"
	"sync"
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

type pendingMove struct {
	path string
	at   time.Time
}

type inState struct {
	fd   int
	buf  *buffer
	mu   sync.Mutex
	wd2p map[int32]string
}

func (s *inState) addWatch(path string) {
	wd, err := syscall.InotifyAddWatch(s.fd, path, inMask|syscall.IN_ONLYDIR|syscall.IN_DONT_FOLLOW)
	if err != nil {
		if err == syscall.ENOSPC { // watch limit: coverage incomplete, tell the consumer
			s.buf.push(model.Event{Kind: model.KindOverflow, At: nowF()})
		}
		return
	}
	s.mu.Lock()
	s.wd2p[int32(wd)] = path
	s.mu.Unlock()
}

// rewrite renames the watch paths of old and its subtree to new.
func (s *inState) rewrite(old, new string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for wd, p := range s.wd2p {
		if p == old || strings.HasPrefix(p, old+"/") {
			s.wd2p[wd] = new + p[len(old):]
		}
	}
}

// drop removes watches of old and its subtree (directory moved out of root).
func (s *inState) drop(old string) {
	s.mu.Lock()
	var wds []int32
	for wd, p := range s.wd2p {
		if p == old || strings.HasPrefix(p, old+"/") {
			wds = append(wds, wd)
			delete(s.wd2p, wd)
		}
	}
	s.mu.Unlock()
	for _, wd := range wds {
		syscall.InotifyRmWatch(s.fd, uint32(wd))
	}
}

// scanDir installs watches under dir and, when emit is set, reports every regular file as MovedTo.
func (s *inState) scanDir(dir string, emit bool) {
	s.addWatch(dir) // watch first, then list: closes the mkdir-then-write race
	walkTree(dir, s.addWatch, func(p string) {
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
	s := &inState{fd: fd, buf: newBuffer(), wd2p: map[int32]string{}}
	s.scanDir(root, false)
	pl, err := newPoller(fd)
	if err != nil {
		return err
	}
	defer pl.close()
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
				s.drop(p.path)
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
			walkAsync(func() { s.scanDir(root, false) })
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
				pending[cookie] = pendingMove{p, time.Now()}
			}
		case mask&(syscall.IN_CREATE|syscall.IN_MOVED_TO) != 0 && isDir:
			k := model.KindCreate | model.KindDir
			if mask&syscall.IN_MOVED_TO != 0 {
				k = model.KindMovedTo | model.KindDir
				if old, ok := pending[cookie]; ok {
					delete(pending, cookie)
					s.rewrite(old.path, p)
				}
			}
			s.buf.push(model.Event{Kind: k, Path: p, At: now})
			s.addWatch(p) // synchronous: watch before anything else is read
			walkAsync(func() { s.scanDir(p, true) })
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
