package events

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"unsafe"

	"cldetector/internal/model"
)

// fanotify constants (not exported by package syscall).
const (
	fanCloexec    = 0x1
	fanNonblock   = 0x2
	fanUnlimitedQ = 0x10 // FAN_UNLIMITED_QUEUE
	fanReportFid  = 0x200
	fanReportDir  = 0x400
	fanReportName = 0x800

	fanMarkAdd        = 0x1
	fanMarkFilesystem = 0x100

	fanAttrib     = 0x4
	fanCloseWrite = 0x8
	fanMovedTo    = 0x80
	fanCreate     = 0x100
	fanQOverflow  = 0x4000
	fanOnDir      = 0x40000000

	fanInfoDFIDName = 2
	fanNoFD         = -1
	atFDCWD         = -100
	oPath           = 0x200000 // O_PATH (same on amd64+arm64)
)

// Fanotify marks the whole filesystem containing root (FAN_MARK_FILESYSTEM) with
// FAN_REPORT_DFID_NAME, so every create/close-write/move/attrib below the mount is
// reported with its parent directory handle and name, with no per-directory watches.
//
// FAN_UNLIMITED_QUEUE removes the kernel's ~16k event cap (a 50k-file burst otherwise
// overflows) but lets a stalled reader grow kernel memory without bound (unaccounted
// to the process on older kernels). It is therefore OPT-IN: DETECTOR_FANOTIFY_UNLIMITED=1.
type Fanotify struct {
	fd        int
	mountFd   int
	closeOnce sync.Once
}

func (*Fanotify) Name() string { return "fanotify" }

// NewFanotify initialises fanotify and marks the filesystem of root. It fails (without
// side effects) when the capability or filesystem does not support it.
func NewFanotify(root string) (*Fanotify, error) {
	flags := uintptr(fanCloexec | fanNonblock | fanReportFid | fanReportDir | fanReportName)
	if os.Getenv("DETECTOR_FANOTIFY_UNLIMITED") == "1" {
		flags |= fanUnlimitedQ
	}
	fd, _, e := syscall.Syscall(syscall.SYS_FANOTIFY_INIT, flags, uintptr(os.O_RDONLY), 0)
	if e != 0 {
		return nil, errors.New("fanotify_init: " + e.Error())
	}
	mfd, err := syscall.Open(root, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		syscall.Close(int(fd))
		return nil, err
	}
	p, _ := syscall.BytePtrFromString(root)
	mask := uint64(fanCloseWrite | fanCreate | fanMovedTo | fanAttrib | fanOnDir)
	_, _, e = syscall.Syscall6(syscall.SYS_FANOTIFY_MARK, fd, fanMarkAdd|fanMarkFilesystem,
		uintptr(mask), uintptr(atFDCWD&0xffffffff), uintptr(unsafe.Pointer(p)), 0)
	// Go on 64-bit passes dirfd as unsigned int-compatible register value; mask fits in one reg.
	if e != 0 {
		syscall.Close(int(fd))
		syscall.Close(mfd)
		return nil, errors.New("fanotify_mark(FILESYSTEM): " + e.Error())
	}
	return &Fanotify{fd: int(fd), mountFd: mfd}, nil
}

// Close releases the descriptors of a backend that was created but never run.
func (f *Fanotify) Close() { f.close() }

func (f *Fanotify) close() {
	f.closeOnce.Do(func() {
		syscall.Close(f.fd)
		syscall.Close(f.mountFd)
	})
}

// dirPath resolves a file handle (starting at handle_bytes) to a directory path.
func (f *Fanotify) dirPath(handle []byte) (string, bool) {
	hfd, _, e := syscall.Syscall(sysOpenByHandleAt, uintptr(f.mountFd),
		uintptr(unsafe.Pointer(&handle[0])), uintptr(oPath|syscall.O_DIRECTORY|syscall.O_CLOEXEC))
	if e != 0 {
		return "", false // ESTALE/ENOENT (dir gone) or not a directory: skip event
	}
	defer syscall.Close(int(hfd))
	p, err := os.Readlink("/proc/self/fd/" + itoa(int(hfd)))
	if err != nil || strings.HasSuffix(p, " (deleted)") {
		return "", false
	}
	return p, true
}

func itoa(n int) string {
	var b [20]byte
	i := len(b)
	for {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
		if n == 0 {
			break
		}
	}
	return string(b[i:])
}

func (f *Fanotify) Run(ctx context.Context, root string, out chan<- model.Event) error {
	defer f.close()
	root = filepath.Clean(root)
	canon := root
	if p, err := filepath.EvalSymlinks(root); err == nil { // handle paths are canonical
		canon = p
	}
	pl, err := newPoller(f.fd)
	if err != nil {
		return err
	}
	defer pl.close()
	buf := newBuffer()
	go buf.forward(ctx, out)
	wk := &walkers{ctx: ctx}
	defer wk.wait()

	// toRoot maps a canonical path to the caller's root spelling, or "" if outside root.
	toRoot := func(p string) string {
		if p == canon {
			return root
		}
		if strings.HasPrefix(p, canon+"/") {
			return root + p[len(canon):]
		}
		return ""
	}
	rb := make([]byte, 256*1024)
	for {
		if !pl.wait(ctx, 200) {
			return nil
		}
		for {
			n, err := syscall.Read(f.fd, rb)
			if err != nil || n <= 0 {
				break
			}
			f.parse(rb[:n], toRoot, buf, wk)
		}
	}
}

func (f *Fanotify) parse(b []byte, toRoot func(string) string, buf *buffer, wk *walkers) {
	now := nowF()
	le := binary.LittleEndian
	for off := 0; off+24 <= len(b); {
		evlen := int(le.Uint32(b[off:]))
		if evlen < 24 || off+evlen > len(b) {
			return
		}
		mlen := int(le.Uint16(b[off+6:]))
		mask := le.Uint64(b[off+8:])
		efd := int32(le.Uint32(b[off+16:]))
		ev := b[off : off+evlen]
		off += evlen
		if efd != fanNoFD && efd >= 0 {
			syscall.Close(int(efd))
		}
		if mask&fanQOverflow != 0 {
			buf.push(model.Event{Kind: model.KindOverflow, At: now})
			continue
		}
		var dir, name string
		var ok bool
		for o := mlen; o+4 <= len(ev); {
			t := ev[o]
			l := int(le.Uint16(ev[o+2:]))
			if l < 4 || o+l > len(ev) {
				break
			}
			if t == fanInfoDFIDName && l >= 4+8+8 {
				hb := int(le.Uint32(ev[o+12:]))
				if 4+8+8+hb <= l {
					handle := ev[o+12 : o+12+8+hb]
					nm := ev[o+12+8+hb : o+l]
					if i := indexNUL(nm); i >= 0 {
						nm = nm[:i]
					}
					name = string(nm)
					dir, ok = f.dirPath(append([]byte(nil), handle...))
				}
			}
			o += l
		}
		if !ok || name == "" || name == "." {
			continue // no name: link-count/self noise or unresolvable (stale) handle
		}
		p := toRoot(dir + "/" + name)
		if p == "" {
			continue
		}
		isDir := mask&fanOnDir != 0
		if isDir && mask&(fanCreate|fanMovedTo) != 0 {
			k := model.KindCreate | model.KindDir
			if mask&fanMovedTo != 0 {
				k = model.KindMovedTo | model.KindDir
			}
			buf.push(model.Event{Kind: k, Path: p, At: now})
			wk.async(func() {
				walkTree(wk.ctx, p, nil, func(fp string) {
					buf.push(model.Event{Kind: model.KindMovedTo, Path: fp, At: nowF()})
				})
			})
			continue
		}
		if isDir {
			continue
		}
		// fanotify merges events per name: one mask may carry several bits; emit one event per bit.
		for _, m := range [...]struct {
			bit  uint64
			kind model.Kind
		}{{fanCreate, model.KindCreate}, {fanCloseWrite, model.KindCloseWrite},
			{fanMovedTo, model.KindMovedTo}, {fanAttrib, model.KindAttrib}} {
			if mask&m.bit != 0 {
				buf.push(model.Event{Kind: m.kind, Path: p, At: now})
			}
		}
	}
}
