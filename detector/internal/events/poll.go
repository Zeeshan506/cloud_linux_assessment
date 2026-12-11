package events

import (
	"context"
	"syscall"
)

// waitReadable blocks until fd is readable, ctx is done, or timeoutMs elapses.
// It returns false only when ctx is done.
type poller struct{ ep int }

func newPoller(fd int) (*poller, error) {
	ep, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}
	ev := syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(fd)}
	if err := syscall.EpollCtl(ep, syscall.EPOLL_CTL_ADD, fd, &ev); err != nil {
		syscall.Close(ep)
		return nil, err
	}
	return &poller{ep}, nil
}

func (p *poller) close() { syscall.Close(p.ep) }

func (p *poller) wait(ctx context.Context, timeoutMs int) bool {
	var evs [1]syscall.EpollEvent
	for {
		if ctx.Err() != nil {
			return false
		}
		_, err := syscall.EpollWait(p.ep, evs[:], timeoutMs)
		if err == syscall.EINTR {
			continue
		}
		return ctx.Err() == nil
	}
}
