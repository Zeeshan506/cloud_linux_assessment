package events

import (
	"context"
	"os"
	"path/filepath"
	"sync"
)

// walkTree lists dir recursively without following symlinks. onDir is called for every
// subdirectory BEFORE it is listed (so a watch can be installed first). onFile is called for
// every regular file (symlinks, sockets etc. are skipped).
func walkTree(ctx context.Context, dir string, onDir func(string), onFile func(string)) {
	ents, err := os.ReadDir(dir)
	if err != nil || ctx.Err() != nil {
		return
	}
	for _, e := range ents {
		p := filepath.Join(dir, e.Name())
		switch t := e.Type(); {
		case t.IsDir():
			if onDir != nil {
				onDir(p)
			}
			walkTree(ctx, p, onDir, onFile)
		case t.IsRegular():
			if onFile != nil {
				onFile(p)
			}
		}
	}
}

// walkSem bounds concurrent background walks so they never starve event reading.
var walkSem = make(chan struct{}, 4)

// walkers runs background walks tied to ctx; wait() must be called before closing the fd
// the walks use.
type walkers struct {
	ctx context.Context
	wg  sync.WaitGroup
}

func (w *walkers) async(f func()) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		select {
		case walkSem <- struct{}{}:
		case <-w.ctx.Done():
			return
		}
		defer func() { <-walkSem }()
		if w.ctx.Err() == nil {
			f()
		}
	}()
}

func (w *walkers) wait() { w.wg.Wait() }
