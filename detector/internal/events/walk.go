package events

import (
	"os"
	"path/filepath"
)

// walkTree lists dir recursively without following symlinks. onDir is called for every
// subdirectory BEFORE it is listed (so a watch can be installed first). onFile is called for
// every regular file (symlinks, sockets etc. are skipped).
func walkTree(dir string, onDir func(string), onFile func(string)) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range ents {
		p := filepath.Join(dir, e.Name())
		switch t := e.Type(); {
		case t.IsDir():
			if onDir != nil {
				onDir(p)
			}
			walkTree(p, onDir, onFile)
		case t.IsRegular():
			if onFile != nil {
				onFile(p)
			}
		}
	}
}

// walkSem bounds concurrent background walks so they never starve event reading.
var walkSem = make(chan struct{}, 4)

func walkAsync(f func()) {
	go func() {
		walkSem <- struct{}{}
		defer func() { <-walkSem }()
		f()
	}()
}
