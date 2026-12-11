// Package job builds scanner jobs from paths and revalidates them just before submission.
package job

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"cldetector/internal/filter"
	"cldetector/internal/model"
)

// Errors returned by Build.
var (
	ErrGone       = errors.New("job: path no longer exists")
	ErrNotRegular = errors.New("job: not a regular file")
	ErrOutside    = errors.New("job: resolves outside its document root")
	ErrReason     = errors.New("job: invalid reason")
)

// Outcome of Revalidate.
type Outcome int

const (
	Unchanged Outcome = iota // still valid as queued
	Updated                  // file changed/replaced while queued: returned job carries fresh size/mtime
	Gone                     // path vanished: drop silently
	Invalid                  // no longer a regular file or escapes the doc root: drop
)

func (o Outcome) String() string {
	return [...]string{"unchanged", "updated", "gone", "invalid"}[o]
}

// Now returns the current time as fractional unix seconds.
func Now() float64 { return float64(time.Now().UnixNano()) / 1e9 }

func mtimeOf(fi os.FileInfo) float64 { return float64(fi.ModTime().UnixNano()) / 1e9 }

// stat validates path and returns the FileInfo of the file the scanner would read.
func stat(path string) (os.FileInfo, error) {
	lfi, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrGone
		}
		return nil, err
	}
	// Containment (AC-10): the fully resolved path (symlinks in any component) must stay
	// inside the resolved document root the path claims to be in.
	if dr := filter.DocRootOf(path); dr != "" {
		rdr, err1 := filepath.EvalSymlinks(dr)
		rp, err2 := filepath.EvalSymlinks(path)
		if err2 != nil {
			if os.IsNotExist(err2) {
				return nil, ErrGone // dangling symlink or raced delete
			}
			return nil, err2
		}
		if err1 != nil || !(rp == rdr || strings.HasPrefix(rp, rdr+string(filepath.Separator))) {
			return nil, ErrOutside
		}
		if lfi.Mode()&os.ModeSymlink != 0 {
			if lfi, err = os.Stat(rp); err != nil {
				return nil, ErrGone
			}
		}
	} else if lfi.Mode()&os.ModeSymlink != 0 {
		return nil, ErrOutside
	}
	if !lfi.Mode().IsRegular() {
		return nil, ErrNotRegular
	}
	return lfi, nil
}

// Build creates a job for path. Only reasons created|modified|replaced are accepted by the
// scanner, so anything else is refused here.
func Build(path, reason string, observedAt float64) (model.Job, error) {
	j, _, err := BuildInfo(path, reason, observedAt)
	return j, err
}

// BuildInfo is Build that also returns the single FileInfo the job was built from, so callers
// derive the sent version from the same stat (no second lstat race).
func BuildInfo(path, reason string, observedAt float64) (model.Job, os.FileInfo, error) {
	switch reason {
	case model.ReasonCreated, model.ReasonModified, model.ReasonReplaced:
	default:
		return model.Job{}, nil, fmt.Errorf("%w: %q", ErrReason, reason)
	}
	fi, err := stat(path)
	if err != nil {
		return model.Job{}, nil, err
	}
	return model.Job{Path: path, Reason: reason, Size: fi.Size(), MTime: mtimeOf(fi), ObservedAt: observedAt}, fi, nil
}

// Revalidate re-checks a queued job against the filesystem.
func Revalidate(j model.Job) (model.Job, Outcome) {
	fi, err := stat(j.Path)
	switch {
	case errors.Is(err, ErrGone):
		return j, Gone
	case err != nil:
		return j, Invalid
	}
	if fi.Size() != j.Size || mtimeOf(fi) != j.MTime {
		j.Size, j.MTime = fi.Size(), mtimeOf(fi)
		return j, Updated
	}
	return j, Unchanged
}

// Prepare adapts Revalidate to scanner.Client.Prepare: keep=false drops the job.
func Prepare(j model.Job) (model.Job, bool) {
	nj, out := Revalidate(j)
	switch out {
	case Gone:
		return nj, false
	case Invalid:
		log.Printf("job: dropping %s: no longer valid", j.Path)
		return nj, false
	}
	return nj, true
}
