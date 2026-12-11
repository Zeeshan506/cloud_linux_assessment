package events

import (
	"fmt"
	"os"
)

// Select picks the event backend. DETECTOR_BACKEND=auto (default) tries fanotify with a
// filesystem mark on root and falls back to inotify, logging the reason; "inotify" and
// "fanotify" force a backend (fanotify then fails hard instead of falling back).
func Select(root string, logf func(string, ...any)) (Backend, error) {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	mode := os.Getenv("DETECTOR_BACKEND")
	switch mode {
	case "", "auto":
		fb, err := NewFanotify(root)
		if err == nil {
			logf("backend: fanotify selected (filesystem mark on %s)", root)
			return fb, nil
		}
		logf("backend: fanotify unavailable (%v); falling back to inotify", err)
		return &Inotify{}, nil
	case "inotify":
		logf("backend: inotify selected (DETECTOR_BACKEND=inotify)")
		return &Inotify{}, nil
	case "fanotify":
		fb, err := NewFanotify(root)
		if err != nil {
			return nil, fmt.Errorf("DETECTOR_BACKEND=fanotify: %w", err)
		}
		logf("backend: fanotify selected (DETECTOR_BACKEND=fanotify)")
		return fb, nil
	}
	return nil, fmt.Errorf("unknown DETECTOR_BACKEND %q", mode)
}
