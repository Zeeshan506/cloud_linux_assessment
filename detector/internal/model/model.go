// Package model holds the types shared by all detector components.
package model

// Kind is a bit set classifying a normalized filesystem event. Kernel masks combine bits
// (e.g. CREATE|ISDIR), so backends OR the relevant bits and consumers test with Has.
type Kind uint32

const (
	KindCreate     Kind = 1 << iota // new name appeared (file created / hardlinked)
	KindCloseWrite                  // file closed after write
	KindMovedTo                     // name moved/renamed into a watched directory
	KindAttrib                      // attribute change (possible +x gain; also utime/atime/link count)
	KindDir                         // the affected name is a directory (combined with Create/MovedTo)
	KindOverflow                    // kernel event queue overflow; Path empty
)

// Has reports whether all bits of b are set.
func (k Kind) Has(b Kind) bool { return k&b == b }

// Event is a backend-independent, path-resolved filesystem event.
type Event struct {
	Kind Kind
	Path string  // absolute path of the affected name (hardlinks are distinct paths); never follows symlinks
	At   float64 // unix seconds when the event was observed
}

// Reason values accepted by the scanner.
const (
	ReasonCreated  = "created"
	ReasonModified = "modified"
	ReasonReplaced = "replaced"
)

// Job is one scanner submission. Field names and units follow the scanner contract.
type Job struct {
	Path       string  `json:"path"`
	Reason     string  `json:"reason"`
	Size       int64   `json:"size"`
	MTime      float64 `json:"mtime"`       // fractional unix seconds
	ObservedAt float64 `json:"observed_at"` // fractional unix seconds
}
