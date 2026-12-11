// Package model holds the types shared by all detector components.
package model

// Kind classifies a normalized filesystem event.
type Kind int

const (
	KindCreate     Kind = iota // new name appeared (file created / hardlinked)
	KindCloseWrite             // file closed after write
	KindMovedTo                // name moved/renamed into a watched directory
	KindAttrib                 // attribute change (possible +x gain)
	KindDirMovedIn             // directory moved in; contents must be enumerated
	KindDirCreate              // directory created
	KindOverflow               // kernel event queue overflow; Path empty
)

// Event is a backend-independent, path-resolved filesystem event.
type Event struct {
	Kind Kind
	Path string  // absolute path of the affected name (hardlinks are distinct paths)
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
