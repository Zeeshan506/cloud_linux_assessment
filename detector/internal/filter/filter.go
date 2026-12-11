// Package filter decides which paths are relevant to the scanner (AC-06/AC-08 rules).
package filter

import (
	"path/filepath"
	"strings"
)

// Decision is the result of classifying one path.
type Decision struct {
	Relevant bool
	Why      string // short human-readable reason (for logs/tests)
}

const docRootName = "public_html"

var relevantExt = map[string]bool{
	".php": true, ".phtml": true, ".php5": true, ".phar": true, ".inc": true,
	".js": true, ".html": true, ".htm": true,
}

var excludedExt = map[string]bool{".log": true, ".tmp": true, ".swp": true}

var excludedDir = map[string]bool{
	"cache": true, "tmp": true, "sessions": true, "session": true, ".cache": true,
}

// DocRootOf returns the path prefix ending at the first "/public_html" path segment that
// is followed by more path (the document root directory), or "" if there is none.
func DocRootOf(path string) string {
	segs := strings.Split(path, "/")
	for i := 0; i < len(segs)-1; i++ {
		if segs[i] == docRootName {
			return strings.Join(segs[:i+1], "/")
		}
	}
	return ""
}

// Classify reports whether path (absolute, under root) is relevant. isExec=true means the
// file currently has an execute bit and overrides both the extension and the directory
// exclusions (it must still be inside a document root). Metadata-only checks (regular
// file, size) are the caller's job.
func Classify(root, path string, isExec bool) Decision {
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, "../") {
		return Decision{false, "outside root"}
	}
	segs := strings.Split(rel, "/")
	docIdx := -1
	for i := 0; i < len(segs)-1; i++ { // the basename cannot be the doc root
		if segs[i] == docRootName {
			docIdx = i
			break
		}
	}
	if docIdx < 0 {
		return Decision{false, "outside document root"}
	}
	if isExec {
		return Decision{true, "executable override"}
	}
	for _, d := range segs[docIdx+1 : len(segs)-1] {
		if excludedDir[strings.ToLower(d)] {
			return Decision{false, "excluded directory " + d}
		}
	}
	name := strings.ToLower(segs[len(segs)-1])
	if strings.HasSuffix(name, "~") || strings.HasPrefix(name, ".#") {
		return Decision{false, "editor backup/lock"}
	}
	ext := strings.ToLower(filepath.Ext(name))
	if excludedExt[ext] {
		return Decision{false, "excluded extension " + ext}
	}
	if strings.HasSuffix(name, ".htaccess") {
		return Decision{true, "htaccess"}
	}
	if relevantExt[ext] {
		return Decision{true, "relevant extension " + ext}
	}
	return Decision{false, "irrelevant extension"}
}
