package dataflow

import (
	"path/filepath"
	"strings"
)

// TableLocation is the one rule for where a table is stored when it sets no
// Location. plan and typed both use it, and neither can import the other;
// plan.TableLocation documents it.
func TableLocation(storageURL, name string) string {
	if storageURL == "" {
		return ""
	}
	path, query, hasQuery := strings.Cut(storageURL, "?")
	if !strings.Contains(path, "://") {
		path = filepath.ToSlash(path)
	}
	path = strings.TrimRight(path, "/") + "/" + name
	if hasQuery {
		path += "?" + query
	}
	return path
}
