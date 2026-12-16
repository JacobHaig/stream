// Package ui holds the embedded web dashboard: plain HTML, CSS and
// JavaScript with no build step and no external requests.
//
// The server serves FS at / and answers index.html for client routes. The
// fixtures directory holds recorded API responses; the dashboard reads them
// only when it is opened with ?fixtures=1, so it can be checked without a
// running engine.
package ui

import (
	"embed"
	"io/fs"
)

//go:embed index.html app.css css js fixtures
var files embed.FS

// FS returns the dashboard files. The root holds index.html.
func FS() fs.FS { return files }
