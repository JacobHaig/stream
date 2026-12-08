package cli

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/token"
	"github.com/uhstray-io/stream/plan"
)

// describeError returns the text of a pipeline error, once without and
// once with the source line and a caret under the position (the format of
// SQL syntax errors). A binding error starts with its position
// ("silver.sql:2:8: table page_views: ..."), printed once whatever
// wraps it. A binding error without a position (from Go code) ends with
// where its table is defined, when that is known.
func (pr *project) describeError(e error) (plain, caret string) {
	var be *plan.BindError
	if !errors.As(e, &be) {
		return e.Error(), e.Error()
	}
	msg := be.Msg
	if be.Table != "" {
		msg = "table " + be.Table + ": " + msg
	}
	if !be.Pos.IsValid() {
		if at := pr.definedAt(be.Table); at != "" {
			msg += " (table defined at " + at + ")"
		}
		return msg, msg
	}
	te := &token.Error{File: be.Pos.File, Pos: token.Pos{Line: be.Pos.Line, Col: be.Pos.Column}, Msg: msg,
		Line: pr.sourceLine(be.Pos.File, be.Pos.Line)}
	return te.Short(), te.Error()
}

// definedAt returns "file.sql:line" for a table, or "".
func (pr *project) definedAt(table string) string {
	if sp := pr.pipelineOf(table); sp != nil {
		return sp.at[table]
	}
	return ""
}

// sourceLine returns line n of a SQL file, named as in error positions
// (relative to the project folder), or "".
func (pr *project) sourceLine(file string, n int) string {
	var src string
	for _, sp := range pr.pipelines {
		for i, f := range sp.files {
			if rel(pr.root, f) == file || f == file {
				src = sp.src[i]
			}
		}
	}
	if src == "" {
		path := file
		if !filepath.IsAbs(path) {
			path = filepath.Join(pr.root, file)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return ""
		}
		src = string(b)
	}
	lines := strings.Split(src, "\n")
	if n < 1 || n > len(lines) {
		return ""
	}
	return strings.TrimRight(lines[n-1], "\r")
}

// describeErrors describes every error of an errors.Join tree.
func (pr *project) describeErrors(err error) (plain, caret []string) {
	for _, e := range unjoin(err) {
		p, c := pr.describeError(e)
		plain, caret = append(plain, p), append(caret, c)
	}
	return plain, caret
}
