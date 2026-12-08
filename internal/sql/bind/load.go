package bind

import (
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
)

// ParseFiles reads and parses .sql files. All syntax errors are reported
// together.
func ParseFiles(paths ...string) ([]*ast.File, error) {
	var out []*ast.File
	var errs []error
	for _, p := range paths {
		src, err := os.ReadFile(p)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		f, err := parser.ParseFile(p, string(src))
		if err != nil {
			errs = append(errs, err)
			continue
		}
		out = append(out, f)
	}
	return out, errors.Join(errs...)
}

// LoadDir binds every .sql file directly in dir (not in subfolders) as one
// pipeline named after the folder. Files are read in name order; tables
// may read each other across files by name.
func LoadDir(dir string, cfg *Config) (*plan.Pipeline, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, e := range entries {
		if !e.IsDir() && strings.EqualFold(filepath.Ext(e.Name()), ".sql") {
			paths = append(paths, filepath.Join(dir, e.Name()))
		}
	}
	sort.Strings(paths)
	if len(paths) == 0 {
		return nil, errors.New("bind: no .sql files in " + dir)
	}
	files, err := ParseFiles(paths...)
	if err != nil {
		return nil, err
	}
	tables, err := Files(cfg, files...)
	if err != nil {
		return nil, err
	}
	abs, _ := filepath.Abs(dir)
	return &plan.Pipeline{Name: filepath.Base(abs), Tables: tables}, nil
}
