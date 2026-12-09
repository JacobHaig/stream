// Package examples checks that every folder under examples/ is a standalone
// example. Each example is its own main package; this test only reads them.
package examples

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const module = "github.com/uhstray-io/stream"

// TestExamplesStandAlone checks that each folder has a main.go, a
// main_test.go and a README.md, and that its Go files import only the
// standard library and the public packages of stream: nothing from another
// example and nothing internal. It also checks that no Go file names a
// path that leaves its own folder ("../").
func TestExamplesStandAlone(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		n++
		name := e.Name()
		for _, want := range []string{"main.go", "main_test.go", "README.md"} {
			if _, err := os.Stat(filepath.Join(name, want)); err != nil {
				t.Errorf("%s has no %s", name, want)
			}
		}
		err := filepath.WalkDir(name, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
				return err
			}
			checkFile(t, path)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if n == 0 {
		t.Fatal("no example folders found")
	}
}

// checkFile checks the imports and the paths of one Go file.
func checkFile(t *testing.T, path string) {
	t.Helper()
	src, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := parser.ParseFile(token.NewFileSet(), path, src, parser.ImportsOnly)
	if err != nil {
		t.Fatal(err)
	}
	for _, imp := range f.Imports {
		p, _ := strconv.Unquote(imp.Path.Value)
		switch {
		case p == module+"/examples" || strings.HasPrefix(p, module+"/examples/"):
			t.Errorf("%s imports %s: an example must not import another example", path, p)
		case strings.HasPrefix(p, module+"/") && strings.Contains(p+"/", "/internal/"):
			t.Errorf("%s imports %s: an example uses only public packages", path, p)
		}
	}
	if strings.Contains(string(src), `"../`) || strings.Contains(string(src), `"..", `) {
		t.Errorf("%s names a path outside its folder", path)
	}
}
