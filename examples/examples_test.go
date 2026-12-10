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
	exampleCount := 0
	for _, exampleDir := range entries {
		if !exampleDir.IsDir() {
			continue
		}
		exampleCount++
		name := exampleDir.Name()
		for _, want := range []string{"main.go", "main_test.go", "README.md"} {
			if _, err := os.Stat(filepath.Join(name, want)); err != nil {
				t.Errorf("%s has no %s", name, want)
			}
		}
		err := filepath.WalkDir(name, func(path string, entry os.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") {
				return err
			}
			checkFile(t, path)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if exampleCount == 0 {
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
	parsed, err := parser.ParseFile(token.NewFileSet(), path, src, parser.ImportsOnly)
	if err != nil {
		t.Fatal(err)
	}
	for _, imp := range parsed.Imports {
		importPath, _ := strconv.Unquote(imp.Path.Value)
		switch {
		case importPath == module+"/examples" || strings.HasPrefix(importPath, module+"/examples/"):
			t.Errorf("%s imports %s: an example must not import another example", path, importPath)
		case strings.HasPrefix(importPath, module+"/") && strings.Contains(importPath+"/", "/internal/"):
			t.Errorf("%s imports %s: an example uses only public packages", path, importPath)
		}
	}
	if strings.Contains(string(src), `"../`) || strings.Contains(string(src), `"..", `) {
		t.Errorf("%s names a path outside its folder", path)
	}
}
