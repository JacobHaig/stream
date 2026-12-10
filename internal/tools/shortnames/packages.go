package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Module is the Go module the run works on: where it starts on disk and what
// import path that folder has.
type Module struct {
	Root string // absolute path of the folder holding go.mod
	Path string // the module line of go.mod, e.g. github.com/uhstray-io/stream
}

// relativeDir turns an import path back into the folder a user would type.
func relativeDir(module Module, importPath string) string {
	relative := strings.TrimPrefix(strings.TrimPrefix(importPath, module.Path), "/")
	if relative == "" {
		return "."
	}
	return relative
}

// ImportPathOf turns a folder into the import path of the package in it.
func (module Module) ImportPathOf(dir string) string {
	relative, err := filepath.Rel(module.Root, dir)
	if err != nil || relative == "." {
		return module.Path
	}
	return module.Path + "/" + filepath.ToSlash(relative)
}

// findModule walks up from dir until it finds go.mod and reads its module path.
func findModule(dir string) (Module, error) {
	for current := dir; ; {
		data, err := os.ReadFile(filepath.Join(current, "go.mod"))
		if err == nil {
			path, found := modulePathIn(string(data))
			if !found {
				return Module{}, fmt.Errorf("%s has no module line", filepath.Join(current, "go.mod"))
			}
			return Module{Root: current, Path: path}, nil
		}
		parent := filepath.Dir(current)
		if parent == current {
			return Module{}, fmt.Errorf("no go.mod at or above %s", dir)
		}
		current = parent
	}
}

func modulePathIn(goMod string) (string, bool) {
	for _, line := range strings.Split(goMod, "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "module" {
			return strings.Trim(fields[1], `"`), true
		}
	}
	return "", false
}

// Package is one folder of Go files and what the check found in it.
type Package struct {
	ImportPath string
	Dir        string
	Findings   []Finding
}

// skippedDirName reports whether the go tool would ignore a folder of this
// name when expanding a ... pattern. The rules are the go tool's own: hidden
// folders, folders the compiler ignores, testdata and vendor.
func skippedDirName(name string) bool {
	switch name {
	case "testdata", "vendor", "node_modules":
		return true
	}
	return strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")
}

// expandPatterns turns command-line patterns into folders to read. It handles
// the two forms this repo uses: a folder, and a folder with /... after it.
func expandPatterns(workDir string, patterns []string) ([]string, error) {
	seen := map[string]bool{}
	var dirs []string
	add := func(dir string) {
		if !seen[dir] {
			seen[dir] = true
			dirs = append(dirs, dir)
		}
	}
	for _, pattern := range patterns {
		recursive := strings.HasSuffix(pattern, "/...") || pattern == "..."
		base := strings.TrimSuffix(strings.TrimSuffix(pattern, "..."), "/")
		if base == "" {
			base = "."
		}
		start := base
		if !filepath.IsAbs(start) {
			start = filepath.Join(workDir, base)
		}
		if !recursive {
			if hasGoFiles(start) {
				add(start)
			}
			continue
		}
		err := filepath.WalkDir(start, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !entry.IsDir() {
				return nil
			}
			if path != start && skippedDirName(entry.Name()) {
				return filepath.SkipDir
			}
			if hasGoFiles(path) {
				add(path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(dirs)
	return dirs, nil
}

func hasGoFiles(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".go") {
			return true
		}
	}
	return false
}

// analyzePackages reads every folder and returns its findings, in folder order.
func analyzePackages(module Module, dirs []string) ([]Package, error) {
	fileSet := token.NewFileSet()
	importer := newTolerantImporter()
	packages := make([]Package, 0, len(dirs))
	for _, dir := range dirs {
		findings, err := analyzeDir(fileSet, dir, importer)
		if err != nil {
			return nil, err
		}
		packages = append(packages, Package{
			ImportPath: module.ImportPathOf(dir),
			Dir:        dir,
			Findings:   findings,
		})
	}
	return packages, nil
}

// parsedFile is one Go file, with the one fact about it the check needs
// beyond its syntax: whether it is a test, where t, b and f are allowed.
type parsedFile struct {
	path   string
	syntax *ast.File
	isTest bool
}

// analyzeDir parses every Go file of one folder, type-checks each package in
// it as far as it can, and returns what the check rejects.
//
// Type checking is best effort on purpose. Types answer exactly one question
// here: whether the key of a range is an index or a map key. When the answer
// is not available the check allows the name, so a type-check hiccup can only
// ever report less, never report something wrong.
func analyzeDir(fileSet *token.FileSet, dir string, importer types.Importer) ([]Finding, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	byPackage := map[string][]parsedFile{}
	var order []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") {
			continue
		}
		path := filepath.Join(dir, name)
		syntax, err := parser.ParseFile(fileSet, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		packageName := syntax.Name.Name
		if _, known := byPackage[packageName]; !known {
			order = append(order, packageName)
		}
		byPackage[packageName] = append(byPackage[packageName], parsedFile{
			path:   path,
			syntax: syntax,
			isTest: strings.HasSuffix(name, "_test.go"),
		})
	}
	sort.Strings(order)

	var findings []Finding
	for _, packageName := range order {
		files := byPackage[packageName]
		syntaxes := make([]*ast.File, len(files))
		for index, file := range files {
			syntaxes[index] = file.syntax
		}
		info := &types.Info{Types: map[ast.Expr]types.TypeAndValue{}}
		config := &types.Config{Importer: importer, Error: func(error) {}}
		_, _ = config.Check(packageName, fileSet, syntaxes, info)
		for _, file := range files {
			findings = append(findings, scanFile(fileSet, info, file)...)
		}
	}
	return findings, nil
}

// tolerantImporter stands in an empty package for every import. The check
// needs no cross-package facts, and an empty package keeps type checking fast
// and keeps a broken or half-written neighbour from failing the run.
type tolerantImporter struct {
	stubs map[string]*types.Package
}

func newTolerantImporter() *tolerantImporter {
	return &tolerantImporter{stubs: map[string]*types.Package{}}
}

func (importer *tolerantImporter) Import(path string) (*types.Package, error) {
	if stub, known := importer.stubs[path]; known {
		return stub, nil
	}
	stub := types.NewPackage(path, filepath.Base(path))
	stub.MarkComplete()
	importer.stubs[path] = stub
	return stub, nil
}
