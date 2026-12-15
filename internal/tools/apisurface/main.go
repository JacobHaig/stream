// Command apisurface lists every exported identifier of this module's
// public packages: the whole promise the module makes to the people who
// import it.
//
// Before 1.0 that promise is still being shaped (ADR-0023), and shaping it
// means being able to see all of it at once. A package is public when it
// is not under internal/ and is not a main package, a test helper for this
// repo alone, or an example.
//
// Usage:
//
//	go run ./internal/tools/apisurface              every exported name, by package
//	go run ./internal/tools/apisurface -kind type   only one kind
//	go run ./internal/tools/apisurface -count       one line per package
//	go run ./internal/tools/apisurface -names-only  bare names, for diffing
//
// Each line is "package<TAB>kind<TAB>name<TAB>signature", so the output
// sorts, greps and diffs. Comparing two runs shows what a change did to
// the public surface.
//
// The exit code is 2 when the tool itself fails.
package main

import (
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// entry is one exported identifier.
type entry struct {
	pkg, kind, name, signature string
}

func main() {
	kind := flag.String("kind", "", "list only this kind: const, var, func, type, method, field")
	count := flag.Bool("count", false, "print one line per package with its totals")
	namesOnly := flag.Bool("names-only", false, "print only package and name, for diffing")
	root := flag.String("root", ".", "module root to read")
	flag.Parse()

	found, err := surface(*root)
	if err != nil {
		fmt.Fprintln(os.Stderr, "apisurface:", err)
		os.Exit(2)
	}
	if *kind != "" {
		kept := found[:0]
		for _, item := range found {
			if item.kind == *kind {
				kept = append(kept, item)
			}
		}
		found = kept
	}
	if *count {
		printCounts(found)
		return
	}
	for _, item := range found {
		if *namesOnly {
			fmt.Printf("%s\t%s\n", item.pkg, item.name)
			continue
		}
		fmt.Printf("%s\t%s\t%s\t%s\n", item.pkg, item.kind, item.name, item.signature)
	}
	fmt.Fprintf(os.Stderr, "\n%d exported names in %d public packages\n", len(found), packages(found))
}

// surface reads every public package under root and returns what each one
// exports, sorted by package and then by name.
func surface(root string) ([]entry, error) {
	var found []entry
	err := filepath.WalkDir(root, func(path string, dir fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !dir.IsDir() {
			return nil
		}
		if skipDir(root, path, dir.Name()) {
			return filepath.SkipDir
		}
		items, err := readPackage(root, path)
		if err != nil {
			return err
		}
		found = append(found, items...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(found, func(left, right int) bool {
		if found[left].pkg != found[right].pkg {
			return found[left].pkg < found[right].pkg
		}
		if found[left].name != found[right].name {
			return found[left].name < found[right].name
		}
		return found[left].kind < found[right].kind
	})
	return found, nil
}

// skipDir reports whether a folder holds no public API. internal/ is
// private by the language; the rest are this repo's own programs and
// fixtures, which no user imports.
func skipDir(root, path, name string) bool {
	if path == root {
		return false
	}
	switch name {
	case "internal", "testdata", "bench", "examples", "e2e", "cmd", "node_modules":
		return true
	}
	return strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")
}

// readPackage returns what one folder's Go files export. Test files and
// main packages are left out: neither is part of the module's API.
func readPackage(root, path string) ([]entry, error) {
	fileSet := token.NewFileSet()
	parsed, err := parser.ParseDir(fileSet, path, func(info fs.FileInfo) bool {
		return !strings.HasSuffix(info.Name(), "_test.go")
	}, 0)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	name, err := filepath.Rel(root, path)
	if err != nil {
		return nil, err
	}
	name = filepath.ToSlash(name)
	if name == "." {
		name = "stream"
	}
	var found []entry
	for _, pkg := range parsed {
		if pkg.Name == "main" {
			continue
		}
		for _, file := range pkg.Files {
			found = append(found, fileEntries(fileSet, name, file)...)
		}
	}
	return found, nil
}

// fileEntries returns what one file exports.
func fileEntries(fileSet *token.FileSet, pkg string, file *ast.File) []entry {
	var found []entry
	for _, decl := range file.Decls {
		switch node := decl.(type) {
		case *ast.FuncDecl:
			found = append(found, funcEntry(fileSet, pkg, node)...)
		case *ast.GenDecl:
			found = append(found, genEntries(fileSet, pkg, node)...)
		}
	}
	return found
}

// funcEntry returns the function or method, if it is exported. A method on
// an unexported type is not reachable from outside and is left out.
func funcEntry(fileSet *token.FileSet, pkg string, decl *ast.FuncDecl) []entry {
	if !decl.Name.IsExported() {
		return nil
	}
	if decl.Recv == nil {
		return []entry{{pkg, "func", decl.Name.Name, render(fileSet, decl.Type)}}
	}
	owner := receiverName(decl.Recv)
	if !ast.IsExported(strings.TrimPrefix(owner, "*")) {
		return nil
	}
	return []entry{{pkg, "method", strings.TrimPrefix(owner, "*") + "." + decl.Name.Name, render(fileSet, decl.Type)}}
}

// genEntries returns the exported consts, vars and types of one
// declaration, and the exported fields and methods of an exported struct
// or interface: a field is as much of the promise as a method is.
func genEntries(fileSet *token.FileSet, pkg string, decl *ast.GenDecl) []entry {
	var found []entry
	for _, spec := range decl.Specs {
		switch node := spec.(type) {
		case *ast.ValueSpec:
			kind := "var"
			if decl.Tok == token.CONST {
				kind = "const"
			}
			for _, name := range node.Names {
				if name.IsExported() {
					found = append(found, entry{pkg, kind, name.Name, render(fileSet, node.Type)})
				}
			}
		case *ast.TypeSpec:
			if !node.Name.IsExported() {
				continue
			}
			found = append(found, entry{pkg, "type", node.Name.Name, typeKind(node)})
			found = append(found, memberEntries(fileSet, pkg, node)...)
		}
	}
	return found
}

// memberEntries returns the exported fields of a struct and the methods of
// an interface.
func memberEntries(fileSet *token.FileSet, pkg string, spec *ast.TypeSpec) []entry {
	var found []entry
	switch under := spec.Type.(type) {
	case *ast.StructType:
		for _, field := range under.Fields.List {
			for _, name := range field.Names {
				if name.IsExported() {
					found = append(found, entry{pkg, "field", spec.Name.Name + "." + name.Name, render(fileSet, field.Type)})
				}
			}
		}
	case *ast.InterfaceType:
		for _, method := range under.Methods.List {
			for _, name := range method.Names {
				if name.IsExported() {
					found = append(found, entry{pkg, "method", spec.Name.Name + "." + name.Name, render(fileSet, method.Type)})
				}
			}
		}
	}
	return found
}

// typeKind says what shape a type is, so the list shows at a glance which
// names are structs a user fills in and which are interfaces they satisfy.
func typeKind(spec *ast.TypeSpec) string {
	switch spec.Type.(type) {
	case *ast.StructType:
		return "struct"
	case *ast.InterfaceType:
		return "interface"
	case *ast.FuncType:
		return "func type"
	}
	return "named"
}

// receiverName is the type a method is on, with any type parameters and
// one leading star kept.
func receiverName(recv *ast.FieldList) string {
	if len(recv.List) == 0 {
		return ""
	}
	return baseName(recv.List[0].Type)
}

func baseName(expr ast.Expr) string {
	switch node := expr.(type) {
	case *ast.StarExpr:
		return "*" + baseName(node.X)
	case *ast.IndexExpr: // a generic receiver, such as source[T]
		return baseName(node.X)
	case *ast.IndexListExpr:
		return baseName(node.X)
	case *ast.Ident:
		return node.Name
	}
	return ""
}

// render prints a declaration's type on one line.
func render(fileSet *token.FileSet, expr ast.Expr) string {
	if expr == nil {
		return ""
	}
	start := fileSet.Position(expr.Pos())
	end := fileSet.Position(expr.End())
	if start.Filename != end.Filename || start.Offset >= end.Offset {
		return ""
	}
	source, err := os.ReadFile(start.Filename)
	if err != nil || end.Offset > len(source) {
		return ""
	}
	return strings.Join(strings.Fields(string(source[start.Offset:end.Offset])), " ")
}

// printCounts prints one line per package, so a package that is larger
// than its purpose stands out.
func printCounts(found []entry) {
	totals := map[string]map[string]int{}
	for _, item := range found {
		if totals[item.pkg] == nil {
			totals[item.pkg] = map[string]int{}
		}
		totals[item.pkg][item.kind]++
		totals[item.pkg]["all"]++
	}
	names := make([]string, 0, len(totals))
	for name := range totals {
		names = append(names, name)
	}
	sort.Slice(names, func(left, right int) bool { return totals[names[left]]["all"] > totals[names[right]]["all"] })
	for _, name := range names {
		total := totals[name]
		fmt.Printf("%4d  %-22s types %-4d funcs %-4d methods %-4d fields %-4d consts %-4d vars %d\n",
			total["all"], name, total["type"], total["func"], total["method"], total["field"], total["const"], total["var"])
	}
}

func packages(found []entry) int {
	seen := map[string]bool{}
	for _, item := range found {
		seen[item.pkg] = true
	}
	return len(seen)
}
