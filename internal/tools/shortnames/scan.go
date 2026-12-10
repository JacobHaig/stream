package main

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"path/filepath"
	"unicode/utf8"
)

// longestShortName is the last name length the check rejects. Three
// characters is enough for a real word (row, key, sum, ctx), two is not.
const longestShortName = 2

// Kind says what a rejected name declares. It is printed with the finding so
// a reader sees why the name was caught without opening the file.
type Kind string

const (
	KindShortVar     Kind = "short variable declaration"
	KindVar          Kind = "var"
	KindConst        Kind = "const"
	KindPackageVar   Kind = "package-level var"
	KindPackageConst Kind = "package-level const"
	KindParam        Kind = "parameter"
	KindResult       Kind = "named result"
	KindReceiver     Kind = "method receiver"
	KindRangeKey     Kind = "range key"
	KindRangeValue   Kind = "range value"
	KindField        Kind = "struct field"
)

// Finding is one declaration the check rejects.
type Finding struct {
	Pos  token.Position
	Name string
	Kind Kind
}

// Report writes the finding the way an editor and a human both read it:
// file:line:col, then the name, then what it is.
func (finding Finding) Report(root string) string {
	position := finding.Pos
	if relative, err := filepath.Rel(root, position.Filename); err == nil {
		position.Filename = filepath.ToSlash(relative)
	}
	return fmt.Sprintf("%s: name %q (%s) — use a descriptive name", position, finding.Name, finding.Kind)
}

// scanner walks one file and collects what the rule rejects.
type scanner struct {
	fileSet  *token.FileSet
	info     *types.Info
	file     parsedFile
	exempt   map[*ast.Ident]bool
	topLevel map[*ast.GenDecl]bool
	findings []Finding
}

func scanFile(fileSet *token.FileSet, info *types.Info, file parsedFile) []Finding {
	scan := &scanner{
		fileSet:  fileSet,
		info:     info,
		file:     file,
		exempt:   map[*ast.Ident]bool{},
		topLevel: map[*ast.GenDecl]bool{},
	}
	for _, decl := range file.syntax.Decls {
		if general, isGeneral := decl.(*ast.GenDecl); isGeneral {
			scan.topLevel[general] = true
		}
	}
	scan.markAllowed()
	scan.collect()
	return scan.findings
}

// collect visits every node that declares a name. Type parameters, function
// names, type names, method names and import aliases are not names for
// values, so the rule leaves them alone.
func (scan *scanner) collect() {
	ast.Inspect(scan.file.syntax, func(node ast.Node) bool {
		switch declaration := node.(type) {
		case *ast.FuncDecl:
			scan.reportFields(declaration.Recv, KindReceiver)
		case *ast.FuncType:
			// Reached for every signature: declarations, literals,
			// interface methods and func-typed fields. TypeParams is
			// deliberately not visited.
			scan.reportFields(declaration.Params, KindParam)
			scan.reportFields(declaration.Results, KindResult)
		case *ast.StructType:
			scan.reportFields(declaration.Fields, KindField)
		case *ast.GenDecl:
			scan.reportValueSpecs(declaration)
		case *ast.AssignStmt:
			if declaration.Tok == token.DEFINE {
				for _, left := range declaration.Lhs {
					scan.report(identOf(left), KindShortVar)
				}
			}
		case *ast.RangeStmt:
			if declaration.Tok == token.DEFINE {
				scan.report(identOf(declaration.Key), KindRangeKey)
				scan.report(identOf(declaration.Value), KindRangeValue)
			}
		}
		return true
	})
}

func (scan *scanner) reportValueSpecs(declaration *ast.GenDecl) {
	var kind Kind
	switch {
	case declaration.Tok == token.VAR && scan.topLevel[declaration]:
		kind = KindPackageVar
	case declaration.Tok == token.VAR:
		kind = KindVar
	case declaration.Tok == token.CONST && scan.topLevel[declaration]:
		kind = KindPackageConst
	case declaration.Tok == token.CONST:
		kind = KindConst
	default:
		return
	}
	for _, spec := range declaration.Specs {
		values, areValues := spec.(*ast.ValueSpec)
		if !areValues {
			continue
		}
		for _, name := range values.Names {
			scan.report(name, kind)
		}
	}
}

func (scan *scanner) reportFields(fields *ast.FieldList, kind Kind) {
	if fields == nil {
		return
	}
	for _, field := range fields.List {
		for _, name := range field.Names {
			if kind == KindParam && scan.file.isTest && isTestingParam(name.Name, field.Type) {
				continue
			}
			scan.report(name, kind)
		}
	}
}

func (scan *scanner) report(name *ast.Ident, kind Kind) {
	if name == nil || name.Name == "_" {
		return
	}
	if utf8.RuneCountInString(name.Name) > longestShortName {
		return
	}
	if scan.exempt[name] {
		return
	}
	scan.findings = append(scan.findings, Finding{
		Pos:  scan.fileSet.Position(name.Pos()),
		Name: name.Name,
		Kind: kind,
	})
}

func identOf(expr ast.Expr) *ast.Ident {
	ident, isIdent := expr.(*ast.Ident)
	if !isIdent {
		return nil
	}
	return ident
}
