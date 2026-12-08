package parser_test

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/internal/sql/token"
)

var posType = reflect.TypeFor[token.Pos]()

// equalIgnoringPos reports whether two trees are equal apart from source
// positions. It returns a path to the first difference.
func equalIgnoringPos(a, b any) (bool, string) {
	return eqValue(reflect.ValueOf(a), reflect.ValueOf(b), "")
}

func eqValue(a, b reflect.Value, path string) (bool, string) {
	if a.IsValid() != b.IsValid() {
		return false, path + ": one side is nil"
	}
	if !a.IsValid() {
		return true, ""
	}
	if a.Type() != b.Type() {
		return false, fmt.Sprintf("%s: type %s vs %s", path, a.Type(), b.Type())
	}
	if a.Type() == posType {
		return true, ""
	}
	switch a.Kind() {
	case reflect.Pointer, reflect.Interface:
		if a.IsNil() || b.IsNil() {
			if a.IsNil() != b.IsNil() {
				return false, path + ": nil vs non-nil"
			}
			return true, ""
		}
		return eqValue(a.Elem(), b.Elem(), path)
	case reflect.Slice:
		if a.Len() != b.Len() {
			return false, fmt.Sprintf("%s: length %d vs %d", path, a.Len(), b.Len())
		}
		for i := range a.Len() {
			if ok, where := eqValue(a.Index(i), b.Index(i), fmt.Sprintf("%s[%d]", path, i)); !ok {
				return false, where
			}
		}
		return true, ""
	case reflect.Struct:
		for i := range a.NumField() {
			f := a.Type().Field(i)
			if ok, where := eqValue(a.Field(i), b.Field(i), path+"."+f.Name); !ok {
				return false, where
			}
		}
		return true, ""
	}
	if !a.Equal(b) {
		return false, fmt.Sprintf("%s: %v vs %v", path, a, b)
	}
	return true, ""
}

// roundTrip checks that printing f and parsing the output gives an equal
// tree, and that printing is idempotent.
func roundTrip(t testing.TB, f *ast.File) {
	t.Helper()
	printed := f.String()
	f2, err := parser.ParseFile("printed.sql", printed)
	if err != nil {
		t.Fatalf("re-parsing the printed SQL failed:\n%s\n%v", printed, err)
	}
	if ok, where := equalIgnoringPos(f.Statements, f2.Statements); !ok {
		t.Fatalf("round trip changed the tree at %s\nprinted: %s\nreprinted: %s", where, printed, f2.String())
	}
	if again := f2.String(); again != printed {
		t.Fatalf("printing is not idempotent:\n%s\n%s", printed, again)
	}
}

func mustParse(t testing.TB, src string) *ast.File {
	t.Helper()
	f, err := parser.ParseFile("test.sql", src)
	if err != nil {
		t.Fatalf("ParseFile(%q):\n%v", src, err)
	}
	return f
}

func mustQuery(t testing.TB, src string) *ast.Query {
	t.Helper()
	q, err := parser.ParseQuery("test.sql", src)
	if err != nil {
		t.Fatalf("ParseQuery(%q):\n%v", src, err)
	}
	return q
}

func mustExpr(t testing.TB, src string) ast.Expr {
	t.Helper()
	e, err := parser.ParseExpr("test.sql", src)
	if err != nil {
		t.Fatalf("ParseExpr(%q):\n%v", src, err)
	}
	return e
}
