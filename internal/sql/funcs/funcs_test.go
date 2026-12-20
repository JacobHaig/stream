package funcs_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/funcs"
)

func TestCatalogCoversThePlan(t *testing.T) {
	// Plan §4.5 names these functions.
	for _, name := range []string{
		"count", "sum", "min", "max", "avg", "coalesce",
		"lower", "upper", "trim", "substring", "concat", "length",
		"date_trunc", "to_date", "to_timestamp", "current_timestamp",
		"get_json_object",
		// Forms the parser produces: extract -> date_part, trim(LEADING ...) -> ltrim.
		"date_part", "ltrim", "rtrim", "current_date",
	} {
		if _, ok := funcs.Lookup(name); !ok {
			t.Errorf("%s is missing from the catalog", name)
		}
	}
}

func TestCatalogIsWellFormed(t *testing.T) {
	all := funcs.All()
	if !slices.IsSortedFunc(all, func(a, b *funcs.Func) int { return strings.Compare(a.Name, b.Name) }) {
		t.Error("catalog is not sorted by name")
	}
	for _, f := range all {
		if f.Name != strings.ToLower(f.Name) {
			t.Errorf("%s: name is not lower case", f.Name)
		}
		if !f.Variadic && f.MinArgs > len(f.Params) {
			t.Errorf("%s: MinArgs %d > %d params", f.Name, f.MinArgs, len(f.Params))
		}
		if f.Variadic && len(f.Params) == 0 {
			t.Errorf("%s: variadic with no params", f.Name)
		}
		if f.Doc == "" || !strings.HasPrefix(f.Doc, f.Name+"(") {
			t.Errorf("%s: doc should start with the call form: %q", f.Name, f.Doc)
		}
		for _, a := range f.Aliases {
			g, ok := funcs.Lookup(a)
			if !ok || g != f {
				t.Errorf("%s: alias %s does not resolve to it", f.Name, a)
			}
		}
	}
	if f, ok := funcs.Lookup("COUNT"); !ok || f.Name != "count" {
		t.Error("Lookup is not case-insensitive")
	}
	if _, ok := funcs.Lookup("no_such_function"); ok {
		t.Error("Lookup found a missing function")
	}
}

func TestCheck(t *testing.T) {
	F, I, D, S, N := funcs.Float, funcs.Int, funcs.Decimal, funcs.String, funcs.Null
	tests := []struct {
		name string
		call funcs.Call
		want funcs.Type
		err  string
	}{
		{"count", funcs.Call{Star: true}, I, ""},
		{"count", funcs.Call{Args: []funcs.Type{S}}, I, ""},
		{"count", funcs.Call{Args: []funcs.Type{S, I}, Distinct: true}, I, ""},
		{"count", funcs.Call{}, 0, "count takes at least 1 argument, got 0"},
		{"count", funcs.Call{Star: true, Args: []funcs.Type{I}}, 0, "count(*) takes no other arguments"},
		{"sum", funcs.Call{Star: true}, 0, "sum(*) is not valid"},
		{"sum", funcs.Call{Args: []funcs.Type{I}}, I, ""},
		{"sum", funcs.Call{Args: []funcs.Type{F}}, F, ""},
		{"sum", funcs.Call{Args: []funcs.Type{D}, Distinct: true}, D, ""},
		{"sum", funcs.Call{Args: []funcs.Type{S}}, 0, "argument 1 (x) of sum must be a number, got STRING"},
		{"avg", funcs.Call{Args: []funcs.Type{I}}, F, ""},
		{"avg", funcs.Call{Args: []funcs.Type{D}}, D, ""},
		{"min", funcs.Call{Args: []funcs.Type{funcs.Timestamp}}, funcs.Timestamp, ""},
		{"max", funcs.Call{Args: []funcs.Type{S}}, S, ""},
		{"coalesce", funcs.Call{Args: []funcs.Type{N, I, F}}, F, ""},
		{"coalesce", funcs.Call{Args: []funcs.Type{N, N}}, N, ""},
		{"coalesce", funcs.Call{Args: []funcs.Type{I, S}}, 0, "arguments of coalesce have no common type: BIGINT and STRING"},
		{"nvl", funcs.Call{Args: []funcs.Type{funcs.Date, funcs.Timestamp}}, funcs.Timestamp, ""},
		{"if", funcs.Call{Args: []funcs.Type{funcs.Bool, I, D}}, D, ""},
		{"if", funcs.Call{Args: []funcs.Type{I, I, I}}, 0, "argument 1 (cond) of if must be BOOLEAN, got BIGINT"},
		{"lower", funcs.Call{Args: []funcs.Type{S}}, S, ""},
		{"lower", funcs.Call{Args: []funcs.Type{N}}, S, ""},
		{"lower", funcs.Call{Args: []funcs.Type{S, S}}, 0, "lower takes 1 argument, got 2"},
		{"substr", funcs.Call{Args: []funcs.Type{S, I}}, S, ""},
		{"substring", funcs.Call{Args: []funcs.Type{S}}, 0, "substring takes 2 to 3 arguments, got 1"},
		{"length", funcs.Call{Args: []funcs.Type{funcs.Bytes}}, I, ""},
		{"concat", funcs.Call{Args: []funcs.Type{S, I, funcs.Date}}, S, ""},
		{"date_trunc", funcs.Call{Args: []funcs.Type{S, funcs.Timestamp}}, funcs.Timestamp, ""},
		{"date_part", funcs.Call{Args: []funcs.Type{S, S}}, 0, "argument 2 (source) of date_part must be a DATE or TIMESTAMP, got STRING"},
		{"current_timestamp", funcs.Call{}, funcs.Timestamp, ""},
		{"current_timestamp", funcs.Call{Args: []funcs.Type{I}}, 0, "current_timestamp takes 0 arguments, got 1"},
		{"get_json_object", funcs.Call{Args: []funcs.Type{S, S}}, S, ""},
		{"lower", funcs.Call{Args: []funcs.Type{S}, Distinct: true}, 0, "lower does not take DISTINCT"},
		{"round", funcs.Call{Args: []funcs.Type{D, I}}, D, ""},
	}
	for _, tt := range tests {
		f, ok := funcs.Lookup(tt.name)
		if !ok {
			t.Fatalf("no %s", tt.name)
		}
		got, err := f.Check(tt.call)
		switch {
		case tt.err != "":
			if err == nil || err.Error() != tt.err {
				t.Errorf("%s%+v: error %v, want %q", tt.name, tt.call, err, tt.err)
			}
		case err != nil:
			t.Errorf("%s%+v: %v", tt.name, tt.call, err)
		case got != tt.want:
			t.Errorf("%s%+v = %v, want %v", tt.name, tt.call, got, tt.want)
		}
	}
}

func TestDeterminismAndClasses(t *testing.T) {
	for _, name := range []string{"current_timestamp", "now", "current_date"} {
		if f, _ := funcs.Lookup(name); f.Deterministic {
			t.Errorf("%s is marked deterministic", name)
		}
	}
	for _, name := range []string{"count", "sum", "min", "max", "avg", "count_if", "var_pop", "var_samp", "variance",
		"stddev_pop", "stddev_samp", "stddev", "std"} {
		if f, _ := funcs.Lookup(name); f.Class != funcs.Aggregate {
			t.Errorf("%s is not an aggregate", name)
		}
	}
	if f, _ := funcs.Lookup("lower"); f.Class != funcs.Scalar || !f.Deterministic {
		t.Error("lower should be a deterministic scalar")
	}
	if f, _ := funcs.Lookup("read_files"); f.Class != funcs.Table || !f.NamedOptions {
		t.Error("read_files should be a table function with named options")
	}
	if f, _ := funcs.Lookup("date_trunc"); !f.Params[0].Const {
		t.Error("the unit of date_trunc should be a constant")
	}
}

func TestCommon(t *testing.T) {
	tests := []struct {
		a, b funcs.Type
		want funcs.Type
		ok   bool
	}{
		{funcs.Int, funcs.Int, funcs.Int, true},
		{funcs.Null, funcs.String, funcs.String, true},
		{funcs.Date, funcs.Null, funcs.Date, true},
		{funcs.Int, funcs.Float, funcs.Float, true},
		{funcs.Decimal, funcs.Int, funcs.Decimal, true},
		{funcs.Decimal, funcs.Float, funcs.Float, true},
		{funcs.Timestamp, funcs.Date, funcs.Timestamp, true},
		{funcs.Int, funcs.String, 0, false},
		{funcs.Bool, funcs.Int, 0, false},
	}
	for _, tt := range tests {
		got, ok := funcs.Common(tt.a, tt.b)
		if ok != tt.ok || ok && got != tt.want {
			t.Errorf("Common(%v, %v) = %v, %v; want %v, %v", tt.a, tt.b, got, ok, tt.want, tt.ok)
		}
	}
}

func TestTypeSetString(t *testing.T) {
	if got := funcs.Of(funcs.String, funcs.Bytes).String(); got != "STRING or BINARY" {
		t.Errorf("got %q", got)
	}
	if !funcs.Numeric.Has(funcs.Null) || funcs.Numeric.Has(funcs.String) {
		t.Error("Has is wrong")
	}
}
