package sqlproject

import (
	"slices"
	"strings"
	"testing"
)

func TestExpand(t *testing.T) {
	values := map[string]string{"region": "eu", "rows": "10", "pipeline.name": "shop"}
	for _, testCase := range []struct{ name, src, want string }{
		{"plain", "SELECT {{rows}}", "SELECT 10"},
		{"spaces", "SELECT {{ rows }}", "SELECT 10"},
		{"in a string", "WHERE r = '{{region}}'", "WHERE r = 'eu'"},
		{"in a quoted name", `SELECT "{{region}}_x"`, `SELECT "eu_x"`},
		{"line comment", "-- {{nowhere}}\nSELECT {{rows}}", "-- {{nowhere}}\nSELECT 10"},
		{"block comment", "/* {{nowhere}} */ SELECT 1", "/* {{nowhere}} */ SELECT 1"},
		{"dashes in a string", "SELECT '--' || '{{region}}'", "SELECT '--' || 'eu'"},
		{"escaped", `SELECT '\{{region}}'`, "SELECT '{{region}}'"},
		{"built in", "SELECT '{{pipeline.name}}'", "SELECT 'shop'"},
		{"doubled quote", "SELECT 'it''s {{region}}'", "SELECT 'it''s eu'"},
	} {
		got, err := Expand("f.sql", testCase.src, values)
		if err != nil || got != testCase.want {
			t.Errorf("%s: Expand(%q) = %q, %v; want %q", testCase.name, testCase.src, got, err, testCase.want)
		}
	}
}

func TestExpandErrors(t *testing.T) {
	for _, testCase := range []struct{ src, want string }{
		{"SELECT 1\nWHERE x = {{missing}} AND y = {{gone}}", "f.sql:2:11: parameter {{missing}} is not set"},
		{"SELECT {{rows", "f.sql:1:8: {{ has no closing }}"},
		{"SELECT {{}}", "names no parameter"},
		{"SELECT {{a b}}", "must start with a letter"},
	} {
		_, err := Expand("f.sql", testCase.src, map[string]string{})
		if err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("Expand(%q): %v, want %q", testCase.src, err, testCase.want)
		}
	}
	_, err := Expand("f.sql", "SELECT {{a}}, {{b}}", map[string]string{})
	if err == nil || !strings.Contains(err.Error(), "{{a}}") || !strings.Contains(err.Error(), "{{b}}") {
		t.Errorf("every missing parameter is reported: %v", err)
	}
}

func TestReferences(t *testing.T) {
	got := References("-- {{commented}}\nSELECT {{b}}, {{a}}, '{{b}}' FROM {{pipeline.name}}")
	if want := []string{"b", "a", "pipeline.name"}; !slices.Equal(got, want) {
		t.Errorf("References = %v, want %v", got, want)
	}
}
