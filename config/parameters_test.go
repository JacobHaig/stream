package config

import (
	"strings"
	"testing"
)

const typedYAML = `secrets:
  file: secrets.env
defaults:
  parameters:
    min_amount: { type: decimal, default: "10.50" }
    region: us
    day: { type: date }
pipelines:
  - name: one
    sql: one
    parameters:
      min_amount: "12"
      day: { type: date, default: 2026-12-31 }
      token: "{{secret:api_token}}"
`

func TestTypedParameters(t *testing.T) {
	cfg, err := Parse([]byte(typedYAML))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Secrets.File != "secrets.env" {
		t.Errorf("secrets.file = %q", cfg.Secrets.File)
	}
	one, err := cfg.Effective(cfg.Pipeline("one"))
	if err != nil {
		t.Fatal(err)
	}
	// The short form keeps the type the defaults declare.
	if one.ParameterTypes["min_amount"] != TypeDecimal || one.Parameters["min_amount"] != "12" ||
		one.ParameterTypes["region"] != "" || one.ParameterTypes["day"] != TypeDate || one.Parameters["day"] != "2026-12-31" ||
		one.Parameters["token"] != "{{secret:api_token}}" {
		t.Fatalf("one: %v %v", one.Parameters, one.ParameterTypes)
	}
	if _, declared := cfg.Defaults.Parameters["day"]; declared {
		t.Error("a declaration with no default sets no value")
	}
	// A saved value is checked against the declared type.
	if _, err := cfg.Effective(cfg.Pipeline("one"), Overrides{Parameters: map[string]string{"min_amount": "ten"}}); err == nil ||
		!strings.Contains(err.Error(), "parameters.min_amount") || !strings.Contains(err.Error(), "not a decimal") {
		t.Errorf("a saved value that is not a decimal: %v", err)
	}
	// The YAML the config writes reads back the same.
	again, err := Parse(cfg.YAML())
	if err != nil {
		t.Fatalf("%v\n%s", err, cfg.YAML())
	}
	if again.Pipeline("one").ParameterTypes["day"] != TypeDate || again.Defaults.ParameterTypes["min_amount"] != TypeDecimal {
		t.Errorf("round trip: %v", again.Pipeline("one").ParameterTypes)
	}
}

func TestTypedParameterErrors(t *testing.T) {
	for _, testCase := range []struct{ yaml, want string }{
		{"defaults:\n  parameters:\n    n: { type: int, default: 1.5 }\n", "3:30: defaults.parameters.n.default"},
		{"defaults:\n  parameters:\n    n: { type: number, default: 1 }\n", "unknown parameter type \"number\""},
		{"defaults:\n  parameters:\n    n: { default: 1 }\n", "needs a type"},
		{"defaults:\n  parameters:\n    n: { type: int, value: 1 }\n", "unknown key \"value\""},
		{"defaults:\n  parameters:\n    n: { type: int, default: \"{{secret:x}}\" }\n", "only be the value of a string parameter"},
		{"defaults:\n  parameters:\n    n: { type: identifier, default: \"a; b\" }\n", "is not an identifier"},
		{"defaults:\n  parameters:\n    n: { type: bool }\npipelines:\n  - name: one\n    sql: one\n    parameters: { n: maybe }\n", "is not a bool"},
	} {
		_, err := Parse([]byte(testCase.yaml))
		if err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("%q: %v, want %q", testCase.yaml, err, testCase.want)
		}
	}
}

func TestParameterTypeCheck(t *testing.T) {
	for _, testCase := range []struct {
		kind        ParameterType
		value, want string
	}{
		{TypeInt, " +42 ", "42"},
		{TypeDecimal, "+010.50", "10.50"},
		{TypeDecimal, ".5", "0.5"},
		{TypeDecimal, "-3", "-3"},
		{TypeDouble, "1e-3", "0.001"},
		{TypeBool, "False", "false"},
		{TypeTimestamp, "2026-12-31T23:59:00Z", "2026-12-31T23:59:00Z"},
		{TypeIdentifier, "main.sales.orders", "main.sales.orders"},
		{TypeString, " keeps spaces ", " keeps spaces "},
	} {
		got, err := testCase.kind.Check(testCase.value)
		if err != nil || got != testCase.want {
			t.Errorf("%s.Check(%q) = %q, %v; want %q", testCase.kind, testCase.value, got, err, testCase.want)
		}
	}
	if name, ok := SecretReference(" {{ secret: api }} "); !ok || name != "api" {
		t.Errorf("SecretReference = %q, %v", name, ok)
	}
	if _, ok := SecretReference("{{api}}"); ok {
		t.Error("{{api}} is not a secret reference")
	}
}
