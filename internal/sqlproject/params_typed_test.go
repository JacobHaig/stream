package sqlproject

import (
	"context"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/internal/secrets"
	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/token"
	"github.com/uhstray-io/stream/plan"
)

// TestExpandTyped checks the literal each type becomes, outside and inside
// quotes.
func TestExpandTyped(t *testing.T) {
	types := map[string]config.ParameterType{
		"name": config.TypeString, "count": config.TypeInt, "negative": config.TypeInt, "amount": config.TypeDecimal,
		"ratio": config.TypeDouble, "day": config.TypeDate, "moment": config.TypeTimestamp, "flag": config.TypeBool,
		"table": config.TypeIdentifier, "below": config.TypeDecimal,
	}
	values := map[string]string{
		"name": "O'Brien", "count": "+42", "negative": "-7", "amount": "10.50", "ratio": "0.25", "day": "2026-12-31",
		"moment": "2026-12-31 23:59:00", "flag": "TRUE", "table": "sales.orders", "below": "-.5",
	}
	for _, testCase := range []struct{ name, src, want string }{
		{"string", "WHERE who = {{name}}", "WHERE who = 'O''Brien'"},
		{"string in a string", "WHERE who = 'Mr {{name}}'", "WHERE who = 'Mr O''Brien'"},
		{"string in a double-quoted string", `WHERE who = "{{name}}"`, `WHERE who = "O'Brien"`},
		{"int", "LIMIT {{count}}", "LIMIT 42"},
		{"negative int after a minus", "SELECT x-{{negative}}", "SELECT x-(-7)"},
		{"decimal", "WHERE amount > {{amount}}", "WHERE amount > 10.50BD"},
		{"negative decimal", "WHERE amount > {{below}}", "WHERE amount > (-0.5BD)"},
		{"double", "SELECT {{ratio}} * x", "SELECT 0.25D * x"},
		{"date", "WHERE day = {{day}}", "WHERE day = DATE '2026-12-31'"},
		{"timestamp", "WHERE at < {{moment}}", "WHERE at < TIMESTAMP '2026-12-31 23:59:00'"},
		{"bool", "WHERE active = {{flag}}", "WHERE active = TRUE"},
		{"identifier", "SELECT * FROM {{table}}", "SELECT * FROM sales.orders"},
		{"identifier joins its neighbours", "SELECT * FROM {{table}}_raw", "SELECT * FROM sales.orders_raw"},
		{"a literal is kept apart from a word", "SELECT x{{count}}", "SELECT x 42"},
		{"a string is kept apart from an r", "SELECT r{{name}}", "SELECT r 'O''Brien'"},
		{"int in a string", "SELECT 'n={{count}}'", "SELECT 'n=42'"},
		{"in a quoted name", "SELECT `{{name}}`", "SELECT `O'Brien`"},
	} {
		expanded, err := Expand("f.sql", testCase.src, Bindings{Values: values, Types: types})
		if err != nil || expanded.SQL != testCase.want {
			t.Errorf("%s: Expand(%q) = %q, %v; want %q", testCase.name, testCase.src, expanded.SQL, err, testCase.want)
		}
	}
	expanded, err := Expand("f.sql", "SELECT {{name}}, {{amount}}", Bindings{Values: values, Types: types})
	if err != nil || expanded.Literals["name"] != "'O''Brien'" || expanded.Literals["amount"] != "10.50BD" {
		t.Errorf("Literals = %v, %v", expanded.Literals, err)
	}
}

// TestExpandRefusesValues checks that a value that does not fit its type
// is an error at the reference, and that a raw string cannot take a
// value that holds its quote.
func TestExpandRefusesValues(t *testing.T) {
	for _, testCase := range []struct {
		kind  config.ParameterType
		value string
		src   string
		want  string
	}{
		{config.TypeInt, "1 OR 1=1", "WHERE id = {{p}}", "is not an int"},
		{config.TypeInt, "1.5", "WHERE id = {{p}}", "is not an int"},
		{config.TypeDecimal, "1e5", "WHERE id = {{p}}", "is not a decimal"},
		{config.TypeDecimal, "12345678901234567890123456789012345678.9", "WHERE id = {{p}}", "more than 38 digits"},
		{config.TypeDouble, "NaN", "WHERE id = {{p}}", "is not a double"},
		{config.TypeDouble, "0x10", "WHERE id = {{p}}", "is not a double"},
		{config.TypeDate, "2026-02-30", "WHERE d = {{p}}", "is not a date"},
		{config.TypeTimestamp, "yesterday", "WHERE d = {{p}}", "is not a timestamp"},
		{config.TypeBool, "yes", "WHERE d = {{p}}", "is not a bool"},
		{config.TypeIdentifier, "orders; DROP TABLE x", "FROM {{p}}", "is not an identifier"},
		{config.TypeIdentifier, "select", "FROM {{p}}", "reserved word"},
		{config.TypeIdentifier, "a..b", "FROM {{p}}", "is not an identifier"},
		{config.TypeString, "it's", "SELECT r'{{p}}'", "raw string"},
	} {
		_, err := Expand("f.sql", testCase.src, Bindings{Values: map[string]string{"p": testCase.value},
			Types: map[string]config.ParameterType{"p": testCase.kind}})
		if err == nil || !strings.Contains(err.Error(), testCase.want) || !strings.Contains(err.Error(), "f.sql:1:") {
			t.Errorf("%s %q in %q: %v, want %q", testCase.kind, testCase.value, testCase.src, err, testCase.want)
		}
	}
}

// TestExpandStringCannotChangeTheQuery binds random text, quotes and
// backslashes included, as a string outside and inside quotes, and checks
// with the SQL lexer that each reference is one string literal with
// exactly that text.
func TestExpandStringCannotChangeTheQuery(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	alphabet := []rune(`ab'"\` + "`-/*;{} %_é\t")
	for range 2000 {
		var text strings.Builder
		for range random.IntN(12) {
			text.WriteRune(alphabet[random.IntN(len(alphabet))])
		}
		value := text.String()
		for _, src := range []string{"SELECT {{p}} FROM x", "SELECT '{{p}}' FROM x", `SELECT "{{p}}" FROM x`} {
			expanded, err := Expand("f.sql", src, Bindings{Values: map[string]string{"p": value}})
			if err != nil {
				t.Fatalf("Expand(%q) with %q: %v", src, value, err)
			}
			tokens, err := lexer.Tokenize("f.sql", expanded.SQL)
			if err != nil {
				t.Fatalf("%q with %q: %q does not lex: %v", src, value, expanded.SQL, err)
			}
			if len(tokens) != 5 || tokens[1].Kind != token.String || tokens[1].Text != value || !tokens[2].Is("FROM") {
				t.Fatalf("%q with %q gives %q: %v", src, value, expanded.SQL, tokens)
			}
		}
	}
}

// TestExpandSecrets checks that a secret is bound as a string, that the
// text to show and the literals hold <secret:name>, and that a missing or
// short secret is an error that holds no value.
func TestExpandSecrets(t *testing.T) {
	store, err := secrets.New("", []string{"STREAM_SECRET_API_KEY=s3cr3t-'value'", "STREAM_SECRET_SHORT=abc"})
	if err != nil {
		t.Fatal(err)
	}
	bindings := Bindings{Values: map[string]string{"key": "{{secret:api_key}}"}, Secrets: store}
	expanded, err := Expand("f.sql", "SELECT {{secret:API_KEY}}, '{{ secret:api_key }}', {{key}}", bindings)
	if err != nil {
		t.Fatal(err)
	}
	if want := `SELECT 's3cr3t-''value''', 's3cr3t-''value''', 's3cr3t-''value'''`; expanded.SQL != want {
		t.Errorf("SQL = %q, want %q", expanded.SQL, want)
	}
	if want := "SELECT <secret:API_KEY>, '<secret:api_key>', <secret:api_key>"; expanded.Shown != want {
		t.Errorf("Shown = %q, want %q", expanded.Shown, want)
	}
	if expanded.Literals["key"] != "<secret:api_key>" || len(expanded.Secrets) != 2 {
		t.Errorf("Literals = %v, Secrets = %v", expanded.Literals, expanded.Secrets)
	}
	if refs := SecretReferences("SELECT {{secret:a}}, {{b}}, {{secret:a}}"); len(refs) != 1 || refs[0] != "a" {
		t.Errorf("SecretReferences = %v", refs)
	}
	if refs := References("SELECT {{secret:a}}, {{b}}"); len(refs) != 1 || refs[0] != "b" {
		t.Errorf("References = %v", refs)
	}
	for src, want := range map[string]string{
		"SELECT {{secret:missing}}": "STREAM_SECRET_MISSING",
		"SELECT {{secret:short}}":   "shorter than 8",
		"SELECT {{secret:a-b}}":     "secret name",
	} {
		_, err := Expand("f.sql", src, bindings)
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "abc") {
			t.Errorf("Expand(%q): %v, want %q", src, err, want)
		}
	}
	if _, err := Expand("f.sql", "SELECT {{secret:api_key}}", Bindings{}); err == nil {
		t.Error("a secret with no store must be an error")
	}
	_, err = Expand("f.sql", "SELECT {{key}}", Bindings{Values: bindings.Values, Types: map[string]config.ParameterType{"key": config.TypeInt}, Secrets: store})
	if err == nil || !strings.Contains(err.Error(), "only be the value of a string parameter") {
		t.Errorf("a secret as an int: %v", err)
	}
}

// TestLoadMasksSecrets loads a pipeline that uses a secret and checks that
// the definition the engine stores, and a parse error on the secret's
// line, hold <secret:name> and not the value.
func TestLoadMasksSecrets(t *testing.T) {
	const value = "hunter22-token"
	store, err := secrets.New("", []string{"STREAM_SECRET_TOKEN=" + value})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write(t, filepath.Join(dir, "landing", "1.json"), "{\"x\": 5}\n")
	file := filepath.Join(dir, "shop.sql")
	write(t, file, "CREATE MATERIALIZED VIEW tokens AS SELECT x, {{secret:token}} AS token FROM read_files('"+
		filepath.ToSlash(filepath.Join(dir, "landing"))+"/', format => 'json');\n")
	project, err := Load(Options{Root: dir, Storage: filepath.Join(dir, "_lake"), Secrets: store},
		[]Spec{{Name: "shop", Files: []string{file}}})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := project.Pipelines[0]
	if !strings.Contains(pipeline.Src[0], value) || strings.Contains(pipeline.Shown[0], value) ||
		!strings.Contains(pipeline.Shown[0], "<secret:token>") || len(pipeline.Secrets) != 1 {
		t.Fatalf("Src = %q, Shown = %q, Secrets = %v", pipeline.Src[0], pipeline.Shown[0], pipeline.Secrets)
	}
	planned, err := pipeline.Plan()
	if err != nil {
		t.Fatal(err)
	}
	program, err := plan.Compile(context.Background(), planned)
	if err != nil {
		t.Fatal(err)
	}
	definition := program.Table("tokens").Definition
	if strings.Contains(definition, value) || !strings.Contains(definition, "<secret:token>") {
		t.Errorf("the stored definition is %q", definition)
	}

	write(t, file, "CREATE MATERIALIZED VIEW tokens AS SELECT {{secret:token}} AS token FROM WHERE;\n")
	_, err = Load(Options{Root: dir, Storage: filepath.Join(dir, "_lake"), Secrets: store}, []Spec{{Name: "shop", Files: []string{file}}})
	if err == nil || strings.Contains(err.Error(), value) {
		t.Errorf("a parse error on the secret's line: %v", err)
	}
}
