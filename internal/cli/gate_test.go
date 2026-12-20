package cli

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

// TestValidateShowsGates proves `stream validate` binds the new rules and
// prints them: the table's definition and the Explain tree both name every
// rule, so a mistake in one is caught before any data is read.
func TestValidateShowsGates(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "pipelines", "shop", "bronze.sql"),
		"CREATE OR REFRESH STREAMING TABLE views (\n"+
			"  CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION QUARANTINE,\n"+
			"  CONSTRAINT one_per_user GATE (unique(user_id)) ON VIOLATION FAIL UPDATE,\n"+
			"  CONSTRAINT not_empty GATE (row_count() >= 1)\n"+
			") AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "landing", "a.json"), `{"user_id": 1, "page": "a"}`+"\n")
	t.Chdir(dir)

	var out bytes.Buffer
	env := &Env{Stdout: &out, Stderr: &out}
	if err := validate(t.Context(), env, dir, validateOptions{}); err != nil {
		t.Fatalf("validate: %v\n%s", err, out.String())
	}
	text := out.String()
	for _, want := range []string{
		"expect    has_user: (user_id IS NOT NULL) (on violation quarantine)",
		"gate      one_per_user: unique(user_id) (error at 1 then fail update)",
		"gate      not_empty: (row_count() >= 1) (warn at 1 then log)",
		"GATE one_per_user: unique(user_id) ERROR AT 1 THEN FAIL UPDATE",
		"not_empty: row_count() >= 1 WARN AT 1 THEN LOG",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("validate output does not contain %q:\n%s", want, text)
		}
	}
}

// TestValidateRejectsABadGate proves a mistake in a gate is reported
// before anything runs.
func TestValidateRejectsABadGate(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "pipelines", "shop", "bronze.sql"),
		"CREATE OR REFRESH STREAMING TABLE views (\n"+
			"  CONSTRAINT typo GATE (unique(usr_id)) ON VIOLATION FAIL UPDATE\n"+
			") AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "landing", "a.json"), `{"user_id": 1, "page": "a"}`+"\n")
	t.Chdir(dir)

	var out bytes.Buffer
	env := &Env{Stdout: &out, Stderr: &out}
	err := validate(t.Context(), env, dir, validateOptions{})
	if err == nil {
		t.Fatalf("validate passed, want the unknown column reported:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "usr_id") {
		t.Errorf("output does not name the column:\n%s", out.String())
	}
}
