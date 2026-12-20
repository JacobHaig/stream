package secrets

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secrets.env")
	text := "# the warehouse\nwarehouse_password = from-the-file-1\napi_key=file-value-loses\n\nshort=abc\n"
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := New(path, []string{"STREAM_SECRET_API_KEY=env-value-wins", "OTHER=x", "STREAM_SECRET_=empty"})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"api_key": "env-value-wins", "API_KEY": "env-value-wins", "warehouse_password": "from-the-file-1"} {
		if got, err := store.Value(name); err != nil || got != want {
			t.Errorf("Value(%s) = %q, %v; want %q", name, got, err, want)
		}
	}
	if _, err := store.Value("missing"); !errors.Is(err, ErrNotSet) || !strings.Contains(err.Error(), "STREAM_SECRET_MISSING") {
		t.Errorf("missing: %v", err)
	}
	if _, err := store.Value("short"); err == nil || strings.Contains(err.Error(), "abc") {
		t.Errorf("short: %v", err)
	}
	if name, found := store.Match("env-value-wins"); !found || name != "api_key" {
		t.Errorf("Match = %q, %v", name, found)
	}
	got := store.Redact(`token env-value-wins, json "env-value-wins", short abc`)
	if want := `token <secret:api_key>, json "<secret:api_key>", short abc`; got != want {
		t.Errorf("Redact = %q, want %q", got, want)
	}
	if store.Empty() {
		t.Error("the store has secrets to mask")
	}
	var empty *Store
	if !empty.Empty() || empty.Redact("x") != "x" {
		t.Error("a nil store masks nothing")
	}
}

// TestRedactEscapedForms checks that a value with quotes and backslashes
// is masked as JSON, Go and SQL write it, too.
func TestRedactEscapedForms(t *testing.T) {
	const value = `pa"ss\word'99`
	store, err := New("", []string{"STREAM_SECRET_P=" + value})
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{value, `pa\"ss\\word'99`, `pa"ss\\word''99`} {
		if got := store.Redact("x " + text + " y"); got != "x <secret:p> y" {
			t.Errorf("Redact(%q) = %q", text, got)
		}
	}
}

func TestBadFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secrets.env")
	if err := os.WriteFile(path, []byte("this line is the value hunter2-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := New(path, nil)
	if err == nil || strings.Contains(err.Error(), "hunter2") || !strings.Contains(err.Error(), ":1:") {
		t.Errorf("a line with no = : %v", err)
	}
	if _, err := New(filepath.Join(t.TempDir(), "missing"), nil); err == nil {
		t.Error("a missing file is an error")
	}
}

func TestHandler(t *testing.T) {
	store, err := New("", []string{"STREAM_SECRET_TOKEN=very-secret-token"})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	logger := slog.New(store.Handler(slog.NewTextHandler(&out, nil))).With("given", "very-secret-token")
	logger.Info("failed with very-secret-token", "error", errors.New("bad very-secret-token"),
		slog.Group("request", "url", "/x?token=very-secret-token"), "count", 3)
	if strings.Contains(out.String(), "very-secret-token") || !strings.Contains(out.String(), "<secret:token>") ||
		!strings.Contains(out.String(), "count=3") {
		t.Errorf("log line: %s", out.String())
	}
}
