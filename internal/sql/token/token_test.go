package token_test

import (
	"testing"

	"github.com/uhstray-io/stream/internal/sql/token"
)

func TestSuggest(t *testing.T) {
	kws := []string{"FROM", "WHERE", "GROUP", "SELECT", "STREAMING"}
	tests := []struct{ word, want string }{
		{"FORM", "FROM"},    // swap
		{"form", "FROM"},    // case is ignored
		{"WEHRE", "WHERE"},  // swap
		{"WHRE", "WHERE"},   // deletion
		{"GRUOP", "GROUP"},  // swap
		{"SLECT", "SELECT"}, // deletion
		{"SELLECT", "SELECT"},
		{"STREAMNG", "STREAMING"},
		{"FROM", ""}, // exact match: nothing to suggest
		{"user", ""}, // not close
		{"fr", ""},   // too far for a short word
		{"x", ""},    // too short
		{"FRUM", "FROM"},
		{"FXYZ", ""}, // 3 edits
	}
	for _, tt := range tests {
		if got := token.Suggest(tt.word, kws...); got != tt.want {
			t.Errorf("Suggest(%q) = %q, want %q", tt.word, got, tt.want)
		}
	}
}

func TestIsReserved(t *testing.T) {
	for _, w := range []string{"select", "FROM", "Where", "join"} {
		if !token.IsReserved(w) {
			t.Errorf("IsReserved(%q) = false", w)
		}
	}
	// Words that users need as column names must not be reserved.
	for _, w := range []string{"day", "date", "keys", "flow", "stream", "comment", "seq", "op", "id", "name", "type", "views", "count", "timestamp", "semi", "anti", "first", "last"} {
		if token.IsReserved(w) {
			t.Errorf("IsReserved(%q) = true; it must stay usable as a column name", w)
		}
	}
	if len(token.ReservedWords()) == 0 {
		t.Fatal("no reserved words")
	}
}

func TestErrorFormat(t *testing.T) {
	src := "CREATE MATERIALIZED VIEW v AS\n\tSELECT a FORM t"
	e := token.NewError("silver.sql", src, token.Pos{Offset: 40, Line: 2, Col: 11}, `expected FROM, found "FORM"`, "did you mean FROM?")
	want := "silver.sql:2:11: expected FROM, found \"FORM\"\n" +
		" 2 | \tSELECT a FORM t\n" +
		"   | \t         ^\n" +
		"hint: did you mean FROM?"
	if got := e.Error(); got != want {
		t.Fatalf("Error() =\n%s\nwant\n%s", got, want)
	}
	if got, want := e.Short(), `silver.sql:2:11: expected FROM, found "FORM"`; got != want {
		t.Fatalf("Short() = %q, want %q", got, want)
	}
	// No file name and no position.
	e = &token.Error{Msg: "boom"}
	if got := e.Error(); got != "boom" {
		t.Fatalf("Error() = %q", got)
	}
}

func TestSourceLine(t *testing.T) {
	src := "a\r\nbc\nd"
	if got := token.SourceLine(src, token.Pos{Offset: 3, Line: 2, Col: 1}); got != "bc" {
		t.Fatalf("got %q", got)
	}
	if got := token.SourceLine(src, token.Pos{Offset: 1, Line: 1, Col: 2}); got != "a" {
		t.Fatalf("got %q", got)
	}
	if got := token.SourceLine(src, token.Pos{}); got != "" {
		t.Fatalf("got %q", got)
	}
}
