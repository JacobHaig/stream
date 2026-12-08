package lexer_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/token"
)

// show renders tokens compactly: kind:text, with string values quoted.
func show(toks []token.Token) string {
	var parts []string
	for _, t := range toks {
		switch t.Kind {
		case token.EOF:
			parts = append(parts, "EOF")
		case token.Word:
			parts = append(parts, "W:"+t.Text)
		case token.QuotedIdent:
			parts = append(parts, fmt.Sprintf("Q:%q", t.Text))
		case token.String:
			s := fmt.Sprintf("S:%q", t.Text)
			if t.Raw {
				s = "R" + s
			}
			parts = append(parts, s)
		case token.Number:
			parts = append(parts, "N:"+t.Text)
		case token.Punct:
			parts = append(parts, "P:"+t.Text)
		}
	}
	return strings.Join(parts, " ")
}

func TestTokens(t *testing.T) {
	tests := []struct{ src, want string }{
		{"", "EOF"},
		{"SELECT a, b FROM t", "W:SELECT W:a P:, W:b W:FROM W:t EOF"},
		{"select _x1 FROM café", "W:select W:_x1 W:FROM W:café EOF"},
		{"`my col` `a``b`", `Q:"my col" Q:"a` + "`" + `b" EOF`},
		{`'it''s' "say ""hi""" ''`, `S:"it's" S:"say \"hi\"" S:"" EOF`},
		{`'a\'b' 'c\\d' 'e\nf\tg' '\u00e9' '\U0001F600' '\101' '\0' 'x\%y\_z' '\q'`,
			`S:"a'b" S:"c\\d" S:"e\nf\tg" S:"é" S:"😀" S:"A" S:"\x00" S:"x\\%y\\_z" S:"q" EOF`},
		{`r'C:\dir\n' R"a\b"`, `RS:"C:\\dir\\n" RS:"a\\b" EOF`},
		{"1 12.5 .5 1. 1e10 1.5E-3 2e+2 10L 3S 4Y 1.5D 2F 1.25BD 7bd",
			"N:1 N:12.5 N:.5 N:1. N:1e10 N:1.5E-3 N:2e+2 N:10L N:3S N:4Y N:1.5D N:2F N:1.25BD N:7bd EOF"},
		{"a+b-c*d/e%f||g", "W:a P:+ W:b P:- W:c P:* W:d P:/ W:e P:% W:f P:|| W:g EOF"},
		{"a=b==c!=d<>e<f<=g>h>=i<=>j", "W:a P:= W:b P:== W:c P:!= W:d P:<> W:e P:< W:f P:<= W:g P:> W:h P:>= W:i P:<=> W:j EOF"},
		{"x::int f(a => 1) t.* (a);", "W:x P::: W:int W:f P:( W:a P:=> N:1 P:) W:t P:. P:* P:( W:a P:) P:; EOF"},
		{"a & b | c ^ ~d [1]", "W:a P:& W:b P:| W:c P:^ P:~ W:d P:[ N:1 P:] EOF"},
		{"a -- comment\nb /* block\n /* nested */ */ c", "W:a W:b W:c EOF"},
		{"a--b", "W:a EOF"},
		{"a - -b", "W:a P:- P:- W:b EOF"},
		{"t.col", "W:t P:. W:col EOF"},
	}
	for _, tt := range tests {
		toks, err := lexer.Tokenize("t.sql", tt.src)
		if err != nil {
			t.Errorf("Tokenize(%q): %v", tt.src, err)
			continue
		}
		if got := show(toks); got != tt.want {
			t.Errorf("Tokenize(%q)\n got %s\nwant %s", tt.src, got, tt.want)
		}
	}
}

func TestPositions(t *testing.T) {
	src := "SELECT a,\n  'x\ny' AS é,\tb\n-- c\n/* d\n*/ e"
	toks, err := lexer.Tokenize("t.sql", src)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"1:1", "1:8", "1:9", "2:3", "3:4", "3:7", "3:8", "3:10", "6:4", "6:5"}
	if len(toks) != len(want) {
		t.Fatalf("got %d tokens: %s", len(toks), show(toks))
	}
	for i, tk := range toks {
		if got := tk.Pos.String(); got != want[i] {
			t.Errorf("token %d (%q) at %s, want %s", i, tk.Text, got, want[i])
		}
		if src[tk.Pos.Offset:tk.End] == "" && tk.Kind != token.EOF {
			t.Errorf("token %d has an empty span", i)
		}
	}
}

func TestErrors(t *testing.T) {
	tests := []struct{ src, want string }{
		{"SELECT 'abc", "t.sql:1:8: string is not closed: missing '"},
		{"SELECT \"abc", `t.sql:1:8: string is not closed: missing "`},
		{"SELECT `abc", "t.sql:1:8: quoted name is not closed: missing `"},
		{"SELECT ``", "t.sql:1:8: empty quoted name ``"},
		{"SELECT 1 /* x", "t.sql:1:10: comment is not closed: missing */"},
		{"SELECT 1 /* /* */", "t.sql:1:10: comment is not closed: missing */"},
		{"SELECT 1abc", `t.sql:1:8: invalid number "1abc"`},
		{"SELECT a ! b", `t.sql:1:10: unexpected character "!"`},
		{"SELECT a ? b", `t.sql:1:10: unexpected character '?'`},
		{"SELECT '\\u12'", `t.sql:1:9: invalid escape: \u needs 4 hex digits`},
		{"SELECT '\\uZZZZ'", `t.sql:1:9: invalid escape "\\uZZZZ"`},
		{"SELECT\n'a\nb", "t.sql:2:1: string is not closed: missing '"},
		{"SELECT \xff", "t.sql:1:8: invalid UTF-8 encoding"},
		{"a\nb \xff", "t.sql:2:3: invalid UTF-8 encoding"},
	}
	for _, tt := range tests {
		_, err := lexer.Tokenize("t.sql", tt.src)
		var e *token.Error
		if !errors.As(err, &e) {
			t.Errorf("Tokenize(%q): error %v is not a *token.Error", tt.src, err)
			continue
		}
		if got := e.Short(); got != tt.want {
			t.Errorf("Tokenize(%q)\n got %s\nwant %s", tt.src, got, tt.want)
		}
	}
}

func TestLongLineIsLinear(t *testing.T) {
	src := "SELECT " + strings.Repeat("a, ", 100000) + "b"
	toks, err := lexer.Tokenize("t.sql", src)
	if err != nil {
		t.Fatal(err)
	}
	last := toks[len(toks)-2]
	if last.Text != "b" || last.Pos.Col != len(src) {
		t.Fatalf("last token %q at col %d, want b at %d", last.Text, last.Pos.Col, len(src))
	}
}
