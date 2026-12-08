package config

import (
	"strconv"
	"strings"
	"testing"
)

// render writes a node compactly: {k: v}, [a, b], "scalar", ~ for null.
func render(n *node) string {
	if n == nil {
		return "<nil>"
	}
	switch n.kind {
	case mapNode:
		parts := make([]string, len(n.keys))
		for i, k := range n.keys {
			parts[i] = k.value + ": " + render(n.vals[i])
		}
		return "{" + strings.Join(parts, ", ") + "}"
	case seqNode:
		parts := make([]string, len(n.items))
		for i, it := range n.items {
			parts[i] = render(it)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	}
	if n.null {
		return "~"
	}
	return strconv.Quote(n.value)
}

func TestParseYAML(t *testing.T) {
	tests := []struct {
		name, in, want string
	}{
		{"empty", "", "<nil>"},
		{"only comments", "# a\n\n  # b\n", "<nil>"},
		{"scalar document", "hello world", `"hello world"`},
		{"flat map", "a: 1\nb: two\n", `{a: "1", b: "two"}`},
		{"nested map", "a:\n    b: 1\n    c:\n        d: x\ne: y\n", `{a: {b: "1", c: {d: "x"}}, e: "y"}`},
		{"dedent several levels", "a:\n  b:\n    c: 1\nd: 2\n", `{a: {b: {c: "1"}}, d: "2"}`},
		{"seq at key indent", "a:\n- x\n- y\nb: z\n", `{a: ["x", "y"], b: "z"}`},
		{"seq indented", "a:\n  - x\n  - y\nb: z\n", `{a: ["x", "y"], b: "z"}`},
		{"seq of maps", "p:\n  - name: a\n    sql: x\n  - name: b\n    sql: [y, z]\n",
			`{p: [{name: "a", sql: "x"}, {name: "b", sql: ["y", "z"]}]}`},
		{"seq of maps wide dash", "-   a: 1\n    b: 2\n", `[{a: "1", b: "2"}]`},
		{"seq item on next line", "-\n  a: 1\n- b\n", `[{a: "1"}, "b"]`},
		{"nested seqs", "- - a\n  - b\n- c\n", `[["a", "b"], "c"]`},
		{"top seq", "- 1\n- 2\n", `["1", "2"]`},
		{"comment lines anywhere", "a:\n# x\n      # y\n  b: 1\n  # z\nc: 2\n", `{a: {b: "1"}, c: "2"}`},
		{"comments after values", "a: 1 # one\nb: \"x\" # two\nc: 'y'  #three\nd: [1, 2] # four\n",
			`{a: "1", b: "x", c: "y", d: ["1", "2"]}`},
		{"hash inside value", "url: http://x/#frag\nc: a#b\n", `{url: "http://x/#frag", c: "a#b"}`},
		{"colons in values", "address: 127.0.0.1:8081\nstorage: s3://lake/shop\n",
			`{address: "127.0.0.1:8081", storage: "s3://lake/shop"}`},
		{"empty values", "a:\nb: ~\nc: null\nd: \"\"\ne: ''\nf:\n", `{a: ~, b: ~, c: ~, d: "", e: "", f: ~}`},
		{"empty value then dedent", "a:\n  b:\nc: 1\n", `{a: {b: ~}, c: "1"}`},
		{"empty seq items", "- \n-\n- x\n", `[~, ~, "x"]`},
		{"trailing spaces", "a: 1   \nb:   \n", `{a: "1", b: ~}`},
		{"single quotes", `a: 'it''s # not a comment'`, `{a: "it's # not a comment"}`},
		{"double quote escapes", `a: "tab\there \"q\" \\ \u00e9 \ud83d\ude00 \x41"`, `{a: "tab\there \"q\" \\ é 😀 A"}`},
		{"quoted keys", "\"a b\": 1\n'c:d': 2\n", `{a b: "1", c:d: "2"}`},
		{"key with spaces", "my key: v\n", `{my key: "v"}`},
		{"quoted value keeps null text", "a: \"null\"\n", `{a: "null"}`},
		{"flow map", "t: { every: 30s }\n", `{t: {every: "30s"}}`},
		{"flow nested", "a: [1, [2, 3], {b: c, d: [e]}, \"x, y\"]\n", `{a: ["1", ["2", "3"], {b: "c", d: ["e"]}, "x, y"]}`},
		{"flow trailing comma and empty", "a: [1, 2,]\nb: []\nc: {}\n", `{a: ["1", "2"], b: [], c: {}}`},
		{"flow empty value", "a: {b: , c: 1}\n", `{a: {b: ~, c: "1"}}`},
		{"flow multi-line with comments", "a: [\n  1,  # one\n  2\n]\nb: 3\n", `{a: ["1", "2"], b: "3"}`},
		{"flow colon in value", "a: {address: 127.0.0.1:8081, u: s3://x}\n", `{a: {address: "127.0.0.1:8081", u: "s3://x"}}`},
		{"json", "{\n  \"name\": \"shop\",\n  \"pipelines\": [{\"name\": \"a\", \"sql\": [\"x\"]}],\n  \"server\": {\"metrics\":true}\n}\n",
			`{name: "shop", pipelines: [{name: "a", sql: ["x"]}], server: {metrics: "true"}}`},
		{"literal", "a: |\n  line 1\n    indented\n\n  line 3\nb: 2\n", `{a: "line 1\n  indented\n\nline 3\n", b: "2"}`},
		{"literal strip", "a: |-\n  x\n  y\n\n", `{a: "x\ny"}`},
		{"literal keep", "a: |+\n  x\n\n\nb: 1\n", `{a: "x\n\n\n", b: "1"}`},
		{"literal with comment-like line", "a: |\n  # not a comment\nb: 1\n", `{a: "# not a comment\n", b: "1"}`},
		{"literal explicit indent", "a: |2\n    x\n  y\n", `{a: "  x\ny\n"}`},
		{"literal in seq", "- |\n  x\n- y\n", `["x\n", "y"]`},
		{"literal empty", "a: |\nb: 1\n", `{a: "", b: "1"}`},
		{"folded", "a: >\n  one\n  two\n\n  three\n    more\n  four\n", `{a: "one two\nthree\n  more\nfour\n"}`},
		{"folded strip", "a: >-\n  one\n  two\n", `{a: "one two"}`},
		{"document start", "# c\n---\na: 1\n", `{a: "1"}`},
		{"document start comment", "--- # c\na: 1\n", `{a: "1"}`},
		{"bom and crlf", "\ufeffa: 1\r\nb:\r\n  - x\r\n", `{a: "1", b: ["x"]}`},
		{"dash value", "a: -1\nb: -x\n", `{a: "-1", b: "-x"}`},
		{"tabs after content", "a:\t1\n", `{a: "1"}`},
		{"env in flow", "a: { every: ${INTERVAL}, b: [${X:-1}, y] }\n", `{a: {every: "${INTERVAL}", b: ["${X:-1}", "y"]}}`},
		{"unicode", "名前: ✓\n", `{名前: "✓"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := parseYAML([]byte(tt.in))
			if err != nil {
				t.Fatalf("parse %q: %v", tt.in, err)
			}
			if got := render(n); got != tt.want {
				t.Errorf("parse %q\n got %s\nwant %s", tt.in, got, tt.want)
			}
		})
	}
}

func TestParseYAMLErrors(t *testing.T) {
	tests := []struct {
		name, in, want string
	}{
		{"tab indent", "a:\n\tb: 1\n", "2:1: tabs are not allowed in indentation; use spaces"},
		{"anchor", "a: &x 1\n", "1:4: anchors (&) are not supported; if this is text, put it in quotes"},
		{"alias", "a: *x\n", "1:4: aliases (*) are not supported; if this is text, put it in quotes"},
		{"unquoted cron", "cron: */5 * * * *\n", "1:7: aliases (*) are not supported; if this is text, put it in quotes"},
		{"tag", "a: !!str 1\n", "1:4: tags (!) are not supported; if this is text, put it in quotes"},
		{"tag in flow", "a: [!x 1]\n", "1:5: tags (!) are not supported; if this is text, put it in quotes"},
		{"complex key", "? a\n", "1:1: complex keys (?) are not supported"},
		{"two documents", "a: 1\n---\nb: 2\n", "2:1: more than one document (---) is not supported"},
		{"document end", "a: 1\n...\n", "2:1: the document end marker (...) is not supported"},
		{"directive", "%YAML 1.2\n---\na: 1\n", "1:1: directives (%YAML, %TAG) are not supported"},
		{"value on ---", "--- a\n", "1:5: a value on the --- line is not supported; start it on the next line"},
		{"duplicate key", "a: 1\nb: 2\na: 3\n", "3:1: duplicate key \"a\" (first at line 1)"},
		{"duplicate flow key", "x: {a: 1, a: 2}\n", "1:11: duplicate key \"a\" (first at line 1)"},
		{"unterminated", "a: \"abc\n", "1:4: unterminated string; quoted strings must end on the same line (use | or > for text over several lines)"},
		{"bad escape", `a: "\q"`, "1:5: unknown escape sequence \\q"},
		{"short hex", `a: "\u12"`, "1:5: escape \\u needs 4 hex digits"},
		{"indented key", "a: 1\n  b: 2\n", "2:3: this key is indented more than the key before it"},
		{"multi-line plain", "a: one\n   two\n", "2:4: unexpected indentation (a value that goes on over several lines needs | or >)"},
		{"bad dedent", "a:\n    b: 1\n  c: 2\n", "3:3: this key is indented more than the key before it"},
		{"bad top dedent", "  a: 1\nb: 2\n", "2:1: unexpected text; check the indentation of this line"},
		{"nested key on one line", "a: b: c\n", "1:5: unexpected ': ' inside a value; put the value in quotes"},
		{"list on key line", "a: - b\n", "1:4: a list cannot start on the line of its key \"a\"; start it on the next line"},
		{"list item in map", "a: 1\n- b\n", "2:1: expected a key here, not a list item"},
		{"text after quote", "a: \"x\" y\n", "1:8: unexpected text \"y\" after the value"},
		{"text after flow", "a: [1] 2\n", "1:8: unexpected text \"2\" after the value"},
		{"unclosed flow", "a: [1, 2\nb: 3\n", "2:1: expected ',' or ']' in the list opened at 1:4"},
		{"unclosed flow at end", "a: {b: 1\n", "1:4: '{' is never closed"},
		{"flow map missing comma", "a: {b: 1 c: 2}\n", "1:11: expected ',' or '}' in the mapping opened at 1:4"},
		{"flow key needs space", "a: {every:30s}\n", "1:14: expected ':' after the key \"every:30s\" (put a space after ':')"},
		{"flow double comma", "a: [1,,2]\n", "1:7: unexpected ','"},
		{"flow complex key", "a: {[1]: 2}\n", "1:5: complex keys are not supported; keys must be strings"},
		{"block scalar in flow", "a: [|]\n", "1:5: block scalars (| and >) cannot be used inside [ ] or { }"},
		{"bad block header", "a: |x\n  y\n", "1:5: unexpected 'x' after the block scalar indicator"},
		{"seq then text", "- a\nb\n", "2:1: unexpected text; check the indentation of this line"},
		{"empty key", "\"\": 1\n:\n", "2:1: empty key"},
		{"reserved start", "a: @x\n", "1:4: a value cannot start with '@'; put it in quotes"},
		{"invalid utf8", "a: \xff\n", "the file is not valid UTF-8"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := parseYAML([]byte(tt.in))
			if err == nil {
				t.Fatalf("parse %q: no error; got %s", tt.in, render(n))
			}
			if err.Error() != tt.want {
				t.Errorf("parse %q\n got %s\nwant %s", tt.in, err, tt.want)
			}
		})
	}
}

// FuzzParseYAML checks that the parser never panics and that every error
// it returns is a positioned *Error.
func FuzzParseYAML(f *testing.F) {
	for _, seed := range []string{
		planExample, "a: |\n  x\n", "a: >-\n  x\n\n  y\n", "- - a\n  - b\n", "{\"a\": [1, {\"b\": null}]}",
		"a: \"\\u00e9\\ud83d\\ude00\"", "a: 'x''y'", "--- # c\na:\n- b\n", "a: { b: ${X:-1} }",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		_, err := parseYAML([]byte(s))
		if err != nil {
			if _, ok := err.(*Error); !ok {
				t.Fatalf("error of type %T: %v", err, err)
			}
		}
	})
}
