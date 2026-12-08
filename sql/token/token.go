// Package token defines what the SQL front end shares between its stages:
// source positions, token kinds, the reserved-word list and the error type
// with a caret line.
//
// The front end follows the layout of the Go tool chain (go/token,
// go/scanner, go/ast, go/parser):
//
//	sql/token   positions, tokens, reserved words, errors (this package)
//	sql/lexer   source text -> tokens
//	sql/ast     syntax tree, Walk/Inspect, the normalized printer
//	sql/parser  tokens -> syntax tree
//	sql/funcs   the catalog of built-in function signatures
//
// Keeping them apart lets the binder depend on the syntax tree and the
// function catalog without depending on the parser, and lets the printer and
// the parser share one reserved-word list, which the printer needs to know
// when an identifier must be quoted.
package token

import (
	"fmt"
	"strings"
)

// Pos is a position in a source text. Line and Col count from 1; Col counts
// Unicode characters, not bytes. Offset is the byte offset from the start of
// the text. The zero Pos means "no position".
type Pos struct {
	Offset int
	Line   int
	Col    int
}

// IsValid reports whether p is a real position.
func (p Pos) IsValid() bool { return p.Line > 0 }

// String returns "line:col", or "-" for the zero Pos.
func (p Pos) String() string {
	if !p.IsValid() {
		return "-"
	}
	return fmt.Sprintf("%d:%d", p.Line, p.Col)
}

// Kind is the kind of a token.
type Kind uint8

const (
	EOF         Kind = iota // end of the input
	Word                    // a bare word: an identifier or a keyword (keywords are not separate kinds)
	QuotedIdent             // a `backquoted` identifier; Text holds the name without quotes
	String                  // a string literal; Text holds the decoded value
	Number                  // a numeric literal; Text holds the source text
	Punct                   // an operator or punctuation mark; Text holds it, e.g. "::" or "("
)

func (k Kind) String() string {
	switch k {
	case EOF:
		return "EOF"
	case Word:
		return "Word"
	case QuotedIdent:
		return "QuotedIdent"
	case String:
		return "String"
	case Number:
		return "Number"
	case Punct:
		return "Punct"
	}
	return fmt.Sprintf("Kind(%d)", int(k))
}

// Token is one lexical token.
//
// Keywords are not a separate kind: a keyword is a Word whose text matches
// the keyword without regard to case. The parser decides from context whether
// a word is a keyword, so most keywords (KEYS, FLOW, STREAM, ...) stay usable
// as column names. Only Reserved words cannot be used as bare identifiers.
type Token struct {
	Kind Kind
	Text string // see Kind for what Text holds
	Pos  Pos    // position of the first character
	End  int    // byte offset just after the last character
	// Raw marks a string literal written with the r'...' prefix (no escapes).
	Raw bool
}

// Is reports whether t is the word kw, ignoring case. kw must be upper case.
func (t Token) Is(kw string) bool {
	return t.Kind == Word && len(t.Text) == len(kw) && strings.EqualFold(t.Text, kw)
}

// IsPunct reports whether t is the punctuation mark p.
func (t Token) IsPunct(p string) bool { return t.Kind == Punct && t.Text == p }

// reserved lists the words that cannot be used as bare identifiers. They are
// the words that start or separate clauses, so an implicit alias ("SELECT a b")
// is never mistaken for one. Anything else, including most keywords, may be a
// column or table name. To use a reserved word as a name, quote it: `from`.
var reserved = map[string]bool{
	"ALL": true, "AND": true, "AS": true, "BETWEEN": true, "BY": true,
	"CASE": true, "CAST": true, "CREATE": true, "CROSS": true,
	"DISTINCT": true, "ELSE": true, "END": true, "EXCEPT": true,
	"FALSE": true, "FROM": true, "FULL": true, "GROUP": true,
	"HAVING": true, "ILIKE": true, "IN": true, "INNER": true,
	"INTERSECT": true, "IS": true, "JOIN": true, "LEFT": true,
	"LIKE": true, "LIMIT": true, "NATURAL": true, "NOT": true,
	"NULL": true, "ON": true, "OR": true, "ORDER": true, "OUTER": true,
	"RIGHT": true, "RLIKE": true, "SELECT": true, "THEN": true,
	"TRUE": true, "UNION": true, "USING": true, "WHEN": true,
	"WHERE": true, "WITH": true,
}

// IsReserved reports whether word (any case) is a reserved word.
func IsReserved(word string) bool {
	if len(word) > 9 {
		return false
	}
	return reserved[strings.ToUpper(word)]
}

// ReservedWords returns the reserved words in upper case, in no set order.
func ReservedWords() []string {
	out := make([]string, 0, len(reserved))
	for w := range reserved {
		out = append(out, w)
	}
	return out
}
