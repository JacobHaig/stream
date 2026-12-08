// Package lexer turns SQL source text into tokens.
//
// It follows the Databricks SQL lexical rules for the subset the engine
// supports:
//
//   - Words: a letter or '_' followed by letters, digits and '_'. Keywords are
//     words; the parser recognises them without regard to case.
//   - Quoted identifiers: `like this`, with “ for a literal backquote.
//   - Strings: 'single' or "double" quoted (Databricks treats both as
//     strings). Inside, a doubled quote ('it”s') stands for one quote, and
//     backslash escapes work as in Databricks: \' \" \\ \n \t \r \b \0 \Z,
//     \uXXXX, \UXXXXXXXX and three-digit octal \ooo. \% and \_ are kept as
//     written so that LIKE patterns work. Any other \x stands for x. A
//     string with the r prefix (r'C:\dir') has no escapes.
//   - Numbers: 12, 1.5, .5, 1e10, 1.5E-3, with an optional Databricks type
//     suffix: L (BIGINT), S (SMALLINT), Y (TINYINT), D (DOUBLE), F (FLOAT)
//     or BD (DECIMAL).
//   - Comments: -- to the end of the line, and /* ... */, which may nest.
//   - Operators: + - * / % || & | ^ ~ = == != <> < <= > >= <=> :: => and the
//     punctuation ( ) [ ] , . ; :.
//
// Every token carries its line and column for error messages.
package lexer

import (
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/uhstray-io/stream/internal/sql/token"
)

// Tokenize splits src into tokens. The last token is always token.EOF. file
// is used in error messages only. The error, if any, is a *token.Error.
func Tokenize(file, src string) ([]token.Token, error) {
	l := lexer{file: file, src: src, line: 1, lineStart: 0, colOff: 0, col: 1}
	if !utf8.ValidString(src) {
		bad := 0
		for bad < len(src) {
			r, size := utf8.DecodeRuneInString(src[bad:])
			if r == utf8.RuneError && size == 1 {
				break
			}
			bad += size
		}
		l.seek(bad)
		return nil, l.errAt(bad, "invalid UTF-8 encoding", "SQL files must be UTF-8 text")
	}
	toks := make([]token.Token, 0, len(src)/4+1)
	for {
		t, err := l.next()
		if err != nil {
			return nil, err
		}
		toks = append(toks, t)
		if t.Kind == token.EOF {
			return toks, nil
		}
	}
}

type lexer struct {
	file      string
	src       string
	off       int // current byte offset
	line      int // line of off
	lineStart int // byte offset where the current line starts
	colOff    int // a byte offset on the current line whose column is col
	col       int
}

// pos returns the position of the byte offset off, which must be on the
// current line and not before colOff. Columns are counted incrementally so
// that long lines stay linear.
func (l *lexer) pos(off int) token.Pos {
	if off < l.colOff {
		l.colOff, l.col = l.lineStart, 1
	}
	l.col += utf8.RuneCountInString(l.src[l.colOff:off])
	l.colOff = off
	return token.Pos{Offset: off, Line: l.line, Col: l.col}
}

// seek moves the line count forward to byte offset off.
func (l *lexer) seek(off int) {
	for i := l.off; i < off; i++ {
		if l.src[i] == '\n' {
			l.newline(i + 1)
		}
	}
	l.off = off
}

// newline records that a line break ends at offset off (the offset just
// after the '\n').
func (l *lexer) newline(off int) {
	l.line++
	l.lineStart, l.colOff, l.col = off, off, 1
}

func (l *lexer) errAt(off int, msg, hint string) error {
	return token.NewError(l.file, l.src, l.pos(off), msg, hint)
}

// skipSpace skips white space and comments.
func (l *lexer) skipSpace() error {
	for l.off < len(l.src) {
		c := l.src[l.off]
		switch {
		case c == '\n':
			l.off++
			l.newline(l.off)
		case c == ' ' || c == '\t' || c == '\r' || c == '\f' || c == '\v':
			l.off++
		case c == '-' && l.peekAt(1) == '-':
			for l.off < len(l.src) && l.src[l.off] != '\n' {
				l.off++
			}
		case c == '/' && l.peekAt(1) == '*':
			if err := l.skipBlockComment(); err != nil {
				return err
			}
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRuneInString(l.src[l.off:])
			if !unicode.IsSpace(r) {
				return nil
			}
			l.off += size
		default:
			return nil
		}
	}
	return nil
}

func (l *lexer) skipBlockComment() error {
	start := l.off
	startPos := l.pos(start)
	depth := 0
	for l.off < len(l.src) {
		switch {
		case l.src[l.off] == '/' && l.peekAt(1) == '*':
			depth++
			l.off += 2
		case l.src[l.off] == '*' && l.peekAt(1) == '/':
			depth--
			l.off += 2
			if depth == 0 {
				return nil
			}
		case l.src[l.off] == '\n':
			l.off++
			l.newline(l.off)
		default:
			l.off++
		}
	}
	return token.NewError(l.file, l.src, startPos, "comment is not closed: missing */", "")
}

func (l *lexer) peekAt(n int) byte {
	if l.off+n < len(l.src) {
		return l.src[l.off+n]
	}
	return 0
}

func isWordStart(r rune) bool {
	return r == '_' || r < utf8.RuneSelf && ('a' <= r && r <= 'z' || 'A' <= r && r <= 'Z') || r >= utf8.RuneSelf && unicode.IsLetter(r)
}

func isWordPart(r rune) bool {
	return isWordStart(r) || '0' <= r && r <= '9' || r >= utf8.RuneSelf && unicode.IsDigit(r)
}

func isDigit(c byte) bool { return '0' <= c && c <= '9' }

func (l *lexer) next() (token.Token, error) {
	if err := l.skipSpace(); err != nil {
		return token.Token{}, err
	}
	start := l.off
	if start >= len(l.src) {
		return token.Token{Kind: token.EOF, Pos: l.pos(start), End: start}, nil
	}
	pos := l.pos(start)
	c := l.src[start]
	switch {
	case (c == 'r' || c == 'R') && (l.peekAt(1) == '\'' || l.peekAt(1) == '"'):
		l.off++
		text, err := l.rawString(pos)
		if err != nil {
			return token.Token{}, err
		}
		return token.Token{Kind: token.String, Text: text, Pos: pos, End: l.off, Raw: true}, nil
	case c == '\'' || c == '"':
		text, err := l.quotedString(start, pos)
		if err != nil {
			return token.Token{}, err
		}
		return token.Token{Kind: token.String, Text: text, Pos: pos, End: l.off}, nil
	case c == '`':
		text, err := l.quotedIdent(pos)
		if err != nil {
			return token.Token{}, err
		}
		return token.Token{Kind: token.QuotedIdent, Text: text, Pos: pos, End: l.off}, nil
	case isDigit(c) || c == '.' && isDigit(l.peekAt(1)):
		if err := l.number(start); err != nil {
			return token.Token{}, err
		}
		return token.Token{Kind: token.Number, Text: l.src[start:l.off], Pos: pos, End: l.off}, nil
	}
	r, size := utf8.DecodeRuneInString(l.src[start:])
	if isWordStart(r) {
		l.off += size
		for l.off < len(l.src) {
			r, size := utf8.DecodeRuneInString(l.src[l.off:])
			if !isWordPart(r) {
				break
			}
			l.off += size
		}
		return token.Token{Kind: token.Word, Text: l.src[start:l.off], Pos: pos, End: l.off}, nil
	}
	if p := punct(l.src[start:]); p != "" {
		l.off += len(p)
		return token.Token{Kind: token.Punct, Text: p, Pos: pos, End: l.off}, nil
	}
	switch {
	case r == '!':
		return token.Token{}, l.errAt(start, `unexpected character "!"`, "use NOT for negation and <> or != for not equal")
	case r == utf8.RuneError && size == 1:
		return token.Token{}, l.errAt(start, "invalid UTF-8 encoding", "")
	}
	return token.Token{}, l.errAt(start, "unexpected character "+strconv.QuoteRune(r), "")
}

// puncts lists the operators, longest first so the longest match wins.
var puncts = []string{
	"<=>",
	"::", "=>", "<=", ">=", "<>", "!=", "==", "||",
	"+", "-", "*", "/", "%", "(", ")", "[", "]", ",", ".", ";", ":",
	"<", ">", "=", "|", "&", "^", "~",
}

func punct(s string) string {
	for _, p := range puncts {
		if strings.HasPrefix(s, p) {
			return p
		}
	}
	return ""
}

// number scans a numeric literal starting at start.
func (l *lexer) number(start int) error {
	for l.off < len(l.src) && isDigit(l.src[l.off]) {
		l.off++
	}
	if l.off < len(l.src) && l.src[l.off] == '.' {
		l.off++
		for l.off < len(l.src) && isDigit(l.src[l.off]) {
			l.off++
		}
	}
	if c := l.peekAt(0); c == 'e' || c == 'E' {
		n := 1
		if s := l.peekAt(1); s == '+' || s == '-' {
			n = 2
		}
		if isDigit(l.peekAt(n)) {
			l.off += n
			for l.off < len(l.src) && isDigit(l.src[l.off]) {
				l.off++
			}
		}
	}
	// A type suffix.
	switch c := l.peekAt(0); c {
	case 'b', 'B':
		if d := l.peekAt(1); d == 'd' || d == 'D' {
			l.off += 2
		}
	case 'l', 'L', 's', 'S', 'y', 'Y', 'd', 'D', 'f', 'F':
		l.off++
	}
	if l.off < len(l.src) {
		if r, _ := utf8.DecodeRuneInString(l.src[l.off:]); isWordPart(r) {
			end := l.off
			for end < len(l.src) {
				r, size := utf8.DecodeRuneInString(l.src[end:])
				if !isWordPart(r) {
					break
				}
				end += size
			}
			return l.errAt(start, "invalid number "+strconv.Quote(l.src[start:end]),
				"a name that starts with a digit must be quoted with backquotes: `"+l.src[start:end]+"`")
		}
	}
	return nil
}

// quotedString scans a '...' or "..." string with escapes.
func (l *lexer) quotedString(start int, pos token.Pos) (string, error) {
	q := l.src[start]
	l.off++
	var b strings.Builder
	for {
		if l.off >= len(l.src) {
			return "", token.NewError(l.file, l.src, pos, "string is not closed: missing "+string(q), "")
		}
		c := l.src[l.off]
		switch {
		case c == q:
			if l.peekAt(1) == q { // doubled quote
				b.WriteByte(q)
				l.off += 2
				continue
			}
			l.off++
			return b.String(), nil
		case c == '\\':
			if err := l.escape(&b); err != nil {
				return "", err
			}
		case c == '\n':
			b.WriteByte(c)
			l.off++
			l.newline(l.off)
		default:
			b.WriteByte(c)
			l.off++
		}
	}
}

// escape decodes one backslash escape at l.off into b.
func (l *lexer) escape(b *strings.Builder) error {
	at := l.off
	l.off++ // the backslash
	if l.off >= len(l.src) {
		return nil // the caller reports the unclosed string
	}
	c := l.src[l.off]
	l.off++
	switch c {
	case 'n':
		b.WriteByte('\n')
	case 't':
		b.WriteByte('\t')
	case 'r':
		b.WriteByte('\r')
	case 'b':
		b.WriteByte('\b')
	case 'Z':
		b.WriteByte(0x1A)
	case '%', '_':
		b.WriteByte('\\')
		b.WriteByte(c)
	case 'u', 'U':
		n := 4
		if c == 'U' {
			n = 8
		}
		if l.off+n > len(l.src) {
			return l.errAt(at, "invalid escape: \\"+string(c)+" needs "+strconv.Itoa(n)+" hex digits", "")
		}
		v, err := strconv.ParseUint(l.src[l.off:l.off+n], 16, 32)
		if err != nil || v > unicode.MaxRune || v >= 0xD800 && v <= 0xDFFF {
			return l.errAt(at, "invalid escape "+strconv.Quote(l.src[at:l.off+n]), "")
		}
		b.WriteRune(rune(v))
		l.off += n
	case '0', '1', '2', '3':
		if l.off+1 < len(l.src) && isOctal(l.src[l.off]) && isOctal(l.src[l.off+1]) {
			v := (c-'0')<<6 | (l.src[l.off]-'0')<<3 | (l.src[l.off+1] - '0')
			b.WriteRune(rune(v))
			l.off += 2
		} else if c == '0' {
			b.WriteByte(0)
		} else {
			b.WriteByte(c)
		}
	case '\n':
		b.WriteByte('\n')
		l.newline(l.off)
	default:
		// \' \" \\ and any other character stand for themselves. Copy a
		// whole UTF-8 sequence, not one byte of it.
		l.off--
		_, size := utf8.DecodeRuneInString(l.src[l.off:])
		b.WriteString(l.src[l.off : l.off+size])
		l.off += size
	}
	return nil
}

func isOctal(c byte) bool { return '0' <= c && c <= '7' }

// rawString scans the quoted part of an r'...' string: no escapes, but a
// doubled quote still stands for one quote.
func (l *lexer) rawString(pos token.Pos) (string, error) {
	q := l.src[l.off]
	l.off++
	var b strings.Builder
	for {
		if l.off >= len(l.src) {
			return "", token.NewError(l.file, l.src, pos, "string is not closed: missing "+string(q), "")
		}
		c := l.src[l.off]
		if c == q {
			if l.peekAt(1) == q {
				b.WriteByte(q)
				l.off += 2
				continue
			}
			l.off++
			return b.String(), nil
		}
		if c == '\n' {
			l.off++
			b.WriteByte(c)
			l.newline(l.off)
			continue
		}
		b.WriteByte(c)
		l.off++
	}
}

// quotedIdent scans a `backquoted` identifier.
func (l *lexer) quotedIdent(pos token.Pos) (string, error) {
	l.off++
	var b strings.Builder
	for {
		if l.off >= len(l.src) {
			return "", token.NewError(l.file, l.src, pos, "quoted name is not closed: missing `", "")
		}
		c := l.src[l.off]
		if c == '`' {
			if l.peekAt(1) == '`' {
				b.WriteByte('`')
				l.off += 2
				continue
			}
			l.off++
			if b.Len() == 0 {
				return "", token.NewError(l.file, l.src, pos, "empty quoted name ``", "")
			}
			return b.String(), nil
		}
		if c == '\n' {
			l.off++
			b.WriteByte(c)
			l.newline(l.off)
			continue
		}
		b.WriteByte(c)
		l.off++
	}
}
