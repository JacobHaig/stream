package token

import (
	"strings"
	"unicode/utf8"
)

// Error is a syntax or semantic error at a position in a source file. The
// parser returns it, and the binder can build one with NewError so its
// messages look the same.
//
// Error() gives the full message: a first line in the usual
// "file:line:col: message" form, then the source line with a caret under
// the position, then the hint, if any:
//
//	silver.sql:3:10: expected FROM, found "FORM"
//	   3 | SELECT a FORM t
//	     |          ^
//	hint: did you mean FROM?
type Error struct {
	File string // file name; may be empty
	Pos  Pos
	Msg  string // the message, without position
	Hint string // an optional suggestion, without the "hint: " prefix
	Line string // the source line that holds Pos, without its line break
}

// NewError returns an Error at pos in src. It cuts the source line out of src
// so that Error() can draw the caret.
func NewError(file, src string, pos Pos, msg, hint string) *Error {
	return &Error{File: file, Pos: pos, Msg: msg, Hint: hint, Line: SourceLine(src, pos)}
}

// Short returns the first line of the message only: "file:line:col: msg".
func (e *Error) Short() string {
	var b strings.Builder
	if e.File != "" {
		b.WriteString(e.File)
		b.WriteByte(':')
	}
	if e.Pos.IsValid() {
		b.WriteString(e.Pos.String())
		b.WriteString(": ")
	} else if e.File != "" {
		b.WriteByte(' ')
	}
	b.WriteString(e.Msg)
	return b.String()
}

// Error returns the full message with the caret line and the hint.
func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString(e.Short())
	if e.Pos.IsValid() && e.Line != "" {
		num := itoa(e.Pos.Line)
		pad := strings.Repeat(" ", len(num))
		b.WriteString("\n ")
		b.WriteString(num)
		b.WriteString(" | ")
		b.WriteString(e.Line)
		b.WriteString("\n ")
		b.WriteString(pad)
		b.WriteString(" | ")
		b.WriteString(caretPrefix(e.Line, e.Pos.Col))
		b.WriteByte('^')
	}
	if e.Hint != "" {
		b.WriteString("\nhint: ")
		b.WriteString(e.Hint)
	}
	return b.String()
}

// caretPrefix returns the white space that puts a caret under column col of
// line. Tabs are kept, so the caret lines up in a terminal.
func caretPrefix(line string, col int) string {
	var b strings.Builder
	n := 1
	for _, r := range line {
		if n >= col {
			break
		}
		if r == '\t' {
			b.WriteByte('\t')
		} else {
			b.WriteByte(' ')
		}
		n++
	}
	for ; n < col; n++ {
		b.WriteByte(' ')
	}
	return b.String()
}

// SourceLine returns the line of src that holds pos, without its line break.
func SourceLine(src string, pos Pos) string {
	if !pos.IsValid() || pos.Offset > len(src) {
		return ""
	}
	start := strings.LastIndexByte(src[:pos.Offset], '\n') + 1
	end := strings.IndexByte(src[pos.Offset:], '\n')
	if end < 0 {
		end = len(src)
	} else {
		end += pos.Offset
	}
	line := strings.TrimSuffix(src[start:end], "\r")
	if !utf8.ValidString(line) {
		line = strings.ToValidUTF8(line, "?")
	}
	return line
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// Suggest returns the candidate closest to word, ignoring case, if it is
// close enough to be a likely misspelling: one edit for words of up to four
// letters, two edits for longer words. An edit is an insertion, a deletion,
// a substitution or a swap of two adjacent letters. It returns "" if there is
// no close candidate or if word equals a candidate.
func Suggest(word string, candidates ...string) string {
	w := strings.ToUpper(word)
	if len(w) < 2 || len(w) > 40 {
		return ""
	}
	best, bestD := "", 1<<30
	for _, c := range candidates {
		cu := strings.ToUpper(c)
		if cu == w {
			return ""
		}
		limit := 1
		if len(cu) > 4 {
			limit = 2
		}
		if abs(len(cu)-len(w)) > limit {
			continue
		}
		if d := editDistance(w, cu); d <= limit && d < bestD {
			best, bestD = c, d
		}
	}
	return best
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

// editDistance is the optimal-string-alignment distance between a and b
// (Levenshtein plus swaps of adjacent characters), over bytes.
func editDistance(a, b string) int {
	prev2 := make([]int, len(b)+1)
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
			if i > 1 && j > 1 && a[i-1] == b[j-2] && a[i-2] == b[j-1] {
				cur[j] = min(cur[j], prev2[j-2]+1)
			}
		}
		prev2, prev, cur = prev, cur, prev2
	}
	return prev[len(b)]
}
