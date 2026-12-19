package sqlproject

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/uhstray-io/stream/config"
)

// PipelineNameParameter is the parameter that always holds the name of the
// pipeline being loaded.
const PipelineNameParameter = config.ReservedParameterPrefix + "name"

// Expand replaces each {{name}} reference in the SQL text src with the
// value of that parameter. Spaces inside the braces are allowed:
// {{ region }} is {{region}}.
//
// The value goes in as text, before the SQL is parsed, so the SQL decides
// what it is: WHERE region = '{{region}}' compares with a string, LIMIT
// {{rows}} takes a number, and read_files('{{landing}}/') reads a folder
// that the parameter names. References in -- and /* */ comments are left
// as they are, and \{{ writes a literal {{.
//
// A reference to a parameter that values does not hold is an error that
// names the file, the line and the column; every such reference is
// reported. file names src in those errors.
func Expand(file, src string, values map[string]string) (string, error) {
	var out strings.Builder
	var errs []error
	err := scan(src, func(text string) { out.WriteString(text) }, func(name string, line, col int) {
		value, ok := values[name]
		if !ok {
			errs = append(errs, fmt.Errorf("%s:%d:%d: parameter {{%s}} is not set; give it a value under parameters: in stream.yaml, in the pipeline's settings or for the run", file, line, col, name))
			return
		}
		out.WriteString(value)
	})
	if err != nil {
		return "", fmt.Errorf("%s:%w", file, err)
	}
	if len(errs) > 0 {
		return "", errors.Join(errs...)
	}
	return out.String(), nil
}

// References returns the parameters that src refers to, each once, in the
// order of their first reference. A malformed reference is skipped; Expand
// reports it.
func References(src string) []string {
	var names []string
	seen := map[string]bool{}
	_ = scan(src, func(string) {}, func(name string, _, _ int) {
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	})
	return names
}

// scan walks src and calls text for the parts to keep and reference for
// each {{name}} outside a comment, with its 1-based line and column. It
// follows quotes only to know where comments are: references inside
// strings and quoted names are expanded too.
//
// It reads strings and comments as the SQL lexer does: a backslash in a
// '...' or "..." string escapes the next character, an r'...' string has
// no escapes, and block comments nest. Otherwise 'it\'s -- {{x}}' would
// look like a string that ends after "it\" and a comment after it.
func scan(src string, text func(string), reference func(name string, line, col int)) error {
	const (
		plain = iota
		single
		double
		backtick
		lineComment
		blockComment
	)
	state := plain
	raw := false // the string being read is an r'...' string
	depth := 0   // how many block comments are open
	line, lineStart, start := 1, 0, 0
	for index := 0; index < len(src); {
		char := src[index]
		if char == '\n' {
			line, lineStart = line+1, index+1
		}
		switch state {
		case lineComment:
			if char == '\n' {
				state = plain
			}
			index++
			continue
		case blockComment:
			switch {
			case strings.HasPrefix(src[index:], "/*"):
				depth++
				index += 2
			case strings.HasPrefix(src[index:], "*/"):
				depth--
				if depth == 0 {
					state = plain
				}
				index += 2
			default:
				index++
			}
			continue
		}
		switch {
		case strings.HasPrefix(src[index:], `\{{`):
			text(src[start:index])
			text("{{")
			index += 3
			start = index
			continue
		case strings.HasPrefix(src[index:], "{{"):
			end := strings.Index(src[index:], "}}")
			newline := strings.IndexByte(src[index:], '\n')
			col := index - lineStart + 1
			if end < 0 || newline >= 0 && newline < end {
				return fmt.Errorf("%d:%d: {{ has no closing }} on its line (write \\{{ for a literal {{)", line, col)
			}
			name := strings.TrimSpace(src[index+2 : index+end])
			if err := checkReference(name); err != nil {
				return fmt.Errorf("%d:%d: %v", line, col, err)
			}
			text(src[start:index])
			reference(name, line, col)
			index += end + 2
			start = index
			continue
		}
		if (state == single || state == double) && char == '\\' && !raw && index+1 < len(src) {
			// An escape: the next character is part of the string, even a
			// quote. A line break stays a line break.
			if src[index+1] == '\n' {
				line, lineStart = line+1, index+2
			}
			index += 2
			continue
		}
		switch state {
		case plain:
			switch {
			case strings.HasPrefix(src[index:], "--"):
				state = lineComment
			case strings.HasPrefix(src[index:], "/*"):
				state, depth = blockComment, 1
				index += 2
				continue
			case char == '\'':
				state, raw = single, rawPrefix(src, index)
			case char == '"':
				state, raw = double, rawPrefix(src, index)
			case char == '`':
				state = backtick
			}
		case single:
			if char == '\'' {
				state = plain // '' re-enters at once, which is the same
			}
		case double:
			if char == '"' {
				state = plain
			}
		case backtick:
			if char == '`' {
				state = plain
			}
		}
		index++
	}
	text(src[start:])
	return nil
}

// rawPrefix reports whether the quote at index opens an r'...' string: an
// r or R just before it that starts a token, as the lexer reads it.
func rawPrefix(src string, index int) bool {
	if index == 0 || src[index-1] != 'r' && src[index-1] != 'R' {
		return false
	}
	if index == 1 {
		return true
	}
	before, _ := utf8.DecodeLastRuneInString(src[:index-1])
	return !(before == '_' || unicode.IsLetter(before) || unicode.IsDigit(before))
}

// checkReference checks the name inside {{ }}: a parameter name, or one of
// the names the loader sets.
func checkReference(name string) error {
	if name == PipelineNameParameter {
		return nil
	}
	if name == "" {
		return errors.New("{{}} names no parameter")
	}
	return config.CheckParameterName(name)
}
