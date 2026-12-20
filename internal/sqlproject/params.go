package sqlproject

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/internal/secrets"
)

// PipelineNameParameter is the parameter that always holds the name of the
// pipeline being loaded.
const PipelineNameParameter = config.ReservedParameterPrefix + "name"

// Bindings are what the references of a pipeline's SQL are bound to.
type Bindings struct {
	// Values are the parameters' values, as text. A value may be a
	// secret reference, {{secret:name}}.
	Values map[string]string
	// Types are the parameters' declared types. A parameter with none is
	// a string.
	Types map[string]config.ParameterType
	// Secrets resolve {{secret:name}}. Nil: a secret reference is an
	// error.
	Secrets *secrets.Store
}

// Expanded is the text of one SQL file with its references bound.
type Expanded struct {
	// SQL is the text that runs.
	SQL string
	// Shown is the same text with each secret as <secret:name>, for
	// people to read.
	Shown string
	// Literals maps each parameter the file refers to to what it stands
	// for outside a string: a SQL literal such as 'us' or 10.50BD, or an
	// identifier. A secret shows as <secret:name>.
	Literals map[string]string
	// Secrets are the secrets the file uses, by name, each once.
	Secrets []string
}

// Expand binds each {{name}} reference in the SQL text src. Spaces inside
// the braces are allowed: {{ region }} is {{region}}.
//
// Outside quotes a reference becomes one literal of its parameter's type
// (see config.ParameterType): a string 'O”Brien', an int 42, a decimal
// 10.50BD, a double 0.25D, a date DATE '2026-12-31', a timestamp
// TIMESTAMP '2026-12-31 23:59:00', a bool TRUE. A negative number is put
// in parentheses, and a literal is kept apart from a word next to it, so
// that a value can never join another token or change the shape of the
// query. Only an identifier goes in as text, after it passes the
// identifier grammar, so {{schema}}.orders and {{prefix}}_orders work.
//
// Inside a '...' or "..." string the value's text becomes part of the
// string, escaped so that it cannot end it: read_files('{{landing}}/').
// Inside a `quoted name` a backquote is doubled. An r'...' string has no
// escapes, so a value that holds its quote is refused there.
//
// {{secret:name}}, and a parameter whose value is such a reference, is
// bound to the secret's value as a string. Shown holds <secret:name> in
// its place.
//
// References in -- and /* */ comments are left as they are, and \{{
// writes a literal {{. A reference to a parameter that has no value, or
// whose value does not fit its type, is an error that names the file, the
// line and the column; every such reference is reported. file names src
// in those errors.
func Expand(file, src string, bindings Bindings) (Expanded, error) {
	var run, shown strings.Builder
	out := Expanded{Literals: map[string]string{}}
	var errs []error
	err := scan(src, func(text string) {
		run.WriteString(text)
		shown.WriteString(text)
	}, func(found reference) {
		bound, err := bindings.bind(found)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s:%d:%d: %w", file, found.line, found.col, err))
			return
		}
		run.WriteString(bound.text)
		shown.WriteString(bound.shown)
		if bound.secret != "" && !slices.Contains(out.Secrets, bound.secret) {
			out.Secrets = append(out.Secrets, bound.secret)
		}
		if !found.isSecret() {
			out.Literals[found.name] = bound.literal
		}
	})
	if err != nil {
		return Expanded{}, fmt.Errorf("%s:%w", file, err)
	}
	if len(errs) > 0 {
		return Expanded{}, errors.Join(errs...)
	}
	out.SQL, out.Shown = run.String(), shown.String()
	return out, nil
}

// References returns the parameters that src refers to, each once, in the
// order of their first reference. Secret references are not parameters
// and are not in it. A malformed reference is skipped; Expand reports it.
func References(src string) []string {
	var names []string
	_ = scan(src, func(string) {}, func(found reference) {
		if !found.isSecret() && !slices.Contains(names, found.name) {
			names = append(names, found.name)
		}
	})
	return names
}

// SecretReferences returns the secrets that src refers to directly, as
// {{secret:name}}, each once, in the order of their first reference.
func SecretReferences(src string) []string {
	var names []string
	_ = scan(src, func(string) {}, func(found reference) {
		if name, isSecret := config.SecretName(found.name); isSecret && !slices.Contains(names, name) {
			names = append(names, name)
		}
	})
	return names
}

// The places a reference can be in.
const (
	plain = iota
	single
	double
	backtick
	lineComment
	blockComment
)

// reference is one {{name}} the scanner found, with where it is.
type reference struct {
	name      string
	line, col int
	// state is plain, single, double or backtick; raw is set in an
	// r'...' string.
	state int
	raw   bool
	// before and after are the bytes next to the reference, or 0.
	before, after byte
}

func (found reference) isSecret() bool {
	_, isSecret := config.SecretName(found.name)
	return isSecret
}

// boundReference is what one reference becomes.
type boundReference struct {
	text, shown string
	// literal is what the parameter stands for outside a string, shown.
	literal string
	// secret names the secret it holds, or is empty.
	secret string
}

// bind binds one reference.
func (bindings Bindings) bind(found reference) (boundReference, error) {
	name, secretName := found.name, ""
	kind := config.TypeString
	value := ""
	if referred, isSecret := config.SecretName(name); isSecret {
		secretName = referred
	} else {
		given, set := bindings.Values[name]
		if !set {
			return boundReference{}, fmt.Errorf("parameter {{%s}} is not set; give it a value under parameters: in stream.yaml, in the pipeline's settings or for the run", name)
		}
		if declared := bindings.Types[name]; declared != "" {
			kind = declared
		}
		canonical, err := kind.Check(given)
		if err != nil {
			return boundReference{}, fmt.Errorf("parameter {{%s}}: %w", name, err)
		}
		value = canonical
		if referred, isSecret := config.SecretReference(given); isSecret {
			secretName = referred
		}
	}
	var out boundReference
	if secretName != "" {
		if err := config.CheckSecretName(secretName); err != nil {
			return boundReference{}, err
		}
		resolved, err := bindings.Secrets.Value(secretName)
		if err != nil {
			return boundReference{}, err
		}
		value, out.secret = resolved, secretName
	}
	switch found.state {
	case plain:
		literal := Literal(kind, value)
		out.text = spaced(literal, kind, found)
		out.literal = literal
		if secretName != "" {
			out.literal = "<secret:" + secretName + ">"
			out.shown = spaced(out.literal, kind, found)
		}
	case single, double:
		quote := byte('\'')
		if found.state == double {
			quote = '"'
		}
		if found.raw {
			if strings.IndexByte(value, quote) >= 0 {
				return boundReference{}, fmt.Errorf("{{%s}} is inside a raw string (r%c...%c), which cannot hold its value: the value has a %c", name, quote, quote, quote)
			}
			out.text = value
		} else {
			out.text = escapeString(value, quote)
		}
		out.literal = Literal(kind, value)
		if secretName != "" {
			out.literal = "<secret:" + secretName + ">"
			out.shown = out.literal
		}
	case backtick:
		out.text = strings.ReplaceAll(value, "`", "``")
		out.literal = Literal(kind, value)
		if secretName != "" {
			out.literal = "<secret:" + secretName + ">"
			out.shown = out.literal
		}
	}
	if out.shown == "" {
		out.shown = out.text
	}
	return out, nil
}

// Literal returns a checked value of a type as one SQL literal: a quoted
// string, a number with the suffix of its type, a typed DATE or TIMESTAMP
// string, TRUE or FALSE. An identifier is returned as it is. A negative
// number is put in parentheses, so that it cannot follow a - and start a
// -- comment.
func Literal(kind config.ParameterType, value string) string {
	negative := strings.HasPrefix(value, "-")
	wrap := func(text string) string {
		if negative {
			return "(" + text + ")"
		}
		return text
	}
	switch kind {
	case config.TypeInt:
		return wrap(value)
	case config.TypeDecimal:
		return wrap(value + "BD")
	case config.TypeDouble:
		return wrap(value + "D")
	case config.TypeDate:
		return "DATE '" + value + "'"
	case config.TypeTimestamp:
		return "TIMESTAMP '" + value + "'"
	case config.TypeBool:
		return strings.ToUpper(value)
	case config.TypeIdentifier:
		return value
	}
	return "'" + escapeString(value, '\'') + "'"
}

// escapeString escapes text for the inside of a string quoted with quote:
// a backslash and the quote are escaped, so the text cannot end the
// string or escape its quote.
func escapeString(text string, quote byte) string {
	text = strings.ReplaceAll(text, `\`, `\\`)
	return strings.ReplaceAll(text, string(quote), string(quote)+string(quote))
}

// spaced keeps a literal apart from a word, a number or a quote right
// next to the reference, so that the two cannot join into one token: x{{n}}
// is x 5, not the name x5. An identifier is meant to join its neighbours,
// as in {{schema}}.orders, and is left as it is.
func spaced(literal string, kind config.ParameterType, found reference) string {
	if kind == config.TypeIdentifier {
		return literal
	}
	joins := func(char byte) bool {
		return char == '_' || char == '.' || char == '\'' || char == '"' || char == '`' ||
			char >= '0' && char <= '9' || char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= utf8.RuneSelf
	}
	if joins(found.before) {
		literal = " " + literal
	}
	if joins(found.after) {
		literal += " "
	}
	return literal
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
func scan(src string, text func(string), visit func(reference)) error {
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
			found := reference{name: name, line: line, col: col, state: state, raw: raw}
			if index > 0 {
				found.before = src[index-1]
			}
			if after := index + end + 2; after < len(src) {
				found.after = src[after]
			}
			visit(found)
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

// checkReference checks the name inside {{ }}: a parameter name, one of
// the names the loader sets, or secret:name.
func checkReference(name string) error {
	if name == PipelineNameParameter {
		return nil
	}
	if secretName, isSecret := config.SecretName(name); isSecret {
		return config.CheckSecretName(secretName)
	}
	if name == "" {
		return errors.New("{{}} names no parameter")
	}
	return config.CheckParameterName(name)
}
