package config

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// This file is the parser for the YAML subset that stream.yaml uses. It
// supports:
//
//   - block mappings (key: value) and block sequences (- item), including a
//     sequence at the same indentation as its key and mappings that start
//     on a "- " line;
//   - flow sequences [a, b] and flow mappings {k: v}, which may span lines
//     (so a JSON document is accepted too);
//   - plain, 'single-quoted' and "double-quoted" scalars (one line each);
//   - literal (|) and folded (>) block scalars, with the chomping (+ -) and
//     indentation (1-9) indicators;
//   - comments: a # at the start of a line or after a space;
//   - one optional "---" at the start.
//
// It rejects, with a clear message, what it does not support: anchors (&),
// aliases (*), tags (!), complex keys (?), directives (%), more than one
// document, tabs in indentation, multi-line plain or quoted scalars, and
// duplicate keys.
//
// The parser does not type scalars: it keeps their text and style, and the
// decoder converts them to what each field needs. Environment expansion
// happens in the decoder too, so an expanded value never changes the
// structure of the document.

type nodeKind uint8

const (
	scalarNode nodeKind = iota
	mapNode
	seqNode
)

type scalarStyle uint8

const (
	plainStyle scalarStyle = iota
	singleQuoted
	doubleQuoted
	literalStyle
	foldedStyle
)

// node is one node of a parsed document.
type node struct {
	kind      nodeKind
	line, col int // 1-based; col counts characters
	value     string
	style     scalarStyle
	null      bool    // an empty value, or a plain null or ~
	keys      []*node // mapNode: the keys (scalars), in order
	vals      []*node // mapNode: the values
	items     []*node // seqNode
}

// describe names the node's kind for error messages.
func (n *node) describe() string {
	switch {
	case n.kind == mapNode:
		return "a mapping"
	case n.kind == seqNode:
		return "a list"
	case n.null:
		return "an empty value"
	}
	return fmt.Sprintf("the value %q", n.value)
}

// get returns the value of key in a mapping node, or nil.
func (n *node) get(key string) *node {
	for i, k := range n.keys {
		if k.value == key {
			return n.vals[i]
		}
	}
	return nil
}

// Error is an error at a position in a config file. Line and Col are
// 1-based; Col counts characters. They are 0 when the error has no
// position.
type Error struct {
	File string
	Line int
	Col  int
	Msg  string
}

func (e *Error) Error() string {
	var b strings.Builder
	if e.File != "" {
		b.WriteString(e.File)
		b.WriteByte(':')
	}
	if e.Line > 0 {
		fmt.Fprintf(&b, "%d:%d:", e.Line, e.Col)
	}
	if b.Len() > 0 {
		b.WriteByte(' ')
	}
	b.WriteString(e.Msg)
	return b.String()
}

type parser struct {
	lines []string
	li    int // current line
	ci    int // current byte in the line (flow collections only)
}

// parseYAML parses src. An empty document returns a nil node.
func parseYAML(src []byte) (root *node, err error) {
	if !utf8.Valid(src) {
		return nil, &Error{Msg: "the file is not valid UTF-8"}
	}
	s := strings.TrimPrefix(string(src), "\ufeff")
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		lines[i] = strings.TrimSuffix(l, "\r")
	}
	p := &parser{lines: lines}
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(*Error)
			if !ok {
				panic(r)
			}
			root, err = nil, e
		}
	}()

	// Prologue: comments, then an optional "---".
	for p.li < len(p.lines) {
		l := p.lines[p.li]
		if t := strings.TrimLeft(l, " \t"); t == "" || t[0] == '#' {
			p.li++
			continue
		}
		if l[0] == '%' {
			p.fail(p.li, 0, "directives (%%YAML, %%TAG) are not supported")
		}
		if isMarker(l, "---") {
			if rest := strings.TrimLeft(l[3:], " \t"); rest != "" && rest[0] != '#' {
				p.fail(p.li, 4, "a value on the --- line is not supported; start it on the next line")
			}
			p.li++
		}
		break
	}
	p.skipBlank()
	if p.eof() {
		return nil, nil
	}
	root = p.parseBlockAt(p.indent(), -1)
	p.skipBlank()
	if !p.eof() {
		p.fail(p.li, p.indent(), "unexpected text; check the indentation of this line")
	}
	return root, nil
}

// fail stops the parse with an error at line li, byte i.
func (p *parser) fail(li, i int, format string, args ...any) {
	col := 1
	if li < len(p.lines) {
		l := p.lines[li]
		col = utf8.RuneCountInString(l[:min(i, len(l))]) + 1
	}
	panic(&Error{Line: li + 1, Col: col, Msg: fmt.Sprintf(format, args...)})
}

func (p *parser) eof() bool { return p.li >= len(p.lines) }

// isMarker reports whether l is a document marker such as "---".
func isMarker(l, m string) bool {
	return strings.HasPrefix(l, m) && (len(l) == 3 || l[3] == ' ' || l[3] == '\t')
}

// skipBlank moves past empty lines and comment lines. It rejects document
// markers, which would start another document.
func (p *parser) skipBlank() {
	for ; p.li < len(p.lines); p.li++ {
		l := p.lines[p.li]
		if t := strings.TrimLeft(l, " \t"); t == "" || t[0] == '#' {
			continue
		}
		if isMarker(l, "---") {
			p.fail(p.li, 0, "more than one document (---) is not supported")
		}
		if isMarker(l, "...") {
			p.fail(p.li, 0, "the document end marker (...) is not supported")
		}
		return
	}
}

// indent returns the indentation of the current line, which is not blank.
func (p *parser) indent() int {
	l := p.lines[p.li]
	n := 0
	for n < len(l) && l[n] == ' ' {
		n++
	}
	if n < len(l) && l[n] == '\t' {
		p.fail(p.li, n, "tabs are not allowed in indentation; use spaces")
	}
	return n
}

// isSeqEntry reports whether s starts a block sequence entry.
func isSeqEntry(s string) bool {
	return s == "-" || strings.HasPrefix(s, "- ") || strings.HasPrefix(s, "-\t")
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' }

// parseBlockAt parses the node that starts at byte col of the current line.
// Lines that continue it are indented to col. parent is the indentation of
// the enclosing block (-1 at the top), which bounds block scalars.
func (p *parser) parseBlockAt(col, parent int) *node {
	rest := p.lines[p.li][col:]
	switch {
	case isSeqEntry(rest):
		return p.parseSeq(col)
	case rest[0] == '[' || rest[0] == '{':
		p.ci = col
		n := p.flowNode(p.li, col)
		p.endLine()
		return n
	case rest[0] == '|' || rest[0] == '>':
		return p.parseBlockScalar(col, parent)
	}
	if _, _, ok := p.scanKey(col); ok {
		return p.parseMap(col)
	}
	n, end := p.inlineScalar(col)
	p.ci = end
	p.endLine()
	return n
}

// parseSeq parses a block sequence whose first "-" is at byte col of the
// current line.
func (p *parser) parseSeq(col int) *node {
	n := &node{kind: seqNode}
	n.line, n.col = p.pos(p.li, col)
	for first := true; ; first = false {
		if !first {
			p.skipBlank()
			if p.eof() {
				break
			}
			ind := p.indent()
			if ind < col {
				break
			}
			if ind > col {
				p.fail(p.li, ind, "unexpected indentation")
			}
			if !isSeqEntry(p.lines[p.li][col:]) {
				break // a key of the mapping that holds this list
			}
		}
		l := p.lines[p.li]
		q := col + 1
		for q < len(l) && isSpace(l[q]) {
			q++
		}
		if q == len(l) || l[q] == '#' {
			dashLine := p.li
			p.li++
			p.skipBlank()
			if p.eof() || p.indent() <= col {
				item := &node{kind: scalarNode, null: true}
				item.line, item.col = p.pos(dashLine, col)
				n.items = append(n.items, item)
				continue
			}
			n.items = append(n.items, p.parseBlockAt(p.indent(), col))
			continue
		}
		n.items = append(n.items, p.parseBlockAt(q, col))
	}
	return n
}

// parseMap parses a block mapping whose first key is at byte col of the
// current line.
func (p *parser) parseMap(col int) *node {
	n := &node{kind: mapNode}
	n.line, n.col = p.pos(p.li, col)
	seen := map[string]*node{}
	for first := true; ; first = false {
		if !first {
			p.skipBlank()
			if p.eof() {
				break
			}
			ind := p.indent()
			if ind < col {
				break
			}
			if ind > col {
				if _, _, ok := p.scanKey(ind); ok {
					p.fail(p.li, ind, "this key is indented more than the key before it")
				}
				p.fail(p.li, ind, "unexpected indentation (a value that goes on over several lines needs | or >)")
			}
		}
		if isSeqEntry(p.lines[p.li][col:]) {
			p.fail(p.li, col, "expected a key here, not a list item")
		}
		key, after, ok := p.scanKey(col)
		if !ok {
			p.fail(p.li, col, "expected a key (key: value)")
		}
		if first := seen[key.value]; first != nil {
			p.fail(key.line-1, col, "duplicate key %q (first at line %d)", key.value, first.line)
		}
		seen[key.value] = key
		n.keys = append(n.keys, key)
		n.vals = append(n.vals, p.mapValue(after, col, key))
	}
	return n
}

// scanKey reads "key:" at byte i of the current line. It returns the key
// and the byte after the colon, or ok false if the line has no key there.
func (p *parser) scanKey(i int) (key *node, after int, ok bool) {
	l := p.lines[p.li]
	if l[i] == '"' || l[i] == '\'' {
		v, end := p.quoted(p.li, i)
		j := end
		for j < len(l) && isSpace(l[j]) {
			j++
		}
		if j < len(l) && l[j] == ':' && (j+1 == len(l) || isSpace(l[j+1])) {
			k := &node{kind: scalarNode, value: v, style: singleQuoted}
			if l[i] == '"' {
				k.style = doubleQuoted
			}
			k.line, k.col = p.pos(p.li, i)
			return k, j + 1, true
		}
		return nil, 0, false
	}
	switch l[i] {
	case '[', '{', '|', '>', '#':
		return nil, 0, false
	}
	for j := i; j < len(l); j++ {
		switch {
		case l[j] == '#' && j > i && isSpace(l[j-1]):
			return nil, 0, false
		case l[j] == ':' && (j+1 == len(l) || isSpace(l[j+1])):
			k := &node{kind: scalarNode, value: strings.TrimRight(l[i:j], " \t")}
			k.line, k.col = p.pos(p.li, i)
			p.checkPlainStart(p.li, i)
			if k.value == "" {
				p.fail(p.li, i, "empty key")
			}
			return k, j + 1, true
		}
	}
	return nil, 0, false
}

// mapValue parses the value after "key:", which ends at byte i of the
// current line. col is the mapping's indentation.
func (p *parser) mapValue(i, col int, key *node) *node {
	l := p.lines[p.li]
	for i < len(l) && isSpace(l[i]) {
		i++
	}
	if i == len(l) || l[i] == '#' {
		keyLine := p.li
		p.li++
		p.skipBlank()
		if !p.eof() {
			ind := p.indent()
			if ind > col {
				return p.parseBlockAt(ind, col)
			}
			if ind == col && isSeqEntry(p.lines[p.li][ind:]) {
				return p.parseSeq(ind)
			}
		}
		n := &node{kind: scalarNode, null: true}
		n.line, n.col = p.pos(keyLine, i)
		return n
	}
	switch rest := l[i:]; {
	case rest[0] == '|' || rest[0] == '>':
		return p.parseBlockScalar(i, col)
	case rest[0] == '[' || rest[0] == '{':
		p.ci = i
		n := p.flowNode(p.li, i)
		p.endLine()
		return n
	case isSeqEntry(rest):
		p.fail(p.li, i, "a list cannot start on the line of its key %q; start it on the next line", key.value)
	}
	n, end := p.inlineScalar(i)
	p.ci = end
	p.endLine()
	return n
}

// endLine checks that the rest of the current line, from p.ci, is empty or
// a comment, and moves to the next line.
func (p *parser) endLine() {
	l := p.lines[p.li]
	j := p.ci
	for j < len(l) && isSpace(l[j]) {
		j++
	}
	if j < len(l) && !(l[j] == '#' && (j == 0 || isSpace(l[j-1]))) {
		p.fail(p.li, j, "unexpected text %q after the value", strings.TrimSpace(l[j:]))
	}
	p.li++
	p.ci = 0
}

// pos converts a line index and byte offset to a 1-based line and column.
func (p *parser) pos(li, i int) (line, col int) {
	l := p.lines[li]
	return li + 1, utf8.RuneCountInString(l[:min(i, len(l))]) + 1
}

// checkPlainStart rejects the characters that cannot start a plain scalar,
// with a message for the YAML features they would start.
func (p *parser) checkPlainStart(li, i int) {
	l := p.lines[li]
	c := l[i]
	next := byte(' ')
	if i+1 < len(l) {
		next = l[i+1]
	}
	switch {
	case c == '&':
		p.fail(li, i, "anchors (&) are not supported; if this is text, put it in quotes")
	case c == '*':
		p.fail(li, i, "aliases (*) are not supported; if this is text, put it in quotes")
	case c == '!':
		p.fail(li, i, "tags (!) are not supported; if this is text, put it in quotes")
	case c == '?' && isSpace(next):
		p.fail(li, i, "complex keys (?) are not supported")
	case c == '%' || c == '@' || c == '`':
		p.fail(li, i, "a value cannot start with %q; put it in quotes", c)
	case c == ',' || c == ']' || c == '}':
		p.fail(li, i, "unexpected %q", c)
	}
}

// inlineScalar reads a quoted or plain scalar in block context at byte i of
// the current line. It returns the node and the byte after it.
func (p *parser) inlineScalar(i int) (*node, int) {
	l := p.lines[p.li]
	n := &node{kind: scalarNode}
	n.line, n.col = p.pos(p.li, i)
	if l[i] == '"' || l[i] == '\'' {
		v, end := p.quoted(p.li, i)
		n.value, n.style = v, singleQuoted
		if l[i] == '"' {
			n.style = doubleQuoted
		}
		return n, end
	}
	p.checkPlainStart(p.li, i)
	end := len(l)
	for j := i + 1; j < len(l); j++ {
		if l[j] == '#' && isSpace(l[j-1]) {
			end = j
			break
		}
	}
	v := strings.TrimRight(l[i:end], " \t")
	if k := strings.Index(v, ": "); k >= 0 || strings.HasSuffix(v, ":") {
		if k < 0 {
			k = len(v) - 1
		}
		p.fail(p.li, i+k, "unexpected ': ' inside a value; put the value in quotes")
	}
	n.value = v
	n.null = isNull(v)
	return n, i + len(v)
}

func isNull(v string) bool {
	return v == "~" || v == "null" || v == "Null" || v == "NULL"
}

// quoted reads a quoted scalar that starts at byte i of line li. It
// returns its value and the byte after the closing quote.
func (p *parser) quoted(li, i int) (string, int) {
	l := p.lines[li]
	q := l[i]
	var b strings.Builder
	j := i + 1
	for j < len(l) {
		c := l[j]
		switch {
		case c == q && q == '\'':
			if j+1 < len(l) && l[j+1] == '\'' {
				b.WriteByte('\'')
				j += 2
				continue
			}
			return b.String(), j + 1
		case c == q:
			return b.String(), j + 1
		case c == '\\' && q == '"':
			j = p.escape(li, j, &b)
			continue
		}
		b.WriteByte(c)
		j++
	}
	p.fail(li, i, "unterminated string; quoted strings must end on the same line (use | or > for text over several lines)")
	return "", 0
}

// escape decodes the escape sequence at byte j (a backslash) of line li
// into b and returns the byte after it.
func (p *parser) escape(li, j int, b *strings.Builder) int {
	l := p.lines[li]
	if j+1 >= len(l) {
		p.fail(li, j, "unterminated string; quoted strings must end on the same line (use | or > for text over several lines)")
	}
	simple := map[byte]string{
		'0': "\x00", 'a': "\a", 'b': "\b", 't': "\t", '\t': "\t", 'n': "\n",
		'v': "\v", 'f': "\f", 'r': "\r", 'e': "\x1b", ' ': " ", '"': "\"",
		'/': "/", '\\': "\\", 'N': "\u0085", '_': " ", 'L': " ",
		'P': " ",
	}
	c := l[j+1]
	if s, ok := simple[c]; ok {
		b.WriteString(s)
		return j + 2
	}
	width := map[byte]int{'x': 2, 'u': 4, 'U': 8}[c]
	if width == 0 {
		p.fail(li, j, "unknown escape sequence \\%c", c)
	}
	hex := func(at int) rune {
		if at+width > len(l) {
			p.fail(li, j, "escape \\%c needs %d hex digits", c, width)
		}
		v, err := strconv.ParseUint(l[at:at+width], 16, 32)
		if err != nil {
			p.fail(li, j, "escape \\%c needs %d hex digits", c, width)
		}
		return rune(v)
	}
	r := hex(j + 2)
	end := j + 2 + width
	// A JSON surrogate pair: 😀.
	if c == 'u' && utf16.IsSurrogate(r) && end+6 <= len(l) && l[end] == '\\' && l[end+1] == 'u' {
		if r2, err := strconv.ParseUint(l[end+2:end+6], 16, 32); err == nil {
			if d := utf16.DecodeRune(r, rune(r2)); d != utf8.RuneError {
				r, end = d, end+6
			}
		}
	}
	if !utf8.ValidRune(r) {
		p.fail(li, j, "escape \\%c is not a valid character", c)
	}
	b.WriteRune(r)
	return end
}

// parseBlockScalar parses a | or > scalar whose indicator is at byte i of
// the current line. parent is the indentation of the enclosing block.
func (p *parser) parseBlockScalar(i, parent int) *node {
	l := p.lines[p.li]
	n := &node{kind: scalarNode, style: literalStyle}
	n.line, n.col = p.pos(p.li, i)
	if l[i] == '>' {
		n.style = foldedStyle
	}
	chomp, explicit := byte(0), 0
	j := i + 1
indicators:
	for ; j < len(l) && j < i+3; j++ {
		switch c := l[j]; {
		case (c == '-' || c == '+') && chomp == 0:
			chomp = c
		case c >= '1' && c <= '9' && explicit == 0:
			explicit = int(c - '0')
		default:
			break indicators
		}
	}
	p.ci = j
	if j < len(l) && !isSpace(l[j]) {
		p.fail(p.li, j, "unexpected %q after the block scalar indicator", l[j])
	}
	p.endLine()

	content := -1
	if explicit > 0 {
		content = max(parent, 0) + explicit
	}
	var lines []string
	for ; p.li < len(p.lines); p.li++ {
		l := p.lines[p.li]
		ind := 0
		for ind < len(l) && l[ind] == ' ' {
			ind++
		}
		if strings.TrimLeft(l, " \t") == "" {
			if content >= 0 && len(l) > content {
				lines = append(lines, l[content:])
			} else {
				lines = append(lines, "")
			}
			continue
		}
		if content < 0 {
			if ind <= parent {
				break
			}
			content = ind
		}
		if ind < content {
			break
		}
		lines = append(lines, l[content:])
	}
	trailing := 0
	for len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
		trailing++
	}
	var body string
	if n.style == literalStyle {
		body = strings.Join(lines, "\n")
	} else {
		body = fold(lines)
	}
	switch {
	case chomp == '-' || len(lines) == 0 && chomp != '+':
	case chomp == '+':
		body += strings.Repeat("\n", 1+trailing)
	default:
		body += "\n"
	}
	n.value = body
	return n
}

// fold joins the lines of a folded scalar: a line break between two text
// lines becomes a space, blank lines become line breaks, and lines that are
// indented more keep their line breaks.
func fold(lines []string) string {
	var b strings.Builder
	const (
		none = iota
		text
		more
	)
	last, blank := none, 0
	for _, l := range lines {
		if l == "" {
			blank++
			continue
		}
		kind := text
		if isSpace(l[0]) {
			kind = more
		}
		switch {
		case last == none:
			b.WriteString(strings.Repeat("\n", blank))
		case last == text && kind == text && blank == 0:
			b.WriteByte(' ')
		case last == text && kind == text:
			b.WriteString(strings.Repeat("\n", blank))
		default:
			b.WriteString(strings.Repeat("\n", blank+1))
		}
		b.WriteString(l)
		last, blank = kind, 0
	}
	return b.String()
}

// Flow collections. The cursor is (p.li, p.ci) and may cross lines.

// flowSpace skips spaces, comments and line ends inside a flow collection
// opened at (oli, oci).
func (p *parser) flowSpace(oli, oci int) {
	for {
		if p.li >= len(p.lines) {
			p.fail(oli, oci, "%q is never closed", p.lines[oli][oci])
		}
		l := p.lines[p.li]
		for p.ci < len(l) && isSpace(l[p.ci]) {
			p.ci++
		}
		if p.ci < len(l) && l[p.ci] == '#' && (p.ci == 0 || isSpace(l[p.ci-1])) {
			p.ci = len(l)
		}
		if p.ci < len(l) {
			return
		}
		p.li++
		p.ci = 0
		if p.li < len(p.lines) && p.ci == 0 && (isMarker(p.lines[p.li], "---") || isMarker(p.lines[p.li], "...")) {
			p.fail(oli, oci, "%q is never closed", p.lines[oli][oci])
		}
	}
}

func (p *parser) cur() byte { return p.lines[p.li][p.ci] }

// flowNode parses a node inside (or starting) a flow collection, at
// (p.li, p.ci). (oli, oci) is the outer collection, for error messages.
func (p *parser) flowNode(oli, oci int) *node {
	li, ci := p.li, p.ci
	switch c := p.cur(); c {
	case '[':
		n := &node{kind: seqNode}
		n.line, n.col = p.pos(li, ci)
		p.ci++
		for {
			p.flowSpace(li, ci)
			if p.cur() == ']' {
				p.ci++
				return n
			}
			n.items = append(n.items, p.flowNode(li, ci))
			p.flowSpace(li, ci)
			switch p.cur() {
			case ',':
				p.ci++
			case ']':
				p.ci++
				return n
			default:
				p.fail(p.li, p.ci, "expected ',' or ']' in the list opened at %d:%d", n.line, n.col)
			}
		}
	case '{':
		n := &node{kind: mapNode}
		n.line, n.col = p.pos(li, ci)
		seen := map[string]*node{}
		p.ci++
		for {
			p.flowSpace(li, ci)
			if p.cur() == '}' {
				p.ci++
				return n
			}
			if c := p.cur(); c == '[' || c == '{' {
				p.fail(p.li, p.ci, "complex keys are not supported; keys must be strings")
			}
			keyAt := p.ci
			key := p.flowScalar()
			p.flowSpace(li, ci)
			if p.cur() != ':' {
				p.fail(p.li, p.ci, "expected ':' after the key %q (put a space after ':')", key.value)
			}
			p.ci++
			if first := seen[key.value]; first != nil {
				p.fail(key.line-1, keyAt, "duplicate key %q (first at line %d)", key.value, first.line)
			}
			seen[key.value] = key
			p.flowSpace(li, ci)
			var v *node
			if c := p.cur(); c == ',' || c == '}' {
				v = &node{kind: scalarNode, null: true}
				v.line, v.col = p.pos(p.li, p.ci)
			} else {
				v = p.flowNode(li, ci)
			}
			n.keys = append(n.keys, key)
			n.vals = append(n.vals, v)
			p.flowSpace(li, ci)
			switch p.cur() {
			case ',':
				p.ci++
			case '}':
				p.ci++
				return n
			default:
				p.fail(p.li, p.ci, "expected ',' or '}' in the mapping opened at %d:%d", n.line, n.col)
			}
		}
	}
	return p.flowScalar()
}

// flowScalar reads a quoted or plain scalar inside a flow collection.
func (p *parser) flowScalar() *node {
	l := p.lines[p.li]
	n := &node{kind: scalarNode}
	n.line, n.col = p.pos(p.li, p.ci)
	if c := l[p.ci]; c == '"' || c == '\'' {
		v, end := p.quoted(p.li, p.ci)
		n.value, n.style = v, singleQuoted
		if c == '"' {
			n.style = doubleQuoted
		}
		p.ci = end
		return n
	}
	p.checkPlainStart(p.li, p.ci)
	if c := l[p.ci]; c == '|' || c == '>' {
		p.fail(p.li, p.ci, "block scalars (| and >) cannot be used inside [ ] or { }")
	}
	start, j := p.ci, p.ci
scan:
	for ; j < len(l); j++ {
		switch c := l[j]; c {
		case '$':
			// ${VAR} is one unit, so that its braces do not end the
			// scalar: { every: ${INTERVAL} } works without quotes.
			if j+1 < len(l) && l[j+1] == '{' {
				if k := strings.IndexByte(l[j:], '}'); k > 0 {
					j += k
				}
			}
		case ',', '[', ']', '{', '}':
			break scan
		case ':':
			if j+1 == len(l) || strings.IndexByte(" \t,[]{}", l[j+1]) >= 0 {
				break scan
			}
		case '#':
			if j > start && isSpace(l[j-1]) {
				break scan
			}
		}
	}
	n.value = strings.TrimRight(l[start:j], " \t")
	if n.value == "" {
		p.fail(p.li, start, "expected a value")
	}
	n.null = isNull(n.value)
	p.ci = start + len(n.value)
	return n
}
