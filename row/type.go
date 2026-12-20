package row

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

// Type is the full type of a value: its kind, the precision and scale of a
// decimal, and the parts of a nested kind. A column of a nested kind keeps
// its type as text (Column.Nested); ParseType reads it back.
type Type struct {
	Kind Kind
	// Precision and Scale make a KindDecimal type DECIMAL(Precision, Scale).
	Precision, Scale int
	// Elem is the element type of an array and the value type of a map.
	Elem *Type
	// Key is the key type of a map. It is a string for now.
	Key *Type
	// Fields are the fields of a struct, in order.
	Fields []FieldType
}

// FieldType is one field of a struct type.
type FieldType struct {
	Name string
	Type Type
}

// Field returns the position and the type of the field with exactly this
// name, and false when the struct type has none.
func (typ Type) Field(name string) (int, Type, bool) {
	for index, field := range typ.Fields {
		if field.Name == name {
			return index, field.Type, true
		}
	}
	return 0, Type{}, false
}

// String returns the canonical text of the type, such as
// "struct<id:int,tags:array<string>>": the kind names of Kind, decimal(p,s),
// and field names in backquotes when they are not plain words.
func (typ Type) String() string { return string(typ.appendText(nil, false)) }

// SQL returns the type as SQL, such as STRUCT<id: BIGINT, tags: ARRAY<STRING>>.
func (typ Type) SQL() string { return string(typ.appendText(nil, true)) }

// sqlNames are the SQL names of the scalar kinds.
var sqlNames = [numKinds]string{"NULL", "BOOLEAN", "BIGINT", "DOUBLE", "STRING", "BINARY", "TIMESTAMP", "DATE", "DECIMAL", "ARRAY", "STRUCT", "MAP"}

func (typ Type) appendText(dst []byte, sql bool) []byte {
	name := typ.Kind.String()
	if sql && typ.Kind.Valid() {
		name = sqlNames[typ.Kind]
	}
	switch typ.Kind {
	case KindDecimal:
		return fmt.Appendf(dst, "%s(%d,%d)", name, typ.Precision, typ.Scale)
	case KindArray:
		dst = append(append(dst, name...), '<')
		return append(typ.part(typ.Elem).appendText(dst, sql), '>')
	case KindMap:
		dst = append(append(dst, name...), '<')
		dst = typ.part(typ.Key).appendText(dst, sql)
		dst = append(dst, ',')
		if sql {
			dst = append(dst, ' ')
		}
		return append(typ.part(typ.Elem).appendText(dst, sql), '>')
	case KindStruct:
		dst = append(append(dst, name...), '<')
		for index, field := range typ.Fields {
			if index > 0 {
				dst = append(dst, ',')
				if sql {
					dst = append(dst, ' ')
				}
			}
			dst = appendFieldName(dst, field.Name)
			dst = append(dst, ':')
			if sql {
				dst = append(dst, ' ')
			}
			dst = field.Type.appendText(dst, sql)
		}
		return append(dst, '>')
	}
	return append(dst, name...)
}

// part returns *part, or a NULL type when part is nil.
func (Type) part(part *Type) Type {
	if part == nil {
		return Type{}
	}
	return *part
}

// appendFieldName appends a field name, in backquotes when it is not a
// plain word (a letter or _, then letters, digits or _).
func appendFieldName(dst []byte, name string) []byte {
	if plainWord(name) {
		return append(dst, name...)
	}
	return append(append(append(dst, '`'), strings.ReplaceAll(name, "`", "``")...), '`')
}

func plainWord(name string) bool {
	for index, char := range name {
		if !(char == '_' || unicode.IsLetter(char) || (index > 0 && unicode.IsDigit(char))) {
			return false
		}
	}
	return name != ""
}

// ParseType reads the canonical text of a type, as Type.String writes it.
// Kind names are matched without regard to case.
func ParseType(text string) (Type, error) {
	reader := typeReader{text: text}
	typ := reader.readType(0)
	reader.end()
	if reader.err != nil {
		return Type{}, fmt.Errorf("row: type %q: %w", text, reader.err)
	}
	return typ, nil
}

// ParseDDL reads a type written in SQL, as the schema of from_json is: a
// list of fields such as "a INT, b ARRAY<STRING>", which is a struct, or
// one type such as "ARRAY<INT>", "MAP<STRING, BIGINT>" or
// "STRUCT<a: INT, b: STRING>". The names are SQL's: BIGINT, INT, SMALLINT,
// TINYINT, DOUBLE, DECIMAL(p, s) (DECIMAL alone is DECIMAL(10, 0)),
// STRING, VARCHAR(n), CHAR(n), BINARY, BOOLEAN, DATE and TIMESTAMP. FLOAT
// and REAL are refused, as in a CAST: Spark reads them as 4-byte floats.
// Map keys must be strings.
func ParseDDL(text string) (Type, error) {
	reader := typeReader{text: text, sql: true}
	if reader.fieldList() {
		typ := Type{Kind: KindStruct, Fields: reader.readFields(0, 0)}
		reader.end()
		if reader.err != nil {
			return Type{}, reader.err
		}
		return typ, nil
	}
	typ := reader.readType(0)
	reader.end()
	if reader.err != nil {
		return Type{}, reader.err
	}
	return typ, nil
}

// typeReader reads a type from text, and keeps the first error.
type typeReader struct {
	text   string
	offset int
	sql    bool // SQL names (ParseDDL), not kind names (ParseType)
	err    error
}

func (reader *typeReader) fail(format string, args ...any) {
	if reader.err == nil {
		reader.err = fmt.Errorf(format, args...)
	}
}

func (reader *typeReader) space() {
	for reader.offset < len(reader.text) && unicode.IsSpace(rune(reader.text[reader.offset])) {
		reader.offset++
	}
}

// peek returns the next character after spaces, or 0 at the end.
func (reader *typeReader) peek() byte {
	reader.space()
	if reader.offset >= len(reader.text) {
		return 0
	}
	return reader.text[reader.offset]
}

func (reader *typeReader) accept(char byte) bool {
	if reader.peek() == char {
		reader.offset++
		return true
	}
	return false
}

func (reader *typeReader) expect(char byte) {
	if !reader.accept(char) {
		reader.fail("expected %q at %s", char, reader.where())
	}
}

// where describes the place the reader is at, for errors.
func (reader *typeReader) where() string {
	if reader.offset >= len(reader.text) {
		return "the end"
	}
	rest := reader.text[reader.offset:]
	if len(rest) > 20 {
		rest = rest[:20] + "..."
	}
	return strconv.Quote(rest)
}

func (reader *typeReader) end() {
	if reader.peek() != 0 {
		reader.fail("unexpected %s", reader.where())
	}
}

// word reads a plain word, or "" when there is none.
func (reader *typeReader) word() string {
	reader.space()
	start := reader.offset
	for reader.offset < len(reader.text) {
		char := rune(reader.text[reader.offset])
		if char != '_' && !unicode.IsLetter(char) && !unicode.IsDigit(char) && char < 0x80 {
			break
		}
		reader.offset++
	}
	return reader.text[start:reader.offset]
}

// name reads a field name: a word, or text in backquotes, where two
// backquotes stand for one.
func (reader *typeReader) name() string {
	if !reader.accept('`') {
		name := reader.word()
		if name == "" {
			reader.fail("expected a field name at %s", reader.where())
		}
		return name
	}
	var name strings.Builder
	for reader.offset < len(reader.text) {
		char := reader.text[reader.offset]
		reader.offset++
		if char != '`' {
			name.WriteByte(char)
			continue
		}
		if reader.offset < len(reader.text) && reader.text[reader.offset] == '`' {
			name.WriteByte('`')
			reader.offset++
			continue
		}
		if name.Len() == 0 {
			reader.fail("a field name is empty")
		}
		return name.String()
	}
	reader.fail("a quoted field name has no closing `")
	return ""
}

// fieldList reports whether the text is a list of fields (name type, ...)
// and not one type: a first word followed by another word or a backquote.
func (reader *typeReader) fieldList() bool {
	probe := typeReader{text: reader.text, sql: true}
	if probe.accept('`') {
		return true
	}
	if probe.word() == "" {
		return false
	}
	next := probe.peek()
	return next == '`' || next == ':' || next == '_' || (next < 0x80 && unicode.IsLetter(rune(next)))
}

// readFields reads fields up to the closing character (0 for the end of
// the text).
func (reader *typeReader) readFields(depth int, closing byte) []FieldType {
	var fields []FieldType
	if closing != 0 && reader.peek() == closing {
		return fields
	}
	for reader.err == nil {
		name := reader.name()
		if !reader.sql {
			reader.expect(':')
		} else {
			reader.accept(':')
		}
		typ := reader.readType(depth + 1)
		if reader.sql && reader.peek() != ',' && reader.peek() != closing {
			// NOT NULL and COMMENT '...' follow a field in Spark's DDL.
			reader.fail("unexpected %s after field %s; only a name and a type are read", reader.where(), name)
		}
		for _, earlier := range fields {
			if earlier.Name == name {
				reader.fail("field %s is repeated", name)
			}
		}
		fields = append(fields, FieldType{Name: name, Type: typ})
		if !reader.accept(',') {
			break
		}
	}
	return fields
}

// readType reads one type, depth types inside the outermost.
func (reader *typeReader) readType(depth int) Type {
	if depth >= MaxNestedDepth {
		reader.fail("types are nested more than %d deep", MaxNestedDepth)
		return Type{}
	}
	word := reader.word()
	if word == "" {
		reader.fail("expected a type at %s", reader.where())
		return Type{}
	}
	upper := strings.ToUpper(word)
	switch upper {
	case "ARRAY":
		reader.expect('<')
		elem := reader.readType(depth + 1)
		reader.expect('>')
		return Type{Kind: KindArray, Elem: &elem}
	case "MAP":
		reader.expect('<')
		key := reader.readType(depth + 1)
		reader.expect(',')
		elem := reader.readType(depth + 1)
		reader.expect('>')
		if reader.err == nil && key.Kind != KindString {
			reader.fail("a map key must be a string, not %s", key.SQL())
		}
		return Type{Kind: KindMap, Key: &key, Elem: &elem}
	case "STRUCT":
		reader.expect('<')
		fields := reader.readFields(depth, '>')
		reader.expect('>')
		return Type{Kind: KindStruct, Fields: fields}
	case "DECIMAL", "NUMERIC", "DEC":
		typ := Type{Kind: KindDecimal, Precision: 10}
		if reader.accept('(') {
			typ.Precision = reader.number()
			typ.Scale = 0
			if reader.accept(',') {
				typ.Scale = reader.number()
			}
			reader.expect(')')
		} else if !reader.sql {
			reader.fail("decimal needs a precision and a scale")
		}
		if reader.err == nil && (typ.Precision < 1 || typ.Precision > MaxDecimalPrecision || typ.Scale > typ.Precision) {
			reader.fail("DECIMAL(%d, %d) is not a type: the precision is 1 to %d and the scale 0 to the precision", typ.Precision, typ.Scale, MaxDecimalPrecision)
		}
		return typ
	}
	if !reader.sql {
		kind, err := ParseKind(word)
		if err != nil || kind.Nested() || kind == KindNull {
			reader.fail("unknown type %s", word)
		}
		return Type{Kind: kind}
	}
	switch upper {
	case "TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT", "LONG", "BYTE", "SHORT":
		return Type{Kind: KindInt}
	case "DOUBLE":
		return Type{Kind: KindFloat}
	case "FLOAT", "REAL":
		reader.fail("type %s is not supported: Spark reads it as a 4-byte float and other SQL dialects as 8 bytes; write DOUBLE for an 8-byte float, or DECIMAL(p, s) for exact numbers", upper)
		return Type{}
	case "STRING", "VARCHAR", "CHAR":
		if upper != "STRING" && reader.accept('(') {
			reader.number()
			reader.expect(')')
		}
		return Type{Kind: KindString}
	case "BINARY":
		return Type{Kind: KindBytes}
	case "BOOLEAN", "BOOL":
		return Type{Kind: KindBool}
	case "DATE":
		return Type{Kind: KindDate}
	case "TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ":
		return Type{Kind: KindTimestamp}
	}
	reader.fail("type %s is not supported; use BIGINT, DOUBLE, DECIMAL(p, s), STRING, BOOLEAN, BINARY, DATE, TIMESTAMP, ARRAY<...>, MAP<STRING, ...> or STRUCT<...>", word)
	return Type{}
}

// number reads a whole number.
func (reader *typeReader) number() int {
	word := reader.word()
	value, err := strconv.Atoi(word)
	if err != nil || value < 0 {
		reader.fail("expected a number, not %q", word)
	}
	return value
}

// Type returns the full type of the column.
func (column Column) Type() Type {
	if column.Kind.Nested() {
		typ, err := ParseType(column.Nested)
		if err == nil {
			return typ
		}
	}
	return Type{Kind: column.Kind, Precision: column.Precision, Scale: column.Scale}
}

// WithType returns the column with the kind, precision, scale and nested
// type of typ.
func (column Column) WithType(typ Type) Column {
	column.Kind, column.Precision, column.Scale, column.Nested = typ.Kind, typ.Precision, typ.Scale, ""
	if typ.Kind.Nested() {
		column.Nested = typ.String()
	}
	return column
}
