package plan

import (
	"encoding/base64"
	"encoding/json/jsontext"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// Arrays, structs and maps (ADR-0044): field access, subscripts, from_json
// and to_json. The generators (explode) are in generate.go.

// Field reads a field of a struct: X.Name. A reference t.f, where t is a
// struct column and not a table, is a Col that binds as a field too.
type Field struct {
	Struct Expr
	Name   string
}

// Subscript reads an element of an array, counted from 0, or the value of
// a key of a map: X[Key]. It is NULL when the element or key is missing.
type Subscript struct {
	Collection, Key Expr
}

func (Field) expr()     {}
func (Subscript) expr() {}

// String implements Expr.
func (field Field) String() string { return str(field.Struct) + "." + quoteIdent(field.Name) }

// String implements Expr.
func (subscript Subscript) String() string {
	return str(subscript.Collection) + "[" + str(subscript.Key) + "]"
}

// typeOf returns the planner's type of a row type.
func typeOf(typ row.Type) exprType {
	out := exprType{kind: typ.Kind}
	switch {
	case typ.Kind == row.KindDecimal:
		out.decimal = decimalType{precision: typ.Precision, scale: typ.Scale}
	case typ.Kind.Nested():
		out.nested = typ.String()
	}
	return out
}

// rowType returns the row type of a type. A nested type's text was made
// by row.Type.String, so it reads back.
func (typ exprType) rowType() row.Type {
	if typ.kind.Nested() {
		if parsed, err := row.ParseType(typ.nested); err == nil {
			return parsed
		}
	}
	return row.Type{Kind: typ.kind, Precision: typ.decimal.precision, Scale: typ.decimal.scale}
}

// typed returns b with the type typ.
func (bound bexpr) typed(typ exprType) bexpr {
	bound.kind, bound.decimal, bound.nested = typ.kind, typ.decimal, typ.nested
	return bound
}

func (binder exprBinder) field(expression Field) (bexpr, error) {
	inner, err := binder.bind(expression.Struct)
	if err != nil {
		return bexpr{}, err
	}
	return fieldOf(inner, expression.Name, expression.String())
}

// fieldOf binds field name of the struct expression x; text is the whole
// expression as written.
func fieldOf(inner bexpr, name, text string) (bexpr, error) {
	if inner.kind != row.KindStruct {
		return bexpr{}, bindErr("%s: %s is %s, not a STRUCT, so it has no field %s", text, inner.text, inner.typ(), quoteIdent(name))
	}
	structType := inner.typ().rowType()
	_, fieldType, found := structType.Field(name)
	if !found {
		var names []string
		for _, field := range structType.Fields {
			names = append(names, field.Name)
		}
		msg := text + ": " + inner.text + " has no field " + quoteIdent(name)
		if suggest := closest(name, names); suggest != "" {
			msg += "; did you mean " + quoteIdent(suggest) + "?"
		}
		msg += " (fields: " + strings.Join(names, ", ") + ")"
		return bexpr{}, bindErr("%s", msg)
	}
	evaluate := inner.eval
	out := bexpr{col: -1, text: text, volatile: inner.volatile,
		eval: func(input row.Row) row.Value {
			value := evaluate(input)
			if value.Kind() != row.KindStruct {
				return vNull
			}
			field, _ := value.Field(name)
			return field
		}}
	return folded(out.typed(typeOf(fieldType)), inner), nil
}

func (binder exprBinder) subscript(expression Subscript) (bexpr, error) {
	inner, err := binder.bind(expression.Collection)
	if err != nil {
		return bexpr{}, err
	}
	key, err := binder.bind(expression.Key)
	if err != nil {
		return bexpr{}, err
	}
	return collectionAccess(inner, key, expression.String(), false)
}

func bindSize(call Call, args []bexpr) (bexpr, error) {
	if err := need(call, args, 0, "an ARRAY or a MAP", collectionKind); err != nil {
		return bexpr{}, err
	}
	evaluate := args[0].eval
	return bexpr{kind: row.KindInt, eval: func(input row.Row) row.Value {
		value := evaluate(input)
		if value.IsNull() {
			return vNull
		}
		return row.Int(int64(value.Len()))
	}}, nil
}

func collectionKind(kind row.Kind) bool { return kind == row.KindArray || kind == row.KindMap }

func bindElementAt(call Call, args []bexpr) (bexpr, error) {
	if !collectionKind(args[0].kind) {
		return bexpr{}, bindErr("%s: element_at needs an ARRAY or a MAP", call)
	}
	return collectionAccess(args[0], args[1], call.String(), true)
}

func collectionAccess(inner, key bexpr, text string, oneBased bool) (bexpr, error) {
	evaluate, keyOf := inner.eval, key.eval
	out := bexpr{col: -1, text: text, volatile: inner.volatile || key.volatile}
	switch inner.kind {
	case row.KindArray:
		if key.kind != row.KindInt && key.kind != row.KindNull {
			return bexpr{}, bindErr("%s: an array index must be a BIGINT, but %s is %s", text, key.text, key.typ())
		}
		readers := inner.arrayReaders
		out.eval = func(input row.Row) row.Value {
			// Evaluate all elements before the index, even for a missing
			// position. An unselected expression may still raise an error.
			var value row.Value
			var local [8]row.Value
			var elements []row.Value
			if readers != nil {
				elements = readElements(local[:0], readers, input)
			} else {
				value = evaluate(input)
			}
			index := keyOf(input)
			if index.Kind() != row.KindInt || (readers == nil && value.Kind() != row.KindArray) {
				return vNull
			}
			count := len(elements)
			if readers == nil {
				count = value.Len()
			}
			position := index.Int()
			if oneBased {
				switch {
				case position == 0:
					dataflow.Raise(fmt.Errorf("%s: array indices start at 1", text))
				case position < 0:
					position += int64(count)
				default:
					position--
				}
			}
			if position < 0 || position >= int64(count) {
				return vNull
			}
			if readers != nil {
				return elements[position]
			}
			return value.Element(int(position))
		}
	case row.KindMap:
		if key.kind != row.KindString && key.kind != row.KindNull {
			return bexpr{}, bindErr("%s: a map key is a STRING, but %s is %s", text, key.text, key.typ())
		}
		out.eval = func(input row.Row) row.Value {
			value, wanted := evaluate(input), keyOf(input)
			if value.Kind() != row.KindMap || wanted.IsNull() {
				return vNull
			}
			found, _ := value.Lookup(wanted)
			return found
		}
	case row.KindStruct:
		if key.konst && key.val.Kind() == row.KindString {
			return fieldOf(inner, key.val.Str(), text)
		}
		return bexpr{}, bindErr("%s: a field of a STRUCT is named with a constant string, such as %s['name'], or with %s.name", text, inner.text, inner.text)
	default:
		return bexpr{}, bindErr("%s: %s is %s; [...] reads an ARRAY, a MAP or a STRUCT", text, inner.text, inner.typ())
	}
	elem := inner.typ().rowType().Elem
	if elem == nil {
		return bexpr{}, bindErr("%s: %s has no element type", text, inner.text)
	}
	return folded(out.typed(typeOf(*elem)), inner, key), nil
}

// bindFromJSON binds from_json(text, schema): the JSON text read into the
// type the schema, a constant string, declares (row.ParseDDL).
func bindFromJSON(call Call, args []bexpr) (bexpr, error) {
	if err := need(call, args, 0, "a string", textKind); err != nil {
		return bexpr{}, err
	}
	schema, err := needConst(call, args, 1)
	if err != nil {
		return bexpr{}, err
	}
	if schema.Kind() != row.KindString {
		return bexpr{}, bindErr("%s: the schema must be a string such as 'a INT, b ARRAY<STRING>'", call)
	}
	typ, err := row.ParseDDL(schema.Str())
	if err != nil {
		return bexpr{}, bindErr("%s: the schema %s: %v", call, quoteString(schema.Str()), err)
	}
	if !typ.Kind.Nested() {
		return bexpr{}, bindErr("%s: the schema must be a list of fields, a STRUCT, an ARRAY or a MAP, not %s; use CAST for one value", call, typ.SQL())
	}
	evaluate := args[0].eval
	return bexpr{eval: func(input row.Row) row.Value {
		text, isText := toText(evaluate(input))
		if !isText {
			return vNull
		}
		return readJSON(text, typ)
	}}.typed(typeOf(typ)), nil
}

// bindToJSON binds to_json(x): an array, struct or map as JSON text, as the
// API writes it (row.Value.AppendJSON).
func bindToJSON(call Call, args []bexpr) (bexpr, error) {
	if err := need(call, args, 0, "an ARRAY, a STRUCT or a MAP", row.Kind.Nested); err != nil {
		return bexpr{}, err
	}
	evaluate := args[0].eval
	return bexpr{kind: row.KindString, eval: func(input row.Row) row.Value {
		value := evaluate(input)
		if value.IsNull() {
			return vNull
		}
		return row.String(string(value.AppendJSON(nil)))
	}}, nil
}

// jsonReader is a decoder kept for reuse, with the reader it reads from.
type jsonReader struct {
	source  strings.Reader
	decoder jsontext.Decoder
}

var jsonReaders = sync.Pool{New: func() any { return new(jsonReader) }}

// readJSON reads JSON text as a value of typ (see plans/development/
// 2026-12-20-nested-json.md, section 3). It is NULL when the text is not
// one valid JSON value.
func readJSON(text string, typ row.Type) row.Value {
	reader := jsonReaders.Get().(*jsonReader)
	defer jsonReaders.Put(reader)
	reader.source.Reset(text)
	reader.decoder.Reset(&reader.source, jsontext.AllowDuplicateNames(true))
	value, err := readJSONValue(&reader.decoder, typ)
	if err != nil {
		return vNull
	}
	if _, err := reader.decoder.ReadToken(); err != io.EOF {
		return vNull // more than one value
	}
	return value
}

// readJSONValue reads the next JSON value as a value of typ. A value of
// another shape is skipped and read as NULL; the error is for text that is
// not JSON.
func readJSONValue(decoder *jsontext.Decoder, typ row.Type) (row.Value, error) {
	next := decoder.PeekKind()
	switch {
	case next == 'n':
		_, err := decoder.ReadToken()
		return vNull, err
	case typ.Kind == row.KindStruct && next == '{':
		return readJSONStruct(decoder, typ)
	case typ.Kind == row.KindMap && next == '{':
		return readJSONMap(decoder, typ)
	case typ.Kind == row.KindArray && next == '[':
		return readJSONArray(decoder, typ)
	case typ.Kind == row.KindString && next != '"':
		raw, err := decoder.ReadValue()
		if err != nil {
			return vNull, err
		}
		if err := raw.Compact(); err != nil {
			return vNull, err
		}
		return row.String(string(raw)), nil
	case next == '{' || next == '[':
		return vNull, decoder.SkipValue()
	}
	token, err := decoder.ReadToken()
	if err != nil {
		return vNull, err
	}
	return scalarFromJSON(token, typ), nil
}

// scalarFromJSON reads a JSON string, number or boolean as a scalar of typ,
// or NULL when it does not fit.
func scalarFromJSON(token jsontext.Token, typ row.Type) row.Value {
	// The text of a string, unescaped, or of a number as written.
	text, kind := token.String(), token.Kind()
	quoted, number := kind == '"', kind == '0'
	switch typ.Kind {
	case row.KindString:
		return row.String(text)
	case row.KindBool:
		switch kind {
		case 't':
			return vTrue
		case 'f':
			return vFalse
		}
	case row.KindInt:
		if number {
			if value, err := strconv.ParseInt(text, 10, 64); err == nil {
				return row.Int(value)
			}
		}
	case row.KindFloat:
		if number || (quoted && (text == "NaN" || text == "Infinity" || text == "-Infinity")) {
			return castValue(row.String(text), row.KindFloat)
		}
	case row.KindDecimal:
		if number || quoted {
			if value, err := row.ParseDecimal(strings.TrimSpace(text), typ.Precision, typ.Scale); err == nil {
				return value
			}
		}
	case row.KindDate, row.KindTimestamp:
		if quoted {
			return castValue(row.String(text), typ.Kind)
		}
	case row.KindBytes:
		if quoted {
			if decoded, err := base64.StdEncoding.DecodeString(text); err == nil {
				return row.Bytes(decoded)
			}
		}
	}
	return vNull
}

func readJSONStruct(decoder *jsontext.Decoder, typ row.Type) (row.Value, error) {
	if _, err := decoder.ReadToken(); err != nil { // {
		return vNull, err
	}
	fields := make([]row.Field, len(typ.Fields))
	for index, field := range typ.Fields {
		fields[index].Name = field.Name
	}
	for decoder.PeekKind() != '}' {
		name, err := decoder.ReadToken()
		if err != nil {
			return vNull, err
		}
		index, fieldType, known := typ.Field(name.String())
		if !known {
			if err := decoder.SkipValue(); err != nil {
				return vNull, err
			}
			continue
		}
		// A repeated name: the last value wins.
		if fields[index].Value, err = readJSONValue(decoder, fieldType); err != nil {
			return vNull, err
		}
	}
	if _, err := decoder.ReadToken(); err != nil { // }
		return vNull, err
	}
	return row.Struct(fields...), nil
}

func readJSONMap(decoder *jsontext.Decoder, typ row.Type) (row.Value, error) {
	if _, err := decoder.ReadToken(); err != nil { // {
		return vNull, err
	}
	var keys, values []row.Value
	places := map[string]int{}
	for decoder.PeekKind() != '}' {
		name, err := decoder.ReadToken()
		if err != nil {
			return vNull, err
		}
		key := name.String() // before the next read voids the token
		value, err := readJSONValue(decoder, *typ.Elem)
		if err != nil {
			return vNull, err
		}
		if index, repeated := places[key]; repeated {
			values[index] = value // the last value wins
			continue
		}
		places[key] = len(keys)
		keys, values = append(keys, row.String(key)), append(values, value)
	}
	if _, err := decoder.ReadToken(); err != nil { // }
		return vNull, err
	}
	return row.Map(keys, values), nil
}

func readJSONArray(decoder *jsontext.Decoder, typ row.Type) (row.Value, error) {
	if _, err := decoder.ReadToken(); err != nil { // [
		return vNull, err
	}
	var elements []row.Value
	for decoder.PeekKind() != ']' {
		value, err := readJSONValue(decoder, *typ.Elem)
		if err != nil {
			return vNull, err
		}
		elements = append(elements, value)
	}
	if _, err := decoder.ReadToken(); err != nil { // ]
		return vNull, err
	}
	return row.Array(elements...), nil
}

// Nested types have no NULL-only element type. Empty collections and
// untyped NULL fields therefore use STRING unless a value supplies a type.
func nestedPart(typ exprType) row.Type {
	if typ.kind == row.KindNull {
		return row.Type{Kind: row.KindString}
	}
	return typ.rowType()
}

// Validate the complete type before folding. A constructor can push a valid
// element past the nesting limit, or repeat a field name.
func constructor(call Call, typ row.Type, evaluate func(row.Row) row.Value) (bexpr, error) {
	if _, err := row.ParseType(typ.String()); err != nil {
		return bexpr{}, bindErr("%s: %v", call, err)
	}
	return bexpr{eval: evaluate}.typed(typeOf(typ)), nil
}

func bindArray(call Call, args []bexpr) (bexpr, error) {
	return bindCollection(call, args, row.KindArray)
}

func bindMap(call Call, args []bexpr) (bexpr, error) {
	return bindCollection(call, args, row.KindMap)
}

func bindCollection(call Call, args []bexpr, kind row.Kind) (bexpr, error) {
	typ := row.Type{Kind: kind}
	var keys []func(row.Row) row.Value
	values := args
	if kind == row.KindMap {
		if len(args)%2 != 0 {
			return bexpr{}, bindErr("%s: map needs key and value pairs", call)
		}
		typ.Key = &row.Type{Kind: row.KindString}
		values = make([]bexpr, 0, len(args)/2)
		for index := 0; index < len(args); index += 2 {
			if err := need(call, args, index, "a STRING key", func(kind row.Kind) bool { return kind == row.KindString }); err != nil {
				return bexpr{}, err
			}
			keys = append(keys, args[index].eval)
			values = append(values, args[index+1])
		}
	}
	common := exprType{kind: row.KindNull}
	for _, value := range values {
		next, compatible := commonType(common, value.typ())
		if !compatible {
			return bexpr{}, bindErr("%s: %s is %s, which does not fit %s", call, value.text, value.typ(), common)
		}
		common = next
	}
	elem := nestedPart(common)
	typ.Elem = &elem
	readers := make([]func(row.Row) row.Value, len(values))
	for index, value := range values {
		readers[index] = widenTo(value, common)
	}
	// Each evaluator may run concurrently. Pool only scratch space, and
	// drop references into the input before returning it to the pool.
	type scratch struct {
		builder         row.NestedBuilder
		elements, names []row.Value
		seen            map[row.Value]bool
	}
	pool := sync.Pool{New: func() any {
		work := &scratch{elements: make([]row.Value, len(readers)), names: make([]row.Value, len(keys))}
		if kind == row.KindMap {
			work.seen = make(map[row.Value]bool, len(keys))
		}
		return work
	}}
	bound, err := constructor(call, typ, func(input row.Row) row.Value {
		work := pool.Get().(*scratch)
		elements := readElements(work.elements[:0], readers, input)
		var result row.Value
		if kind == row.KindArray {
			result = work.builder.Array(elements...)
		} else {
			for index, read := range keys {
				key := read(input)
				if key.IsNull() {
					dataflow.Raise(fmt.Errorf("%s: map key cannot be NULL", call))
				}
				if work.seen[key] {
					dataflow.Raise(fmt.Errorf("%s: repeated map key %s", call, key))
				}
				work.seen[key] = true
				work.names[index] = key
			}
			result = work.builder.Map(work.names, elements)
			clear(work.names)
			clear(work.seen)
		}
		clear(elements)
		pool.Put(work)
		return result
	})
	if kind == row.KindArray {
		bound.arrayReaders = readers
	}
	return bound, err
}

func readElements(elements []row.Value, readers []func(row.Row) row.Value, input row.Row) []row.Value {
	for _, read := range readers {
		elements = append(elements, read(input))
	}
	return elements
}

func bindNamedStruct(call Call, args []bexpr) (bexpr, error) {
	if len(args)%2 != 0 {
		return bexpr{}, bindErr("%s: named_struct needs name and value pairs", call)
	}
	typ := row.Type{Kind: row.KindStruct}
	for index := 0; index < len(args); index += 2 {
		name, err := needConst(call, args, index)
		if err != nil {
			return bexpr{}, err
		}
		if name.Kind() != row.KindString || name.Str() == "" {
			return bexpr{}, bindErr("%s: a field name must be a non-empty constant string", call)
		}
		typ.Fields = append(typ.Fields, row.FieldType{Name: name.Str(), Type: nestedPart(args[index+1].typ())})
	}
	type scratch struct {
		builder row.NestedBuilder
		fields  []row.Field
	}
	pool := sync.Pool{New: func() any {
		return &scratch{fields: make([]row.Field, len(typ.Fields))}
	}}
	return constructor(call, typ, func(input row.Row) row.Value {
		work := pool.Get().(*scratch)
		for index, field := range typ.Fields {
			work.fields[index] = row.Field{Name: field.Name, Value: args[index*2+1].eval(input)}
		}
		result := work.builder.Struct(work.fields...)
		clear(work.fields)
		pool.Put(work)
		return result
	})
}

// bindNestedCast uses the JSON reader for text, and casts matching nested
// shapes directly. Struct fields match by position and take the new names.
func bindNestedCast(expression Cast, source bexpr) (bexpr, error) {
	text := expression.String()
	target := row.Type{Kind: expression.To}
	if target.Kind.Nested() {
		parsed, err := row.ParseType(expression.Nested)
		if err != nil || parsed.Kind != target.Kind {
			return bexpr{}, bindErr("%s: expected a full %s type, got %q", text, target.Kind, expression.Nested)
		}
		target = parsed
	}
	if source.typ() == typeOf(target) {
		source.text = text
		return source, nil
	}
	from := source.typ().rowType()
	if !nestedCastFits(from, target) {
		return bexpr{}, bindErr("%s: cannot cast %s to %s", text, from.SQL(), target.SQL())
	}
	out := bexpr{col: -1, text: text, volatile: source.volatile, eval: func(input row.Row) row.Value {
		return castNestedValue(source.eval(input), target, text)
	}}
	return folded(out.typed(typeOf(target)), source), nil
}

func nestedCastFits(from, target row.Type) bool {
	switch {
	case from.Kind == row.KindNull || from.Kind == row.KindString || target.Kind == row.KindString:
		return true
	case !from.Kind.Nested() && !target.Kind.Nested():
		return true // scalar casts follow castValueTo
	case from.Kind != target.Kind:
		return false
	case target.Kind == row.KindStruct:
		if len(from.Fields) != len(target.Fields) {
			return false
		}
		for index, field := range target.Fields {
			if !nestedCastFits(from.Fields[index].Type, field.Type) {
				return false
			}
		}
		return true
	default:
		return from.Elem != nil && nestedCastFits(*from.Elem, *target.Elem)
	}
}

func castNestedValue(value row.Value, target row.Type, text string) row.Value {
	if value.IsNull() {
		return vNull
	}
	if value.Kind() == row.KindString && target.Kind.Nested() {
		return readJSON(value.Str(), target)
	}
	switch target.Kind {
	case row.KindArray:
		elements := make([]row.Value, value.Len())
		for index := range elements {
			elements[index] = castNestedValue(value.Element(index), *target.Elem, text)
		}
		return row.Array(elements...)
	case row.KindMap:
		keys, values := make([]row.Value, value.Len()), make([]row.Value, value.Len())
		for index := range keys {
			key, entry := value.EntryAt(index)
			keys[index], values[index] = key, castNestedValue(entry, *target.Elem, text)
		}
		return row.Map(keys, values)
	case row.KindStruct:
		fields := make([]row.Field, len(target.Fields))
		for index, field := range target.Fields {
			_, part := value.FieldAt(index)
			fields[index] = row.Field{Name: field.Name, Value: castNestedValue(part, field.Type, text)}
		}
		return row.Struct(fields...)
	default:
		return castValueTo(value, target.Kind, decimalType{precision: target.Precision, scale: target.Scale}, text)
	}
}
