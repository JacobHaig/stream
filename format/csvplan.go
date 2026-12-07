package format

import (
	"encoding"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
)

// csvPlan is the column layout of a struct type, computed once per type.
type csvPlan struct {
	fields []csvField
	byName map[string]int
}

type csvField struct {
	name   string
	index  []int // reflect field index path, through flattened embedded structs
	decode func(v reflect.Value, s string) error
	encode func(v reflect.Value) (string, error)
}

func (p *csvPlan) names() []string {
	names := make([]string, len(p.fields))
	for i, f := range p.fields {
		names[i] = f.name
	}
	return names
}

type planEntry struct {
	plan *csvPlan
	err  error
}

var planCache sync.Map // reflect.Type → planEntry

func planFor(t reflect.Type) (*csvPlan, error) {
	if e, ok := planCache.Load(t); ok {
		e := e.(planEntry)
		return e.plan, e.err
	}
	p, err := buildPlan(t)
	planCache.Store(t, planEntry{p, err})
	return p, err
}

func buildPlan(t reflect.Type) (*csvPlan, error) {
	if t.Kind() != reflect.Struct {
		return nil, fmt.Errorf("row type %v is not a struct", t)
	}
	p := &csvPlan{byName: make(map[string]int)}
	if err := p.addFields(t, nil); err != nil {
		return nil, fmt.Errorf("row type %v: %w", t, err)
	}
	if len(p.fields) == 0 {
		return nil, fmt.Errorf("row type %v has no exported fields", t)
	}
	return p, nil
}

func (p *csvPlan) addFields(t reflect.Type, index []int) error {
	for i := range t.NumField() {
		sf := t.Field(i)
		tag, hasTag := sf.Tag.Lookup("csv")
		if tag == "-" {
			continue
		}
		idx := append(append([]int(nil), index...), i)
		if sf.Anonymous && !hasTag {
			ft := sf.Type
			if ft.Kind() == reflect.Pointer && ft.Elem().Kind() == reflect.Struct {
				return fmt.Errorf("embedded pointer %s is not supported; embed the struct by value", sf.Name)
			}
			if ft.Kind() == reflect.Struct && !isText(ft) {
				if err := p.addFields(ft, idx); err != nil {
					return err
				}
				continue
			}
		}
		if !sf.IsExported() {
			continue
		}
		name := sf.Name
		if hasTag {
			name, _, _ = strings.Cut(tag, ",")
			if name == "" {
				name = sf.Name
			}
		}
		dec, enc, err := fieldCodec(sf.Type)
		if err != nil {
			return fmt.Errorf("field %s: %w", sf.Name, err)
		}
		if _, dup := p.byName[name]; dup {
			return fmt.Errorf("two fields use column name %q", name)
		}
		p.byName[name] = len(p.fields)
		p.fields = append(p.fields, csvField{name: name, index: idx, decode: dec, encode: enc})
	}
	return nil
}

var (
	textMarshalerType   = reflect.TypeFor[encoding.TextMarshaler]()
	textUnmarshalerType = reflect.TypeFor[encoding.TextUnmarshaler]()
)

// isText reports whether t is converted with the encoding.Text interfaces.
func isText(t reflect.Type) bool {
	return reflect.PointerTo(t).Implements(textUnmarshalerType) &&
		(t.Implements(textMarshalerType) || reflect.PointerTo(t).Implements(textMarshalerType))
}

type (
	decodeFunc func(v reflect.Value, s string) error
	encodeFunc func(v reflect.Value) (string, error)
)

var errEmpty = errors.New("empty value for a non-nullable field (use a pointer type for nullable columns)")

// fieldCodec returns the converters for a field type. v passed to them is
// always addressable.
func fieldCodec(t reflect.Type) (decodeFunc, encodeFunc, error) {
	if t.Kind() == reflect.Pointer {
		dec, enc, err := valueCodec(t.Elem())
		if err != nil {
			return nil, nil, err
		}
		pdec := func(v reflect.Value, s string) error {
			if s == "" {
				v.SetZero()
				return nil
			}
			nv := reflect.New(t.Elem())
			if err := dec(nv.Elem(), s); err != nil {
				return err
			}
			v.Set(nv)
			return nil
		}
		penc := func(v reflect.Value) (string, error) {
			if v.IsNil() {
				return "", nil
			}
			return enc(v.Elem())
		}
		return pdec, penc, nil
	}
	return valueCodec(t)
}

func valueCodec(t reflect.Type) (decodeFunc, encodeFunc, error) {
	if isText(t) {
		dec := func(v reflect.Value, s string) error {
			return v.Addr().Interface().(encoding.TextUnmarshaler).UnmarshalText([]byte(s))
		}
		enc := func(v reflect.Value) (string, error) {
			b, err := v.Addr().Interface().(encoding.TextMarshaler).MarshalText()
			return string(b), err
		}
		return dec, enc, nil
	}
	switch t.Kind() {
	case reflect.String:
		return func(v reflect.Value, s string) error { v.SetString(s); return nil },
			func(v reflect.Value) (string, error) { return v.String(), nil }, nil
	case reflect.Bool:
		return func(v reflect.Value, s string) error {
				if s == "" {
					return errEmpty
				}
				b, err := strconv.ParseBool(s)
				if err != nil {
					return err
				}
				v.SetBool(b)
				return nil
			},
			func(v reflect.Value) (string, error) { return strconv.FormatBool(v.Bool()), nil }, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		bits := t.Bits()
		return func(v reflect.Value, s string) error {
				if s == "" {
					return errEmpty
				}
				n, err := strconv.ParseInt(s, 10, bits)
				if err != nil {
					return err
				}
				v.SetInt(n)
				return nil
			},
			func(v reflect.Value) (string, error) { return strconv.FormatInt(v.Int(), 10), nil }, nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		bits := t.Bits()
		return func(v reflect.Value, s string) error {
				if s == "" {
					return errEmpty
				}
				n, err := strconv.ParseUint(s, 10, bits)
				if err != nil {
					return err
				}
				v.SetUint(n)
				return nil
			},
			func(v reflect.Value) (string, error) { return strconv.FormatUint(v.Uint(), 10), nil }, nil
	case reflect.Float32, reflect.Float64:
		bits := t.Bits()
		return func(v reflect.Value, s string) error {
				if s == "" {
					return errEmpty
				}
				f, err := strconv.ParseFloat(s, bits)
				if err != nil {
					return err
				}
				v.SetFloat(f)
				return nil
			},
			func(v reflect.Value) (string, error) { return strconv.FormatFloat(v.Float(), 'g', -1, bits), nil }, nil
	}
	return nil, nil, fmt.Errorf("unsupported type %v", t)
}
