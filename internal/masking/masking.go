// Package masking rewrites every string a value holds, at any depth, such
// as to put <secret:name> in place of a secret's value before the value
// is written to a file (ADR-0028, ADR-0039).
package masking

import "reflect"

// Strings returns a copy of value with mask applied to every string it
// holds: its own, and those of the structs, pointers, slices, arrays and
// string-keyed maps it reaches through exported fields. A slice, pointer
// or map is copied before a change, so the caller's value stays as it
// was. A []byte is data, not text, and stays as it is; so do unexported
// fields and interfaces.
func Strings[T any](value T, mask func(string) string) T {
	if mask == nil {
		return value
	}
	out := value
	maskValue(reflect.ValueOf(&out).Elem(), mask)
	return out
}

// maskValue masks the strings of a settable value in place.
func maskValue(value reflect.Value, mask func(string) string) {
	switch value.Kind() {
	case reflect.String:
		if text := value.String(); text != "" {
			if masked := mask(text); masked != text {
				value.SetString(masked)
			}
		}
	case reflect.Struct:
		for index := range value.NumField() {
			if field := value.Field(index); field.CanSet() {
				maskValue(field, mask)
			}
		}
	case reflect.Array:
		for index := range value.Len() {
			maskValue(value.Index(index), mask)
		}
	case reflect.Pointer:
		if value.IsNil() {
			return
		}
		copied := reflect.New(value.Elem().Type())
		copied.Elem().Set(value.Elem())
		maskValue(copied.Elem(), mask)
		value.Set(copied)
	case reflect.Slice:
		if value.IsNil() || value.Type().Elem().Kind() == reflect.Uint8 {
			return
		}
		copied := reflect.MakeSlice(value.Type(), value.Len(), value.Len())
		reflect.Copy(copied, value)
		for index := range copied.Len() {
			maskValue(copied.Index(index), mask)
		}
		value.Set(copied)
	case reflect.Map:
		if value.IsNil() || value.Type().Key().Kind() != reflect.String {
			return
		}
		copied := reflect.MakeMapWithSize(value.Type(), value.Len())
		iterator := value.MapRange()
		for iterator.Next() {
			key := reflect.New(value.Type().Key()).Elem()
			key.Set(iterator.Key())
			maskValue(key, mask)
			item := reflect.New(value.Type().Elem()).Elem()
			item.Set(iterator.Value())
			maskValue(item, mask)
			copied.SetMapIndex(key, item)
		}
		value.Set(copied)
	}
}
