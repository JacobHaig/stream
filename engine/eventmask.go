package engine

import (
	"reflect"
)

// maskEvent returns the event with mask applied to every string it holds,
// at any depth: its own fields, and those of its sources, nodes, tables,
// expectations, gates and budget. The event's slices and pointers are
// copied before a change, so the caller's values stay as they were. A
// []byte (a source offset) is data, not text, and stays as it is.
func maskEvent(event Event, mask func(string) string) Event {
	value := reflect.ValueOf(&event).Elem()
	maskValue(value, mask)
	return event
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
