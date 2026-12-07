package plan

import (
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/uhstray-io/stream/row"
)

// Func is a user-defined scalar function written in Go. Build one with
// NewFunc, or fill the fields directly for the fastest calls.
type Func struct {
	// Name is how the function is printed and looked up.
	Name string
	// Args are the argument kinds. Arguments are converted to them before
	// the call (Int to Float and back, anything to String); a NULL argument
	// makes the result NULL without a call unless NullSafe is set.
	Args []row.Kind
	// Result is the kind of the result.
	Result row.Kind
	// Call computes the result. args has len(Args) values of the given
	// kinds (or NULL when NullSafe). It must not keep args.
	Call func(args []row.Value) row.Value
	// NullSafe passes NULL arguments to Call instead of returning NULL.
	NullSafe bool
	// Volatile marks a function whose result is not a function of its
	// arguments; it is never constant-folded.
	Volatile bool
}

var timeType = reflect.TypeFor[time.Time]()

// kindOfType maps a Go type to the row kind used for it.
func kindOfType(t reflect.Type) (row.Kind, bool) {
	if t == timeType {
		return row.KindTimestamp, true
	}
	switch t.Kind() {
	case reflect.Bool:
		return row.KindBool, true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return row.KindInt, true
	case reflect.Float32, reflect.Float64:
		return row.KindFloat, true
	case reflect.String:
		return row.KindString, true
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return row.KindBytes, true
		}
	}
	return 0, false
}

// NewFunc wraps a Go function as a Func. fn must be a func whose
// parameters and single result are bool, an integer or float type, string,
// []byte or time.Time; it may also return (result, error), and an error
// makes the result NULL. Calls go through reflection; for hot paths fill a
// Func by hand.
func NewFunc(name string, fn any) (*Func, error) {
	v := reflect.ValueOf(fn)
	t := v.Type()
	if t.Kind() != reflect.Func || v.IsNil() {
		return nil, fmt.Errorf("plan: func %s: %T is not a function", name, fn)
	}
	if t.IsVariadic() {
		return nil, fmt.Errorf("plan: func %s: variadic functions are not supported", name)
	}
	f := &Func{Name: name}
	in := make([]reflect.Type, t.NumIn())
	for i := range in {
		in[i] = t.In(i)
		k, ok := kindOfType(in[i])
		if !ok {
			return nil, fmt.Errorf("plan: func %s: parameter %d has unsupported type %s", name, i+1, in[i])
		}
		f.Args = append(f.Args, k)
	}
	errType := reflect.TypeFor[error]()
	switch {
	case t.NumOut() == 1, t.NumOut() == 2 && t.Out(1) == errType:
	default:
		return nil, errors.New("plan: func " + name + ": must return one value, or a value and an error")
	}
	rk, ok := kindOfType(t.Out(0))
	if !ok {
		return nil, fmt.Errorf("plan: func %s: result has unsupported type %s", name, t.Out(0))
	}
	f.Result = rk
	f.Call = func(args []row.Value) row.Value {
		rargs := make([]reflect.Value, len(args))
		for i, a := range args {
			rargs[i] = toGo(a, in[i])
		}
		out := v.Call(rargs)
		if len(out) == 2 && !out[1].IsNil() {
			return row.Null()
		}
		return fromGo(out[0])
	}
	return f, nil
}

func toGo(v row.Value, t reflect.Type) reflect.Value {
	out := reflect.New(t).Elem()
	if t == timeType {
		out.Set(reflect.ValueOf(v.Time()))
		return out
	}
	switch t.Kind() {
	case reflect.Bool:
		out.SetBool(v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		out.SetInt(v.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		out.SetUint(uint64(v.Int()))
	case reflect.Float32, reflect.Float64:
		out.SetFloat(v.Float())
	case reflect.String:
		out.SetString(v.Str())
	case reflect.Slice:
		out.SetBytes(v.Bytes())
	}
	return out
}

func fromGo(v reflect.Value) row.Value {
	if v.Type() == timeType {
		return row.Timestamp(v.Interface().(time.Time))
	}
	switch v.Kind() {
	case reflect.Bool:
		return row.Bool(v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return row.Int(v.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return row.Int(int64(v.Uint()))
	case reflect.Float32, reflect.Float64:
		return row.Float(v.Float())
	case reflect.String:
		return row.String(v.String())
	case reflect.Slice:
		return row.Bytes(v.Bytes())
	}
	return row.Null()
}
