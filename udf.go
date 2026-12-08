package stream

import (
	"errors"
	"fmt"
	"iter"
	"reflect"
	"time"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// Kind is the type of a column's values.
type Kind = row.Kind

// The kinds, for Cast.
const (
	Bool      = row.KindBool
	Int       = row.KindInt   // int64
	Float     = row.KindFloat // float64
	String    = row.KindString
	Bytes     = row.KindBytes
	Timestamp = row.KindTimestamp // microseconds, UTC
	Date      = row.KindDate
)

// Scalar is a Go type that a column value converts to and from. A pointer
// type is nil for NULL; the plain types read NULL as their zero value.
type Scalar interface {
	string | int64 | float64 | bool | time.Time | []byte |
		*string | *int64 | *float64 | *bool | *time.Time
}

// UDF is a Go function that queries can call. Make one with Func (or
// Func1, Func2, Func3), call it in Go with Call, and Register it for SQL.
type UDF struct {
	fn  *plan.Func
	err error
}

// Name returns the function's name.
func (u *UDF) Name() string {
	if u.fn == nil {
		return ""
	}
	return u.fn.Name
}

// Call applies the function to arguments: Exprs, or Go values as constants.
func (u *UDF) Call(args ...any) Expr {
	if u.err != nil {
		return Expr{err: u.err}
	}
	if len(args) != len(u.fn.Args) {
		return Expr{err: fmt.Errorf("%s takes %d arguments, got %d", u.fn.Name, len(u.fn.Args), len(args))}
	}
	ops, err := operands(args)
	if err != nil {
		return Expr{err: fmt.Errorf("%s: %w", u.fn.Name, err)}
	}
	return Expr{e: plan.UDF{Fn: u.fn, Args: ops}}
}

// Func wraps a Go function of one to three arguments as a UDF. The
// parameter and result types must be Scalar types; a pointer parameter
// receives nil for NULL, and a nil pointer result is NULL. With plain
// parameters a NULL argument gives NULL without a call. The function may
// also return (R, error): an error makes the result NULL.
//
// The function must be pure: the same arguments always give the same
// result. An update takes back an old row by calling the function on it
// again, so a function that gives a different result leaves wrong rows.
// Large batches are split into parts that run at the same time, so the
// function is called from several goroutines at once: it must not change
// shared state without a lock.
//
//	isVIP := stream.Func("is_vip", func(country string, views int64) bool { return views > 100 })
//
// The types are checked when the pipeline is built. Func calls through
// reflection; Func1, Func2 and Func3 do not, and check the types when the
// program is compiled.
func Func(name string, fn any) *UDF {
	f, err := reflectFunc(name, fn)
	return &UDF{fn: f, err: err}
}

// Func1 wraps a one-argument Go function without reflection.
func Func1[A, R Scalar](name string, fn func(A) R) *UDF {
	a, b := codec[A](), codec[R]()
	f := &plan.Func{Name: name, Args: []row.Kind{a.kind}, Result: b.kind, NullSafe: a.null}
	f.Call = func(args []row.Value) row.Value {
		x, ok := a.get(args[0])
		if !ok {
			return row.Null()
		}
		return b.put(fn(x))
	}
	return &UDF{fn: f}
}

// Func2 wraps a two-argument Go function without reflection.
func Func2[A, B, R Scalar](name string, fn func(A, B) R) *UDF {
	a, b, r := codec[A](), codec[B](), codec[R]()
	f := &plan.Func{Name: name, Args: []row.Kind{a.kind, b.kind}, Result: r.kind, NullSafe: a.null || b.null}
	f.Call = func(args []row.Value) row.Value {
		x, ok1 := a.get(args[0])
		y, ok2 := b.get(args[1])
		if !ok1 || !ok2 {
			return row.Null()
		}
		return r.put(fn(x, y))
	}
	return &UDF{fn: f}
}

// Func3 wraps a three-argument Go function without reflection.
func Func3[A, B, C, R Scalar](name string, fn func(A, B, C) R) *UDF {
	a, b, c, r := codec[A](), codec[B](), codec[C](), codec[R]()
	f := &plan.Func{Name: name, Args: []row.Kind{a.kind, b.kind, c.kind}, Result: r.kind, NullSafe: a.null || b.null || c.null}
	f.Call = func(args []row.Value) row.Value {
		x, ok1 := a.get(args[0])
		y, ok2 := b.get(args[1])
		z, ok3 := c.get(args[2])
		if !ok1 || !ok2 || !ok3 {
			return row.Null()
		}
		return r.put(fn(x, y, z))
	}
	return &UDF{fn: f}
}

// scalarCodec converts between a Scalar type T and values.
type scalarCodec[T any] struct {
	kind row.Kind
	null bool // T is a pointer: NULL is nil
	// get returns the Go value; ok is false for NULL into a plain type
	// (the call is skipped and the result is NULL).
	get func(row.Value) (T, bool)
	put func(T) row.Value
}

// codec returns the converter for T. The type switch runs once, when the
// function is made, not per call.
func codec[T Scalar]() scalarCodec[T] {
	var c any
	switch any(*new(T)).(type) {
	case string:
		c = plainCodec(row.KindString, row.Value.Str, row.String)
	case int64:
		c = plainCodec(row.KindInt, row.Value.Int, row.Int)
	case float64:
		c = plainCodec(row.KindFloat, row.Value.Float, row.Float)
	case bool:
		c = plainCodec(row.KindBool, row.Value.Bool, row.Bool)
	case time.Time:
		c = plainCodec(row.KindTimestamp, row.Value.Time, row.Timestamp)
	case []byte:
		c = scalarCodec[[]byte]{kind: row.KindBytes, null: true,
			get: func(v row.Value) ([]byte, bool) {
				if v.IsNull() {
					return nil, true
				}
				return v.Bytes(), true
			},
			put: func(b []byte) row.Value {
				if b == nil {
					return row.Null()
				}
				return row.Bytes(b)
			}}
	case *string:
		c = ptrCodec(row.KindString, row.Value.Str, row.String)
	case *int64:
		c = ptrCodec(row.KindInt, row.Value.Int, row.Int)
	case *float64:
		c = ptrCodec(row.KindFloat, row.Value.Float, row.Float)
	case *bool:
		c = ptrCodec(row.KindBool, row.Value.Bool, row.Bool)
	case *time.Time:
		c = ptrCodec(row.KindTimestamp, row.Value.Time, row.Timestamp)
	}
	return c.(scalarCodec[T])
}

func plainCodec[T any](k row.Kind, get func(row.Value) T, put func(T) row.Value) scalarCodec[T] {
	return scalarCodec[T]{kind: k,
		get: func(v row.Value) (T, bool) {
			if v.IsNull() {
				var zero T
				return zero, false
			}
			return get(v), true
		},
		put: put}
}

func ptrCodec[T any](k row.Kind, get func(row.Value) T, put func(T) row.Value) scalarCodec[*T] {
	return scalarCodec[*T]{kind: k, null: true,
		get: func(v row.Value) (*T, bool) {
			if v.IsNull() {
				return nil, true
			}
			x := get(v)
			return &x, true
		},
		put: func(p *T) row.Value {
			if p == nil {
				return row.Null()
			}
			return put(*p)
		}}
}

// reflectFunc builds a plan.Func from any Go function with Scalar
// parameters and result.
func reflectFunc(name string, fn any) (*plan.Func, error) {
	fail := func(format string, args ...any) (*plan.Func, error) {
		return nil, fmt.Errorf("Func(%q): "+format, append([]any{name}, args...)...)
	}
	if name == "" {
		return fail("empty name")
	}
	v := reflect.ValueOf(fn)
	if !v.IsValid() || v.Kind() != reflect.Func || v.IsNil() {
		return fail("%T is not a function", fn)
	}
	t := v.Type()
	if t.IsVariadic() || t.NumIn() < 1 || t.NumIn() > 3 {
		return fail("the function must take 1 to 3 arguments, not %s", t)
	}
	errType := reflect.TypeFor[error]()
	if !(t.NumOut() == 1 || t.NumOut() == 2 && t.Out(1) == errType) {
		return fail("the function must return a value, or a value and an error")
	}
	f := &plan.Func{Name: name}
	ins := make([]reflectCodec, t.NumIn())
	for i := range ins {
		c, ok := reflectCodecs[t.In(i)]
		if !ok {
			return fail("parameter %d has type %s; use string, int64, float64, bool, time.Time, []byte or a pointer to one", i+1, t.In(i))
		}
		ins[i] = c
		f.Args = append(f.Args, c.kind)
		f.NullSafe = f.NullSafe || c.null
	}
	out, ok := reflectCodecs[t.Out(0)]
	if !ok {
		return fail("the result has type %s; use string, int64, float64, bool, time.Time, []byte or a pointer to one", t.Out(0))
	}
	f.Result = out.kind
	f.Call = func(args []row.Value) row.Value {
		in := make([]reflect.Value, len(args))
		for i, a := range args {
			x, ok := ins[i].get(a)
			if !ok {
				return row.Null()
			}
			in[i] = x
		}
		res := v.Call(in)
		if len(res) == 2 && !res[1].IsNil() {
			return row.Null()
		}
		return out.put(res[0])
	}
	return f, nil
}

type reflectCodec struct {
	kind row.Kind
	null bool
	get  func(row.Value) (reflect.Value, bool)
	put  func(reflect.Value) row.Value
}

func reflectCodecOf[T Scalar]() reflectCodec {
	c := codec[T]()
	return reflectCodec{
		kind: c.kind, null: c.null,
		get: func(v row.Value) (reflect.Value, bool) {
			x, ok := c.get(v)
			return reflect.ValueOf(&x).Elem(), ok
		},
		put: func(v reflect.Value) row.Value { return c.put(v.Interface().(T)) },
	}
}

var reflectCodecs = map[reflect.Type]reflectCodec{
	reflect.TypeFor[string]():     reflectCodecOf[string](),
	reflect.TypeFor[int64]():      reflectCodecOf[int64](),
	reflect.TypeFor[float64]():    reflectCodecOf[float64](),
	reflect.TypeFor[bool]():       reflectCodecOf[bool](),
	reflect.TypeFor[time.Time]():  reflectCodecOf[time.Time](),
	reflect.TypeFor[[]byte]():     reflectCodecOf[[]byte](),
	reflect.TypeFor[*string]():    reflectCodecOf[*string](),
	reflect.TypeFor[*int64]():     reflectCodecOf[*int64](),
	reflect.TypeFor[*float64]():   reflectCodecOf[*float64](),
	reflect.TypeFor[*bool]():      reflectCodecOf[*bool](),
	reflect.TypeFor[*time.Time](): reflectCodecOf[*time.Time](),
}

// ---------------------------------------------------------------------------
// Reading rows in Go

// Record is one row with the schema it is read against, for custom Go code
// such as a sink or a test.
type Record struct {
	Row    row.Row
	Schema *row.Schema
}

// Get returns the value of column col as T. See the package function Get.
func (r Record) Get[T Scalar](col string) (T, error) { return Get[T](r.Row, r.Schema, col) }

// Value returns the value of column col, or NULL when the row has no such
// column.
func (r Record) Value(col string) row.Value {
	i, ok := r.Schema.Index(col)
	if !ok || i >= r.Row.Len() {
		return row.Null()
	}
	return r.Row.Get(i)
}

// Records returns the rows of a batch with their weights (+1 for an insert,
// -1 for a delete).
func Records(b plan.Batch) iter.Seq2[Record, int64] {
	return func(yield func(Record, int64) bool) {
		for _, e := range b.Rows {
			if !yield(Record{Row: e.Row, Schema: b.Schema}, e.Weight) {
				return
			}
		}
	}
}

// ErrNoColumn is returned by Get for a column the schema does not have.
var ErrNoColumn = errors.New("no such column")

// Get returns the value of column col of r as T. An Int column reads as
// float64 too. NULL reads as nil for pointer types and as the zero value
// otherwise.
//
//	views, err := stream.Get[int64](r, schema, "views")
func Get[T Scalar](r row.Row, s *row.Schema, col string) (T, error) {
	var zero T
	i, ok := s.Index(col)
	if !ok {
		hint := ""
		if c, ok := bind.Closest(col, s.Names()); ok {
			hint = "; did you mean " + c + "?"
		}
		return zero, fmt.Errorf("%w %q%s", ErrNoColumn, col, hint)
	}
	v := row.Null()
	if i < r.Len() {
		v = r.Get(i)
	}
	c := codec[T]()
	if !v.IsNull() && v.Kind() != c.kind {
		if c.kind == row.KindFloat && v.Kind() == row.KindInt {
			v = row.Float(float64(v.Int()))
		} else {
			return zero, fmt.Errorf("column %q is %s, not %s", col, v.Kind(), c.kind)
		}
	}
	x, _ := c.get(v)
	return x, nil
}
