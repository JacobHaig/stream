// Package funcs is the catalog of built-in SQL functions: for each, its
// name, parameters, the rule for its result type, whether it is an
// aggregate, and whether it is deterministic. It holds signatures only; the
// planner implements evaluation.
//
// The binder looks a call up with Lookup, maps the argument types of the
// call to Type, and calls Func.Check, which checks the number and types of
// the arguments and returns the result type.
//
// Types here are the kinds of values of the row package (plan §4.1), named
// on their own so that the SQL front end does not depend on the row
// package: the binder maps one to the other.
package funcs

import (
	"fmt"
	"slices"
	"strings"
)

// Type is the type of a value as the catalog sees it.
type Type uint8

const (
	Null      Type = iota // the type of the NULL literal; it converts to any type
	Bool                  // BOOLEAN
	Int                   // a 64-bit integer: TINYINT, SMALLINT, INT, BIGINT
	Float                 // a 64-bit float: DOUBLE (bare FLOAT and REAL are refused)
	Decimal               // DECIMAL(p, s)
	String                // STRING, VARCHAR, CHAR
	Bytes                 // BINARY
	Date                  // DATE
	Timestamp             // TIMESTAMP (UTC, microseconds)
	Array                 // ARRAY<T>
	Struct                // STRUCT<...>
	Map                   // MAP<STRING, T>
	numTypes
)

var typeNames = [...]string{"NULL", "BOOLEAN", "BIGINT", "DOUBLE", "DECIMAL", "STRING", "BINARY", "DATE", "TIMESTAMP", "ARRAY", "STRUCT", "MAP"}

func (t Type) String() string {
	if t < numTypes {
		return typeNames[t]
	}
	return fmt.Sprintf("Type(%d)", int(t))
}

// TypeSet is a set of types, used for what a parameter accepts.
type TypeSet uint16

// Of returns the set of the given types.
func Of(ts ...Type) TypeSet {
	var s TypeSet
	for _, t := range ts {
		s |= 1 << t
	}
	return s
}

// Has reports whether t is in s. Null is in every set: a NULL argument is
// accepted anywhere.
func (s TypeSet) Has(t Type) bool { return t == Null || s&(1<<t) != 0 }

func (s TypeSet) String() string {
	switch s {
	case AnyType:
		return "any type"
	case Numeric:
		return "a number"
	case Temporal:
		return "a DATE or TIMESTAMP"
	case Nested:
		return "an ARRAY, STRUCT or MAP"
	}
	var names []string
	for t := Bool; t < numTypes; t++ {
		if s&(1<<t) != 0 {
			names = append(names, t.String())
		}
	}
	switch len(names) {
	case 0:
		return "nothing"
	case 1:
		return names[0]
	}
	return strings.Join(names[:len(names)-1], ", ") + " or " + names[len(names)-1]
}

// Common sets of types.
var (
	AnyType  = Of(Bool, Int, Float, Decimal, String, Bytes, Date, Timestamp)
	Numeric  = Of(Int, Float, Decimal)
	Integer  = Of(Int)
	Text     = Of(String)
	Boolean  = Of(Bool)
	Temporal = Of(Date, Timestamp)
	Nested   = Of(Array, Struct, Map)
)

// Class says whether a function is scalar, aggregate or a table function.
type Class uint8

const (
	Scalar    Class = iota // one value per row
	Aggregate              // one value per group
	Table                  // a table-valued function in FROM, such as read_files
	Generator              // rows from one value, as a whole select item, such as explode
)

func (c Class) String() string {
	return [...]string{"scalar", "aggregate", "table", "generator"}[c]
}

// Rule is how a function's result type follows from its argument types.
type Rule uint8

const (
	Fixed        Rule = iota // always Func.Returns
	SameAsFirst              // the type of the first argument
	CommonOfAll              // the common type of all arguments (see Common)
	CommonOfRest             // the common type of all arguments but the first (if)
	SumRule                  // Int -> Int, Float -> Float, Decimal -> Decimal
	AvgRule                  // Int, Float -> Float; Decimal -> Decimal
)

// Param is one parameter of a function.
type Param struct {
	Name    string
	Accepts TypeSet
	// Const means the argument must be a constant (a literal), such as the
	// unit of date_trunc or the path of get_json_object, so the planner can
	// prepare it once.
	Const bool
}

// Func is the signature of a built-in function.
type Func struct {
	Name    string   // canonical name, lower case
	Aliases []string // other names, lower case
	Class   Class
	Params  []Param
	// MinArgs is the number of required arguments; the rest of Params are
	// optional. With Variadic, the last parameter may repeat without limit.
	MinArgs  int
	Variadic bool
	Rule     Rule
	Returns  Type // the result type for the Fixed rule
	// Deterministic is false for functions whose result can change between
	// calls with the same arguments (current_timestamp). The planner must
	// not let such a value into a stored row that it may need to retract.
	Deterministic bool
	Star          bool // count(*) is allowed
	Distinct      bool // f(DISTINCT x) is allowed
	// NamedOptions means the function takes, after its positional
	// arguments, any number of name => constant options (read_files).
	NamedOptions bool
	Doc          string
}

// Call describes a call for Check: the types of its arguments, and whether
// it was written as f(*) or f(DISTINCT ...).
type Call struct {
	Args     []Type
	Star     bool
	Distinct bool
}

// Check checks a call of f and returns its result type. The error does not
// name a position; the binder adds it.
func (f *Func) Check(c Call) (Type, error) {
	if c.Star {
		if !f.Star {
			return 0, fmt.Errorf("%s(*) is not valid", f.Name)
		}
		if len(c.Args) > 0 {
			return 0, fmt.Errorf("%s(*) takes no other arguments", f.Name)
		}
		return f.Returns, nil
	}
	if c.Distinct && !f.Distinct {
		return 0, fmt.Errorf("%s does not take DISTINCT", f.Name)
	}
	n := len(c.Args)
	if n < f.MinArgs || !f.Variadic && n > len(f.Params) {
		return 0, fmt.Errorf("%s takes %s, got %d", f.Name, f.arity(), n)
	}
	for i, t := range c.Args {
		p := f.param(i)
		if !p.Accepts.Has(t) {
			return 0, fmt.Errorf("argument %d (%s) of %s must be %s, got %s", i+1, p.Name, f.Name, p.Accepts, t)
		}
	}
	switch f.Rule {
	case SameAsFirst:
		if n == 0 {
			return Null, nil
		}
		return c.Args[0], nil
	case CommonOfAll:
		return commonOf(f.Name, c.Args)
	case CommonOfRest:
		if n < 2 {
			return Null, nil
		}
		return commonOf(f.Name, c.Args[1:])
	case SumRule:
		if n == 0 {
			return Null, nil
		}
		return c.Args[0], nil
	case AvgRule:
		if n > 0 && c.Args[0] == Decimal {
			return Decimal, nil
		}
		return Float, nil
	}
	return f.Returns, nil
}

func (f *Func) param(i int) Param {
	if i >= len(f.Params) {
		return f.Params[len(f.Params)-1]
	}
	return f.Params[i]
}

func (f *Func) arity() string {
	switch {
	case f.Variadic:
		return fmt.Sprintf("at least %d argument%s", f.MinArgs, plural(f.MinArgs))
	case f.MinArgs == len(f.Params):
		return fmt.Sprintf("%d argument%s", f.MinArgs, plural(f.MinArgs))
	}
	return fmt.Sprintf("%d to %d arguments", f.MinArgs, len(f.Params))
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

func commonOf(name string, ts []Type) (Type, error) {
	out := Null
	for _, t := range ts {
		c, ok := Common(out, t)
		if !ok {
			return 0, fmt.Errorf("arguments of %s have no common type: %s and %s", name, out, t)
		}
		out = c
	}
	return out, nil
}

// Common returns the type that values of types a and b both convert to,
// for CASE, COALESCE, UNION and comparisons. Null converts to anything;
// Int widens to Decimal and Float, Decimal widens to Float, and Date widens
// to Timestamp. Other different types have no common type: there is no
// implicit conversion to or from STRING.
func Common(a, b Type) (Type, bool) {
	switch {
	case a == b:
		return a, true
	case a == Null:
		return b, true
	case b == Null:
		return a, true
	}
	if a > b {
		a, b = b, a
	}
	switch {
	case a == Int && (b == Float || b == Decimal):
		return b, true
	case a == Float && b == Decimal:
		return Float, true
	case a == Date && b == Timestamp:
		return Timestamp, true
	}
	return 0, false
}

// Lookup returns the function with the given name or alias, ignoring case.
func Lookup(name string) (*Func, bool) {
	f, ok := index[strings.ToLower(name)]
	return f, ok
}

// Unsupported reports whether name (any case) is a Databricks function the
// engine does not run, with a hint for what to write instead.
func Unsupported(name string) (hint string, ok bool) {
	hint, ok = unsupported[strings.ToLower(name)]
	return hint, ok
}

// All returns every function, sorted by name. The slice is a copy; the
// functions are shared and must not be changed.
func All() []*Func { return slices.Clone(catalog) }

var index = func() map[string]*Func {
	m := make(map[string]*Func, len(catalog)*2)
	for _, f := range catalog {
		for _, n := range append([]string{f.Name}, f.Aliases...) {
			if _, dup := m[n]; dup {
				panic("funcs: duplicate name " + n)
			}
			m[n] = f
		}
	}
	return m
}()
