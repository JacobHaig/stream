package plan

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/row"
)

// Expr is an unbound scalar expression. String returns its canonical SQL
// text, which fingerprints and Explain use.
type Expr interface {
	fmt.Stringer
	expr()
}

// Col refers to a column by name. Table, when set, is the table name or
// alias that qualifies it (t.name).
type Col struct {
	Table string
	Name  string
	Pos   Pos // where the reference is written (zero when unknown)
}

// Pos is a position in a source file, set by front ends (the SQL binder)
// so that compile errors can point at the text. It is not part of the
// plan: printing and fingerprints ignore it.
type Pos struct {
	File   string
	Line   int // 1-based; 0 means no position
	Column int // 1-based
}

// IsValid reports whether p is a real position.
func (p Pos) IsValid() bool { return p.Line > 0 }

// String returns "file:line:col", or "line:col" without a file name.
func (p Pos) String() string {
	s := fmt.Sprintf("%d:%d", p.Line, p.Column)
	if p.File != "" {
		s = p.File + ":" + s
	}
	return s
}

// Lit is a constant.
type Lit struct{ Value row.Value }

// Call is a call of a built-in scalar function, such as lower(x). Name is
// case-insensitive.
type Call struct {
	Name string
	Args []Expr
	Pos  Pos // where the call is written (zero when unknown)
}

// Cast converts X to a kind: CAST(x AS type).
type Cast struct {
	X  Expr
	To row.Kind
	// Precision and Scale make a cast to row.KindDecimal one to
	// DECIMAL(Precision, Scale). They are 0 for the other kinds.
	Precision, Scale int
	// Nested is the canonical row.Type text for an ARRAY, MAP or STRUCT target.
	Nested string
}

// When is one WHEN cond THEN result branch of a Case.
type When struct{ Cond, Then Expr }

// Case is CASE [operand] WHEN ... THEN ... [ELSE ...] END. With an Operand,
// each When.Cond is compared to it for equality.
type Case struct {
	Operand Expr // nil for a searched CASE
	Whens   []When
	Else    Expr // nil means NULL
}

// Op is a unary or binary operator.
type Op uint8

// The operators.
const (
	OpAnd Op = iota + 1
	OpOr
	OpNot
	OpEq
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
	OpAdd
	OpSub
	OpMul
	OpDiv
	OpMod
	OpNeg
	OpConcat // ||
	OpIsNull
	OpIsNotNull
)

var opText = [...]string{
	OpAnd: "AND", OpOr: "OR", OpNot: "NOT", OpEq: "=", OpNe: "<>", OpLt: "<", OpLe: "<=",
	OpGt: ">", OpGe: ">=", OpAdd: "+", OpSub: "-", OpMul: "*", OpDiv: "/", OpMod: "%",
	OpNeg: "-", OpConcat: "||", OpIsNull: "IS NULL", OpIsNotNull: "IS NOT NULL",
}

// String returns the SQL spelling of the operator.
func (o Op) String() string {
	if int(o) < len(opText) && opText[o] != "" {
		return opText[o]
	}
	return "op(" + strconv.Itoa(int(o)) + ")"
}

// Unary is NOT x, -x, x IS NULL or x IS NOT NULL.
type Unary struct {
	Op Op
	X  Expr
}

// Binary is a binary operator: AND, OR, comparisons, arithmetic, ||.
type Binary struct {
	Op   Op
	L, R Expr
}

// In is x [NOT] IN (list...).
type In struct {
	X    Expr
	List []Expr
	Not  bool
}

// Between is x [NOT] BETWEEN lo AND hi.
type Between struct {
	X, Lo, Hi Expr
	Not       bool
}

// Like is x [NOT] LIKE pattern, or ILIKE when Fold is true. % matches any
// run of characters, _ one character, and \ escapes the next one.
type Like struct {
	X, Pattern Expr
	Not        bool
	Fold       bool
}

// UDF calls a Go function registered with NewFunc.
type UDF struct {
	Fn   *Func
	Args []Expr
}

func (Col) expr()     {}
func (Lit) expr()     {}
func (Call) expr()    {}
func (Cast) expr()    {}
func (Case) expr()    {}
func (Unary) expr()   {}
func (Binary) expr()  {}
func (In) expr()      {}
func (Between) expr() {}
func (Like) expr()    {}
func (UDF) expr()     {}

// C returns a column reference; "t.x" is split into table t and column x.
func C(name string) Col {
	if t, n, ok := strings.Cut(name, "."); ok && t != "" && n != "" {
		return Col{Table: t, Name: n}
	}
	return Col{Name: name}
}

// V returns a literal from a Go value: nil, bool, any integer type, float32,
// float64, string, []byte, time.Time or row.Value. It panics for other
// types.
func V(x any) Lit {
	v, err := ValueOf(x)
	if err != nil {
		panic(err)
	}
	return Lit{Value: v}
}

// Fn returns a call of a built-in function.
func Fn(name string, args ...Expr) Call { return Call{Name: name, Args: args} }

// And returns the conjunction of es (TRUE when es is empty).
func And(es ...Expr) Expr { return fold(OpAnd, es, Lit{Value: row.Bool(true)}) }

// Or returns the disjunction of es (FALSE when es is empty).
func Or(es ...Expr) Expr { return fold(OpOr, es, Lit{Value: row.Bool(false)}) }

func fold(op Op, es []Expr, empty Expr) Expr {
	if len(es) == 0 {
		return empty
	}
	out := es[0]
	for _, e := range es[1:] {
		out = Binary{Op: op, L: out, R: e}
	}
	return out
}

// Not returns NOT x.
func Not(x Expr) Expr { return Unary{Op: OpNot, X: x} }

// Eq returns l = r. The other comparison and arithmetic helpers follow.
func Eq(l, r Expr) Expr  { return Binary{Op: OpEq, L: l, R: r} }
func Ne(l, r Expr) Expr  { return Binary{Op: OpNe, L: l, R: r} }
func Lt(l, r Expr) Expr  { return Binary{Op: OpLt, L: l, R: r} }
func Le(l, r Expr) Expr  { return Binary{Op: OpLe, L: l, R: r} }
func Gt(l, r Expr) Expr  { return Binary{Op: OpGt, L: l, R: r} }
func Ge(l, r Expr) Expr  { return Binary{Op: OpGe, L: l, R: r} }
func Add(l, r Expr) Expr { return Binary{Op: OpAdd, L: l, R: r} }
func Sub(l, r Expr) Expr { return Binary{Op: OpSub, L: l, R: r} }
func Mul(l, r Expr) Expr { return Binary{Op: OpMul, L: l, R: r} }
func Div(l, r Expr) Expr { return Binary{Op: OpDiv, L: l, R: r} }

// IsNull returns x IS NULL.
func IsNull(x Expr) Expr { return Unary{Op: OpIsNull, X: x} }

// IsNotNull returns x IS NOT NULL.
func IsNotNull(x Expr) Expr { return Unary{Op: OpIsNotNull, X: x} }

// ValueOf converts a Go value to a row.Value (see V).
func ValueOf(x any) (row.Value, error) {
	switch x := x.(type) {
	case nil:
		return row.Null(), nil
	case row.Value:
		return x, nil
	case bool:
		return row.Bool(x), nil
	case string:
		return row.String(x), nil
	case []byte:
		return row.Bytes(x), nil
	case float32:
		return row.Float(float64(x)), nil
	case float64:
		return row.Float(x), nil
	}
	rv := reflect.ValueOf(x)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return row.Int(rv.Int()), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return row.Int(int64(rv.Uint())), nil
	}
	if t, ok := timeOf(x); ok {
		return row.Timestamp(t), nil
	}
	return row.Value{}, fmt.Errorf("plan: cannot use %T as a value", x)
}
