package plan

import (
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// Gate is a named rule about a table's resulting contents, rather than
// about one of its rows. Cond is one of:
//
//	unique(col, ...)              no key is held more than once
//	row_count() >= n              and <=, <, >, =
//	row_count() BETWEEN lo AND hi
//
// Policy must be Warn or Fail: a number about the whole table cannot be
// dropped or quarantined, because no single row is to blame for it.
type Gate struct {
	Name   string
	Cond   Expr
	Policy Policy
}

// IsGateRule reports whether name is one of the functions a gate rule is
// written with. They are not scalar functions: they say nothing about one
// row, so they bind only inside a gate, and the SQL binder leaves them
// unresolved for bindGates to read.
func IsGateRule(name string) bool {
	switch strings.ToLower(name) {
	case "unique", "row_count":
		return true
	}
	return false
}

// gateText returns the rule text of a gate as it goes into a table's
// definition, and so into its fingerprint.
func gateText(gate Gate) string {
	return fmt.Sprintf("%s: %s ON VIOLATION %s", gate.Name, str(gate.Cond), gate.Policy)
}

// bindGates compiles the table-level rules of a table against the schema of
// its stored rows. It returns the compiled gates and their texts for
// Explain.
func bindGates(gates []Gate, out rel, seen map[string]bool) ([]dataflow.Gate[row.Row], []string, error) {
	var compiled []dataflow.Gate[row.Row]
	var texts []string
	for _, gate := range gates {
		if gate.Name == "" {
			return nil, nil, bindErr("gate %s has no name", str(gate.Cond))
		}
		if seen[gate.Name] {
			return nil, nil, bindErr("gate %s is defined twice", gate.Name)
		}
		seen[gate.Name] = true
		if gate.Policy != Warn && gate.Policy != Fail {
			return nil, nil, bindErr("gate %s: on violation %s is only for a rule about one row; a gate takes warn or fail", gate.Name, gate.Policy)
		}
		one, err := bindGate(gate, out)
		if err != nil {
			return nil, nil, prefixed("gate "+gate.Name, err)
		}
		compiled = append(compiled, one)
		texts = append(texts, fmt.Sprintf("%s: %s ON VIOLATION %s", gate.Name, one.Rule(), gate.Policy))
	}
	return compiled, texts, nil
}

func bindGate(gate Gate, out rel) (dataflow.Gate[row.Row], error) {
	switch cond := gate.Cond.(type) {
	case nil:
		return dataflow.Gate[row.Row]{}, bindErr("missing rule")
	case Call:
		if !strings.EqualFold(cond.Name, "unique") {
			return dataflow.Gate[row.Row]{}, unknownGate(cond.Name)
		}
		return bindUnique(gate, cond, out)
	case Binary:
		return bindRowCountCompare(gate, cond, out)
	case Between:
		return bindRowCountBetween(gate, cond, out)
	}
	return dataflow.Gate[row.Row]{}, bindErr("%s is not a table-level rule; write unique(column, ...) or a comparison on row_count()", str(gate.Cond))
}

func unknownGate(name string) error {
	return bindErr("unknown table-level rule %s; the rules are unique(column, ...) and row_count()", strings.ToLower(name))
}

// bindUnique compiles unique(col, ...). The key of a row is the row of its
// key values, encoded; a row with a null key column has no key and is
// ignored, as a SQL unique constraint ignores it.
func bindUnique(gate Gate, call Call, out rel) (dataflow.Gate[row.Row], error) {
	if len(call.Args) == 0 {
		return dataflow.Gate[row.Row]{}, bindErr("unique() needs at least one column")
	}
	evals := make([]func(row.Row) row.Value, len(call.Args))
	positions := make([]int, len(call.Args))
	plain := true // every argument is a column as it is
	columns := make([]string, len(call.Args))
	for i, arg := range call.Args {
		bound, err := bindExpr(arg, out)
		if err != nil {
			return dataflow.Gate[row.Row]{}, err
		}
		evals[i], columns[i], positions[i] = bound.eval, str(arg), bound.col
		plain = plain && bound.col >= 0
	}
	key := func(stored row.Row) (string, bool) {
		values := make([]row.Value, len(evals))
		for i, eval := range evals {
			values[i] = eval(stored)
			if values[i].IsNull() {
				return "", false
			}
		}
		return row.Make(values...).Encoding(), true
	}
	if plain {
		// The same key, built from the stored row in one allocation. It
		// keeps no scratch, because the graphs of a program share it.
		key = func(stored row.Row) (string, bool) {
			if row.AnyNull(stored, positions) {
				return "", false
			}
			return row.Key(stored, positions).Encoding(), true
		}
	}
	text := func(encoded string) string {
		keyRow, err := row.FromEncoding(encoded)
		if err != nil {
			return fmt.Sprintf("%q", encoded)
		}
		return keyRow.String()
	}
	return dataflow.UniqueGate(gate.Name, gate.Policy, columns, key, text), nil
}

// bindRowCountCompare compiles row_count() <op> n.
func bindRowCountCompare(gate Gate, cond Binary, out rel) (dataflow.Gate[row.Row], error) {
	if err := wantRowCount(cond.L); err != nil {
		return dataflow.Gate[row.Row]{}, err
	}
	bound, err := wantCount(cond.R, out)
	if err != nil {
		return dataflow.Gate[row.Row]{}, err
	}
	switch cond.Op {
	case OpGe:
		return dataflow.RowCountGate[row.Row](gate.Name, gate.Policy, bound, 0, true, false), nil
	case OpGt:
		return dataflow.RowCountGate[row.Row](gate.Name, gate.Policy, bound+1, 0, true, false), nil
	case OpLe:
		return dataflow.RowCountGate[row.Row](gate.Name, gate.Policy, 0, bound, false, true), nil
	case OpLt:
		return dataflow.RowCountGate[row.Row](gate.Name, gate.Policy, 0, bound-1, false, true), nil
	case OpEq:
		return dataflow.RowCountGate[row.Row](gate.Name, gate.Policy, bound, bound, true, true), nil
	}
	return dataflow.Gate[row.Row]{}, bindErr("row_count() takes =, <, <=, > or >=, not %s", cond.Op)
}

// bindRowCountBetween compiles row_count() BETWEEN lo AND hi.
func bindRowCountBetween(gate Gate, cond Between, out rel) (dataflow.Gate[row.Row], error) {
	if cond.Not {
		return dataflow.Gate[row.Row]{}, bindErr("row_count() NOT BETWEEN is not a gate; write two gates instead")
	}
	if err := wantRowCount(cond.X); err != nil {
		return dataflow.Gate[row.Row]{}, err
	}
	low, err := wantCount(cond.Lo, out)
	if err != nil {
		return dataflow.Gate[row.Row]{}, err
	}
	high, err := wantCount(cond.Hi, out)
	if err != nil {
		return dataflow.Gate[row.Row]{}, err
	}
	if low > high {
		return dataflow.Gate[row.Row]{}, bindErr("row_count() BETWEEN %d AND %d can never hold", low, high)
	}
	return dataflow.RowCountGate[row.Row](gate.Name, gate.Policy, low, high, true, true), nil
}

// wantRowCount checks that side is the call row_count().
func wantRowCount(side Expr) error {
	call, ok := side.(Call)
	if !ok {
		return bindErr("%s is not a table-level rule; the left side of the comparison must be row_count()", str(side))
	}
	if !strings.EqualFold(call.Name, "row_count") {
		return unknownGate(call.Name)
	}
	if len(call.Args) != 0 {
		return bindErr("row_count() takes no arguments")
	}
	return nil
}

// wantCount binds a bound of row_count(): a constant whole number that is
// not negative.
func wantCount(side Expr, out rel) (int64, error) {
	bound, err := bindExpr(side, out)
	if err != nil {
		return 0, err
	}
	if !bound.konst || bound.val.Kind() != row.KindInt {
		return 0, bindErr("%s is not a whole number; a row_count() bound must be one", str(side))
	}
	if bound.val.Int() < 0 {
		return 0, bindErr("%s is negative; a row count never is", str(side))
	}
	return bound.val.Int(), nil
}
