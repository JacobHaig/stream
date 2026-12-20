package plan

import (
	"fmt"
	"math"
	"math/big"
	"strings"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The two gate rules that the engine measures rather than the table node:
// schema_matches, which needs the schema of what an epoch stages, and
// reconcile, which reads another table. Their compiled gates carry a
// *SchemaCheck or a *ReconcileCheck in dataflow.Gate.Spec.

// Named is name => value, a named argument of a gate rule, such as
// tolerance => 0.01.
type Named struct {
	Name  string
	Value Expr
}

func (Named) expr() {}

// String implements Expr.
func (named Named) String() string { return named.Name + " => " + str(named.Value) }

// SchemaCheck is what schema_matches compares a table's columns with.
type SchemaCheck struct {
	// Columns are the columns the table must have, in this order and no
	// others.
	Columns []row.Column
}

// Compare reports whether the stored schema has exactly the declared
// columns, in order, each of a type that fits. When it does not, the text
// says the first difference.
func (check *SchemaCheck) Compare(stored *row.Schema) (bool, string) {
	if stored == nil {
		return false, "the table has no columns yet"
	}
	for position, want := range check.Columns {
		if position >= stored.Len() {
			return false, "column " + want.Name + " is missing"
		}
		got := stored.Column(position)
		if !strings.EqualFold(got.Name, want.Name) {
			if _, found := stored.IndexFold(want.Name); found {
				return false, fmt.Sprintf("column %s is at place %d, want %s there", got.Name, position+1, want.Name)
			}
			return false, "column " + want.Name + " is missing"
		}
		if !typeFits(want, got) {
			return false, fmt.Sprintf("column %s is %s, want %s", want.Name, got.TypeName(), want.TypeName())
		}
	}
	if stored.Len() > len(check.Columns) {
		return false, "column " + stored.Column(len(check.Columns)).Name + " is not declared"
	}
	return true, ""
}

// String returns the columns as schema_matches lists them.
func (check *SchemaCheck) String() string {
	parts := make([]string, len(check.Columns))
	for i, column := range check.Columns {
		parts[i] = column.Name + " " + column.TypeName()
	}
	return strings.Join(parts, ", ")
}

// ReconcileCheck is what reconcile compares: a total of this table with a
// total of another.
type ReconcileCheck struct {
	// Here is the total of this table, such as sum(amount), and There the
	// total of Other.
	Here, There Call
	// Other is the other table, and OtherLocation where it is stored.
	Other         string
	OtherLocation string
	// Tolerance is how far apart the totals may be, as a share of the
	// larger of the two: 0.01 lets them differ by 1%. It is 0 for totals
	// that must be equal.
	Tolerance float64
}

// Total is a running total of a table for a reconcile: an aggregate over
// its rows.
type Total struct {
	function string
	eval     func(row.Row) row.Value // nil for count(*)
	sum      *big.Rat
	count    int64
	extreme  *big.Rat
	err      error
}

// checkTotal checks the shape of a total: a known aggregate with one
// argument, or count(*).
func checkTotal(call Call) error {
	function := strings.ToLower(call.Name)
	switch function {
	case "count":
		if len(call.Args) <= 1 {
			return nil
		}
	case "sum", "avg", "min", "max":
		if len(call.Args) == 0 {
			return bindErr("%s() needs a column", function)
		}
	default:
		return bindErr("reconcile() compares sum, count, avg, min or max, not %s", call.Name)
	}
	if len(call.Args) != 1 {
		return bindErr("%s() takes one argument", function)
	}
	return nil
}

// NewTotal returns a total of the aggregate call over rows of schema.
func NewTotal(call Call, schema *row.Schema, table string) (*Total, error) {
	if err := checkTotal(call); err != nil {
		return nil, err
	}
	total := &Total{function: strings.ToLower(call.Name), sum: new(big.Rat)}
	if len(call.Args) == 0 {
		return total, nil
	}
	bound, err := bindExpr(call.Args[0], relOf(schema, table))
	if err != nil {
		return nil, err
	}
	if total.function != "count" && !isNumeric(bound.kind) && bound.kind != row.KindNull {
		return nil, bindErr("%s(%s) needs a number; it is %s", total.function, str(call.Args[0]), sqlType(bound.kind))
	}
	total.eval = bound.eval
	return total, nil
}

// Add folds rows into the total.
func (total *Total) Add(rows zset.Batch[row.Row]) {
	for _, change := range rows {
		if total.eval == nil {
			total.count += change.Weight
			continue
		}
		value := total.eval(change.Row)
		if value.IsNull() {
			continue
		}
		total.count += change.Weight
		if total.function == "count" {
			continue
		}
		number, err := ratOf(value)
		if err != nil {
			total.err = err
			continue
		}
		switch total.function {
		case "sum", "avg":
			total.sum.Add(total.sum, number.Mul(number, new(big.Rat).SetInt64(change.Weight)))
		case "min":
			if change.Weight > 0 && (total.extreme == nil || number.Cmp(total.extreme) < 0) {
				total.extreme = number
			}
		case "max":
			if change.Weight > 0 && (total.extreme == nil || number.Cmp(total.extreme) > 0) {
				total.extreme = number
			}
		}
	}
}

// Value returns the total, nil when it is NULL: a sum, a mean, a minimum
// or a maximum of no values.
func (total *Total) Value() (*big.Rat, error) {
	if total.err != nil {
		return nil, total.err
	}
	switch total.function {
	case "count":
		return new(big.Rat).SetInt64(total.count), nil
	case "sum":
		if total.count == 0 {
			return nil, nil
		}
		return total.sum, nil
	case "avg":
		if total.count == 0 {
			return nil, nil
		}
		return new(big.Rat).Quo(total.sum, new(big.Rat).SetInt64(total.count)), nil
	}
	return total.extreme, nil
}

// ratOf returns a number exactly, as a fraction.
func ratOf(value row.Value) (*big.Rat, error) {
	switch value.Kind() {
	case row.KindInt:
		return new(big.Rat).SetInt64(value.Int()), nil
	case row.KindFloat:
		number := value.Float()
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return nil, fmt.Errorf("the total holds %v, which has no exact value", number)
		}
		return new(big.Rat).SetFloat64(number), nil
	case row.KindDecimal:
		number, read := new(big.Rat).SetString(value.String())
		if !read {
			return nil, fmt.Errorf("cannot read decimal %s", value.String())
		}
		return number, nil
	}
	return nil, fmt.Errorf("%s is not a number", value.String())
}

// Compare reports whether the two totals agree within the tolerance, and
// says what was compared.
func (check *ReconcileCheck) Compare(here, there *Total) (bool, string, error) {
	mine, err := here.Value()
	if err != nil {
		return false, "", err
	}
	theirs, err := there.Value()
	if err != nil {
		return false, "", err
	}
	text := func(number *big.Rat) string {
		if number == nil {
			return "NULL"
		}
		return number.FloatString(6)
	}
	trim := func(number string) string {
		if strings.Contains(number, ".") {
			number = strings.TrimRight(strings.TrimRight(number, "0"), ".")
		}
		return number
	}
	detail := fmt.Sprintf("%s is %s here and %s in %s", str(check.Here), trim(text(mine)), trim(text(theirs)), check.Other)
	if mine == nil || theirs == nil {
		return mine == nil && theirs == nil, detail, nil
	}
	difference := new(big.Rat).Sub(mine, theirs)
	difference.Abs(difference)
	if difference.Sign() == 0 {
		return true, detail, nil
	}
	larger := new(big.Rat).Abs(mine)
	if other := new(big.Rat).Abs(theirs); other.Cmp(larger) > 0 {
		larger = other
	}
	allowed := new(big.Rat).Mul(larger, new(big.Rat).SetFloat64(check.Tolerance))
	share, _ := new(big.Rat).Quo(difference, larger).Float64()
	detail += fmt.Sprintf(", %s%% apart", trim(fmt.Sprintf("%.4f", share*100)))
	return difference.Cmp(allowed) <= 0, detail, nil
}

// bindSchemaMatches compiles schema_matches(contract) and
// schema_matches('id BIGINT, ...'). The engine measures it; the check it
// measures against is in Checks of the table's info.
func bindSchemaMatches(gate Gate, call Call, table *Table) (dataflow.Gate[row.Row], error) {
	if len(call.Args) != 1 {
		return dataflow.Gate[row.Row]{}, bindErr("schema_matches() takes contract or a list of columns such as 'id BIGINT, amount DECIMAL(12, 2)'")
	}
	check := &SchemaCheck{}
	switch arg := call.Args[0].(type) {
	case Col:
		if !strings.EqualFold(arg.Name, "contract") || arg.Table != "" {
			return dataflow.Gate[row.Row]{}, bindErr("schema_matches() takes contract or a list of columns in quotes, not %s", str(arg))
		}
		if table.Contract == nil {
			return dataflow.Gate[row.Row]{}, bindErr("schema_matches(contract) needs a CONTRACT on table %s", table.Name)
		}
		for _, column := range table.Contract.Columns {
			check.Columns = append(check.Columns, column.column())
		}
	case Lit:
		if arg.Value.Kind() != row.KindString {
			return dataflow.Gate[row.Row]{}, bindErr("schema_matches() takes a list of columns in quotes, not %s", str(arg))
		}
		columns, err := format.ParseHints(arg.Value.Str())
		if err != nil {
			return dataflow.Gate[row.Row]{}, bindErr("schema_matches(): %v", err)
		}
		if len(columns) == 0 {
			return dataflow.Gate[row.Row]{}, bindErr("schema_matches() needs at least one column")
		}
		check.Columns = columns
	default:
		return dataflow.Gate[row.Row]{}, bindErr("schema_matches() takes contract or a list of columns in quotes, not %s", str(arg))
	}
	return dataflow.Gate[row.Row]{Name: gate.Name, Grading: gate.Grading, Kind: dataflow.GateSchema, Written: str(call), Spec: check}, nil
}

// bindReconcile compiles reconcile(total, other_table, total [, tolerance
// => share]). Each total is sum, count, avg, min or max of a column of its
// table. The other table is read as it is stored, so it may be a table of
// another pipeline.
func bindReconcile(gate Gate, call Call, out rel, table *Table, locate func(string) string) (dataflow.Gate[row.Row], error) {
	args := call.Args
	check := &ReconcileCheck{}
	if len(args) == 4 {
		named, ok := args[3].(Named)
		if !ok || !strings.EqualFold(named.Name, "tolerance") {
			return dataflow.Gate[row.Row]{}, bindErr("the fourth argument of reconcile() is tolerance => share, such as tolerance => 0.01")
		}
		lit, ok := named.Value.(Lit)
		share, number := 0.0, false
		if ok {
			share, number = toFloat(lit.Value)
		}
		if !number || share < 0 || share >= 1 {
			return dataflow.Gate[row.Row]{}, bindErr("tolerance %s is not a share from 0 up to 1, such as 0.01 for 1%%", str(named.Value))
		}
		check.Tolerance = share
		args = args[:3]
	}
	if len(args) != 3 {
		return dataflow.Gate[row.Row]{}, bindErr("reconcile() takes a total, a table and its total, such as reconcile(sum(amount), orders_raw, sum(amount))")
	}
	here, ok := args[0].(Call)
	there, also := args[2].(Call)
	if !ok || !also {
		return dataflow.Gate[row.Row]{}, bindErr("reconcile() compares two totals, such as sum(amount) or count(*)")
	}
	other, ok := args[1].(Col)
	if !ok || other.Table != "" {
		return dataflow.Gate[row.Row]{}, bindErr("the second argument of reconcile() is the name of a table, not %s", str(args[1]))
	}
	if strings.EqualFold(other.Name, table.Name) {
		return dataflow.Gate[row.Row]{}, bindErr("reconcile() compares the table with another one, not with itself")
	}
	// The total of this table binds now, against what it stores; the
	// other table's binds when it is read.
	if _, err := NewTotal(here, out.schema(), table.Name); err != nil {
		return dataflow.Gate[row.Row]{}, err
	}
	if err := checkTotal(there); err != nil {
		return dataflow.Gate[row.Row]{}, err
	}
	check.Here, check.There, check.Other, check.OtherLocation = here, there, other.Name, locate(other.Name)
	return dataflow.Gate[row.Row]{Name: gate.Name, Grading: gate.Grading, Kind: dataflow.GateReconcile, Written: str(call), Spec: check}, nil
}
