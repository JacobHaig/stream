package plan

import (
	"fmt"
	"math"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// Gate is a named rule about a table's resulting contents, rather than
// about one of its rows. Cond is one of:
//
//	unique(col, ...)                      no key is held more than once
//	row_count() >= n                      and <=, <, >, =
//	row_count() BETWEEN lo AND hi
//	range(col, lo, hi)                    no value is outside lo to hi
//	outliers_iqr(col [, factor])          no value is past Tukey's fences
//	schema_matches(contract)              the columns are those of the contract
//	schema_matches('id BIGINT, ...')      the columns are those listed
//	reconcile(sum(col), other, sum(col) [, tolerance => 0.01])
//	                                      a total agrees with another table's
//
// Grading says what a failure is and what is done about it: the levels the
// gate can reach and the action of each (see dataflow.Grading). A gate
// with no levels declared warns.
type Gate struct {
	Name    string
	Cond    Expr
	Grading Grading
}

// Grading is how a gate's result is judged and acted on.
type Grading = dataflow.Grading

// Level is one graded threshold of a gate.
type Level = dataflow.Level

// Severity is a level of a gate: warn, error or critical.
type Severity = dataflow.Severity

// GateAction is what the engine does when a gate reaches a level.
type GateAction = dataflow.GateAction

// The severities and actions of gate levels.
const (
	SeverityWarn     = dataflow.SeverityWarn
	SeverityError    = dataflow.SeverityError
	SeverityCritical = dataflow.SeverityCritical

	ActionLog           = dataflow.ActionLog
	ActionFailUpdate    = dataflow.ActionFailUpdate
	ActionQuarantine    = dataflow.ActionQuarantine
	ActionPausePipeline = dataflow.ActionPausePipeline
)

// WarnOnly is the grading of a gate with no levels: a failure is a
// warning, logged. FailOnly is that of ON VIOLATION FAIL UPDATE.
func WarnOnly() Grading { return dataflow.WarnOnly() }

// FailOnly: see WarnOnly.
func FailOnly() Grading { return dataflow.FailOnly() }

// IsGateRule reports whether name is one of the functions a gate rule is
// written with. They are not scalar functions: they say nothing about one
// row, so they bind only inside a gate, and the SQL binder leaves them
// unresolved for bindGates to read.
func IsGateRule(name string) bool {
	switch strings.ToLower(name) {
	case "unique", "row_count", "range", "outliers_iqr", "schema_matches", "reconcile":
		return true
	}
	return false
}

// gateText returns the rule text of a gate as it goes into a table's
// definition, and so into its fingerprint.
func gateText(gate Gate) string {
	return fmt.Sprintf("%s: %s %s", gate.Name, str(gate.Cond), GradingText(gate.Grading))
}

// GradingText writes a grading for a definition, an Explain tree and a
// format: the levels, NON BLOCKING and RETRIES.
func GradingText(grading Grading) string {
	if len(grading.Levels) == 0 {
		return dataflow.WarnOnly().String()
	}
	return grading.String()
}

// BindGates compiles the gates of a table against the schema of its
// stored rows, as a check of the stored table does: no query is compiled.
// storage is where the pipeline's tables are, for a reconcile with another
// table.
func BindGates(table *Table, stored *row.Schema, storage string) ([]dataflow.Gate[row.Row], error) {
	locate := func(name string) string { return TableLocation(storage, name) }
	compiled, _, err := bindGates(table, relOf(stored, table.Name), map[string]bool{}, locate)
	return compiled, err
}

// bindGates compiles the table-level rules of a table against the schema of
// its stored rows. It returns the compiled gates and their texts for
// Explain. locate returns where a table named in a reconcile is stored.
func bindGates(table *Table, out rel, seen map[string]bool, locate func(string) string) ([]dataflow.Gate[row.Row], []string, error) {
	var compiled []dataflow.Gate[row.Row]
	var texts []string
	for _, gate := range table.Gates {
		if gate.Name == "" {
			return nil, nil, bindErr("gate %s has no name", str(gate.Cond))
		}
		if seen[gate.Name] && gate.Name == dataflow.LateRule {
			return nil, nil, bindErr("gate %s: the name is the rule late rows are quarantined under (%s = quarantine); choose another", gate.Name, LateRowsProperty)
		}
		if seen[gate.Name] {
			return nil, nil, bindErr("gate %s is defined twice", gate.Name)
		}
		seen[gate.Name] = true
		if len(gate.Grading.Levels) == 0 {
			gate.Grading.Levels = dataflow.WarnOnly().Levels
		}
		one, err := bindGate(gate, out, table, locate)
		if err != nil {
			return nil, nil, prefixed("gate "+gate.Name, err)
		}
		if err := checkGrading(one, table); err != nil {
			return nil, nil, prefixed("gate "+gate.Name, err)
		}
		compiled = append(compiled, one)
		texts = append(texts, fmt.Sprintf("%s: %s %s", gate.Name, one.Rule(), GradingText(gate.Grading)))
	}
	return compiled, texts, nil
}

// checkGrading checks that a gate's levels make sense for its rule and its
// table.
func checkGrading(gate dataflow.Gate[row.Row], table *Table) error {
	grading := gate.Grading
	var last dataflow.Severity
	for _, level := range grading.Levels {
		if level.Severity <= last {
			return bindErr("the levels must be in the order WARN, ERROR, CRITICAL, each at most once")
		}
		last = level.Severity
		if level.Fraction != 0 && (level.Fraction <= 0 || level.Fraction >= 1) {
			return bindErr("%s AT %s: a fraction must be above 0 and below 1", strings.ToUpper(level.Severity.String()), level.Threshold())
		}
		if level.Fraction == 0 && level.Count < 1 {
			return bindErr("%s AT %s: a count must be 1 or more", strings.ToUpper(level.Severity.String()), level.Threshold())
		}
		if gate.Kind.PassFail() && (level.Fraction != 0 || level.Count > 1) {
			return bindErr("%s passes or fails as a whole, so its only threshold is AT 1", gate.Kind)
		}
		switch level.Action {
		case dataflow.ActionFailUpdate:
			if grading.NonBlocking {
				return bindErr("a NON BLOCKING gate cannot FAIL UPDATE; it may LOG or PAUSE PIPELINE")
			}
		case dataflow.ActionQuarantine:
			if grading.NonBlocking {
				return bindErr("a NON BLOCKING gate cannot QUARANTINE; it may LOG or PAUSE PIPELINE")
			}
			if !gate.Kind.RowLevel() {
				return bindErr("%s does not name the rows that break it, so it cannot QUARANTINE them; only range() and outliers_iqr() can", gate.Kind)
			}
			if table.Kind != StreamingTable || table.CDC != nil {
				return bindErr("QUARANTINE keeps new rows out of a streaming table; %s is a %s, whose stored rows are updated in place", table.Name, table.Kind)
			}
		}
	}
	if gate.Kind == dataflow.GateReconcile && !grading.NonBlocking {
		return bindErr("reconcile() reads the tables as committed, so it runs after the update commits: declare it NON BLOCKING")
	}
	if grading.Retries < 0 {
		return bindErr("RETRIES must not be negative")
	}
	if grading.Retries > 0 && gate.Kind != dataflow.GateReconcile {
		return bindErr("RETRIES is for a rule that reads another table, reconcile(); %s reads nothing", gate.Kind)
	}
	return nil
}

func bindGate(gate Gate, out rel, table *Table, locate func(string) string) (dataflow.Gate[row.Row], error) {
	switch cond := gate.Cond.(type) {
	case nil:
		return dataflow.Gate[row.Row]{}, bindErr("missing rule")
	case Call:
		switch strings.ToLower(cond.Name) {
		case "unique":
			return bindUnique(gate, cond, out)
		case "range":
			return bindRange(gate, cond, out)
		case "outliers_iqr":
			return bindOutliers(gate, cond, out)
		case "schema_matches":
			return bindSchemaMatches(gate, cond, table)
		case "reconcile":
			return bindReconcile(gate, cond, out, table, locate)
		case "row_count":
			return dataflow.Gate[row.Row]{}, bindErr("row_count() alone is not a rule; compare it, such as row_count() >= 1")
		}
		return dataflow.Gate[row.Row]{}, unknownGate(cond.Name)
	case Binary:
		return bindRowCountCompare(gate, cond, out)
	case Between:
		return bindRowCountBetween(gate, cond, out)
	}
	return dataflow.Gate[row.Row]{}, bindErr("%s is not a table-level rule; write unique(column, ...), range(), outliers_iqr(), schema_matches(), reconcile() or a comparison on row_count()", str(gate.Cond))
}

func unknownGate(name string) error {
	return bindErr("unknown table-level rule %s; the rules are unique, row_count, range, outliers_iqr, schema_matches and reconcile", strings.ToLower(name))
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
	return dataflow.UniqueGate(gate.Name, gate.Grading, columns, key, text), nil
}

// bindRange compiles range(col, lo, hi): a row breaks it when its value is
// below lo or above hi. A NULL bound leaves that side open, and a row
// whose value is NULL breaks nothing, as a SQL CHECK lets NULL pass.
func bindRange(gate Gate, call Call, out rel) (dataflow.Gate[row.Row], error) {
	if len(call.Args) != 3 {
		return dataflow.Gate[row.Row]{}, bindErr("range() takes a column, a low bound and a high bound, such as range(amount, 0, 10000)")
	}
	value := call.Args[0]
	if _, err := bindExpr(value, out); err != nil {
		return dataflow.Gate[row.Row]{}, err
	}
	var sides []Expr
	for i, bound := range call.Args[1:] {
		low := i == 0
		checked, err := bindExpr(bound, out)
		if err != nil {
			return dataflow.Gate[row.Row]{}, err
		}
		if !checked.konst {
			return dataflow.Gate[row.Row]{}, bindErr("%s is not a constant; the bounds of range() must be", str(bound))
		}
		if checked.val.IsNull() {
			continue // an open side
		}
		if low {
			sides = append(sides, Binary{Op: OpLt, L: value, R: bound})
		} else {
			sides = append(sides, Binary{Op: OpGt, L: value, R: bound})
		}
	}
	if len(sides) == 0 {
		return dataflow.Gate[row.Row]{}, bindErr("range() with two NULL bounds holds for every row; give at least one bound")
	}
	var outside Expr = sides[0]
	if len(sides) == 2 {
		outside = Binary{Op: OpOr, L: sides[0], R: sides[1]}
	}
	bound, err := bindExpr(outside, out)
	if err != nil {
		return dataflow.Gate[row.Row]{}, err
	}
	if bound.kind != row.KindBool && bound.kind != row.KindNull {
		return dataflow.Gate[row.Row]{}, bindErr("range(%s, ...) compares values that are not comparable", str(value))
	}
	return dataflow.Gate[row.Row]{Name: gate.Name, Grading: gate.Grading, Kind: dataflow.GateRange,
		Breaks: bound.pred(), Written: str(call)}, nil
}

// bindOutliers compiles outliers_iqr(col [, factor]): a value is an
// outlier when it is more than factor times the interquartile range below
// the first quartile or above the third. factor is 1.5 when it is left
// out, as in Tukey's rule.
func bindOutliers(gate Gate, call Call, out rel) (dataflow.Gate[row.Row], error) {
	if len(call.Args) < 1 || len(call.Args) > 2 {
		return dataflow.Gate[row.Row]{}, bindErr("outliers_iqr() takes a column and an optional factor, such as outliers_iqr(amount, 3)")
	}
	value, err := bindExpr(call.Args[0], out)
	if err != nil {
		return dataflow.Gate[row.Row]{}, err
	}
	if !isNumeric(value.kind) {
		return dataflow.Gate[row.Row]{}, bindErr("outliers_iqr() needs a number; %s is %s", str(call.Args[0]), sqlType(value.kind))
	}
	factor := 1.5
	if len(call.Args) == 2 {
		given, err := bindExpr(call.Args[1], out)
		if err != nil {
			return dataflow.Gate[row.Row]{}, err
		}
		number, isNumber := toFloat(given.val)
		if !given.konst || !isNumber || number <= 0 || math.IsInf(number, 0) || math.IsNaN(number) {
			return dataflow.Gate[row.Row]{}, bindErr("%s is not a positive number; the factor of outliers_iqr() must be one", str(call.Args[1]))
		}
		factor = number
	}
	eval := value.eval
	number := func(stored row.Row) (float64, bool) {
		measured, isNumber := toFloat(eval(stored))
		return measured, isNumber && !math.IsNaN(measured)
	}
	return dataflow.Gate[row.Row]{Name: gate.Name, Grading: gate.Grading, Kind: dataflow.GateOutliers,
		Number: number, Factor: factor, Written: str(call)}, nil
}

// row_count is compiled by the two functions below.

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
		return dataflow.RowCountGate[row.Row](gate.Name, gate.Grading, bound, 0, true, false), nil
	case OpGt:
		return dataflow.RowCountGate[row.Row](gate.Name, gate.Grading, bound+1, 0, true, false), nil
	case OpLe:
		return dataflow.RowCountGate[row.Row](gate.Name, gate.Grading, 0, bound, false, true), nil
	case OpLt:
		return dataflow.RowCountGate[row.Row](gate.Name, gate.Grading, 0, bound-1, false, true), nil
	case OpEq:
		return dataflow.RowCountGate[row.Row](gate.Name, gate.Grading, bound, bound, true, true), nil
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
	return dataflow.RowCountGate[row.Row](gate.Name, gate.Grading, low, high, true, true), nil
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

// BindReportChecks compiles the expectations of a table that only report
// (the warn policy) against the schema of its stored rows, so that they
// can be measured over those rows without computing the table again. It
// is an error for an AUTO CDC table, whose expectations read the change
// events, not the stored rows.
func BindReportChecks(table *Table, stored *row.Schema) ([]dataflow.Expectation[row.Row], error) {
	if table.Kind == AutoCDC || table.Kind == AutoCDCHistory {
		return nil, bindErr("table %s: the expectations of an AUTO CDC table read its change events, not its stored rows", table.Name)
	}
	var reporting []Expectation
	for _, expectation := range table.Expectations {
		if expectation.Policy == Warn {
			reporting = append(reporting, expectation)
		}
	}
	compiled, _, _, err := bindExpectations(reporting, relOf(stored, table.Name), map[string]bool{})
	return compiled, err
}
