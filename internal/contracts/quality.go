package contracts

import (
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/plan"
)

// The quality dimensions, in the order they are reported.
const (
	// Completeness: the values and rows that should be there are there:
	// NOT NULL columns, "x IS NOT NULL" rules and row_count() gates.
	Completeness = "completeness"
	// Uniqueness: no key is held twice: contract keys and unique() gates.
	Uniqueness = "uniqueness"
	// Timeliness: the data is not late: the freshness bound.
	Timeliness = "timeliness"
	// Validity: values have the right type and meet their rules: the
	// contract's column types and every other expectation and gate.
	Validity = "validity"
)

// Dimensions lists the dimension names in report order.
var Dimensions = []string{Completeness, Uniqueness, Timeliness, Validity}

// The statuses of a dimension.
const (
	// StatusNone: the table declares nothing for the dimension.
	StatusNone = "none"
	// StatusUnmeasured: rules are declared, and nothing has measured them
	// yet (no update of the table completed, or no freshness reading).
	StatusUnmeasured = "unmeasured"
	// StatusOK: the last measurement met every rule.
	StatusOK = "ok"
	// StatusWarn: rows broke a rule in the last update that completed, or
	// the table passed its freshness warning level.
	StatusWarn = "warn"
	// StatusBreach: the table is later than its freshness bound.
	StatusBreach = "breach"
)

// The sources of a rule.
const (
	SourceContract    = "contract"
	SourceExpectation = "expectation"
	SourceGate        = "gate"
	SourceFreshness   = "freshness"
	// SourcePipeline is a freshness bound of the pipeline's own block in
	// stream.yaml, for a table that declares none of its own.
	SourcePipeline = "pipeline"
)

// Rule is one declared rule, under the dimension it measures.
type Rule struct {
	// Name is the expectation or gate name; empty for a contract or
	// freshness rule.
	Name string `json:"name,omitempty"`
	// Source is where the rule is declared: contract, expectation, gate,
	// freshness (a freshness.* table property) or pipeline (the
	// pipeline's freshness block).
	Source string `json:"source"`
	// Text is the rule, such as "customer IS NOT NULL".
	Text string `json:"rule"`
	// Enforced is true when rows that break the rule do not reach readers
	// (or fail the update). A rule that only warns is not enforced.
	Enforced bool `json:"enforced"`
}

// Dimension is one quality dimension of one table.
type Dimension struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Rules  []Rule `json:"rules"`
	// Passed and Failed count the rows the dimension's expectations
	// checked in the last update that completed.
	Passed int64 `json:"passed,omitempty"`
	Failed int64 `json:"failed,omitempty"`
	// Detail says what the status is based on, in one line.
	Detail string `json:"detail,omitempty"`
}

// TableQuality is the quality dimensions of one table.
type TableQuality struct {
	Table      string      `json:"table"`
	Dimensions []Dimension `json:"dimensions"`
}

// Declared sorts what a table declares into the four dimensions. A
// dimension with rules is unmeasured until Measure is applied; one with no
// rules has status none. properties are the table's properties, for a
// freshness.* bound; the contract's bound wins over them.
func Declared(promise Promise, properties map[string]string) []Dimension {
	rules := map[string][]Rule{}
	add := func(dimension string, found Rule) { rules[dimension] = append(rules[dimension], found) }
	if contract := promise.Contract; contract != nil {
		var required []string
		for _, column := range contract.Columns {
			if !column.Nullable {
				required = append(required, column.Name)
			}
		}
		if len(required) > 0 {
			add(Completeness, Rule{Source: SourceContract, Text: strings.Join(required, ", ") + " NOT NULL", Enforced: true})
		}
		if len(contract.Keys) > 0 {
			add(Uniqueness, Rule{Source: SourceContract, Text: "KEYS (" + strings.Join(contract.Keys, ", ") + ")", Enforced: true})
		}
		if len(contract.Columns) > 0 {
			add(Validity, Rule{Source: SourceContract, Text: columnTypes(contract), Enforced: true})
		}
	}
	for _, expectation := range promise.Expectations {
		dimension := Validity
		if notNullRule(expectation.Cond) {
			dimension = Completeness
		}
		add(dimension, Rule{Name: expectation.Name, Source: SourceExpectation, Text: condText(expectation.Cond),
			Enforced: enforced(expectation.Policy)})
	}
	for _, gate := range promise.Gates {
		add(gateDimension(gate.Cond), Rule{Name: gate.Name, Source: SourceGate, Text: condText(gate.Cond),
			Enforced: gateEnforced(gate.Grading)})
	}
	if bound, source := freshnessBound(promise.Contract, properties); bound.Bounded() {
		add(Timeliness, Rule{Source: source, Text: bound.String(), Enforced: false})
	}
	dimensions := make([]Dimension, len(Dimensions))
	for index, name := range Dimensions {
		found := rules[name]
		dimensions[index] = Dimension{Name: name, Status: StatusUnmeasured, Rules: found}
		if len(found) == 0 {
			dimensions[index].Status, dimensions[index].Rules = StatusNone, []Rule{}
		}
	}
	return dimensions
}

// columnTypes is the contract's columns and types, as one rule's text.
func columnTypes(contract *plan.Contract) string {
	parts := make([]string, len(contract.Columns))
	for index, column := range contract.Columns {
		parts[index] = column.Name + " " + column.TypeName()
	}
	return strings.Join(parts, ", ")
}

// freshnessBound is the freshness bound a table declares, and where: the
// contract's, else its freshness.* properties. A pipeline's own block in
// stream.yaml is not the table's promise and is left out.
func freshnessBound(contract *plan.Contract, properties map[string]string) (freshness.Declaration, string) {
	if contract != nil && contract.ServiceLevel.Freshness.Bounded() {
		return contract.ServiceLevel.Freshness, SourceContract
	}
	declared, err := freshness.FromProperties(properties)
	if err != nil {
		return freshness.Declaration{}, ""
	}
	return declared, SourceFreshness
}

// notNullRule reports whether a condition only checks that columns are not
// NULL: "x IS NOT NULL", or several of them joined by AND.
func notNullRule(cond plan.Expr) bool {
	switch typed := cond.(type) {
	case plan.Unary:
		return typed.Op == plan.OpIsNotNull
	case plan.Binary:
		return typed.Op == plan.OpAnd && notNullRule(typed.L) && notNullRule(typed.R)
	}
	return false
}

// gateDimension is the dimension a gate measures: unique() measures
// uniqueness; row_count() and reconcile() completeness (whether the rows
// are all there); range(), outliers_iqr(), schema_matches() and any other
// rule validity.
func gateDimension(cond plan.Expr) string {
	switch strings.ToLower(ruleFunction(cond)) {
	case "unique":
		return Uniqueness
	case "row_count", "reconcile":
		return Completeness
	}
	return Validity
}

// ruleFunction is the function a gate rule measures: the call itself, or
// the call a comparison or a BETWEEN compares.
func ruleFunction(cond plan.Expr) string {
	switch typed := cond.(type) {
	case plan.Call:
		return typed.Name
	case plan.Binary:
		if name := ruleFunction(typed.L); name != "" {
			return name
		}
		return ruleFunction(typed.R)
	case plan.Between:
		return ruleFunction(typed.X)
	}
	return ""
}

// Counts are the rows one expectation checked in one update.
type Counts struct {
	Passed int64
	Failed int64
}

// Measurement is what the service measured of one table.
type Measurement struct {
	// Completed is true when an update of the table has completed, so its
	// contract, keys and enforcing gates held at least once.
	Completed bool
	// Update names the update the counts are from, for the detail line.
	Update string
	// Expectations are the counts of the last update that completed, by
	// expectation name.
	Expectations map[string]Counts
	// FailedGates are the gates that failed in that update, by name, with
	// the level each reached: "warn", "error" or "critical".
	FailedGates map[string]string
	// Freshness is the table's freshness level: "ok", "warn" or "breach";
	// empty when there is no reading.
	Freshness string
	// FreshnessDetail describes the reading, such as "42s behind".
	FreshnessDetail string
}

// Measure sets the status of each dimension from a measurement.
func Measure(dimensions []Dimension, measured Measurement) []Dimension {
	out := make([]Dimension, len(dimensions))
	for index, dimension := range dimensions {
		out[index] = measureOne(dimension, measured)
	}
	return out
}

func measureOne(dimension Dimension, measured Measurement) Dimension {
	if len(dimension.Rules) == 0 {
		dimension.Status = StatusNone
		return dimension
	}
	if dimension.Name == Timeliness {
		switch measured.Freshness {
		case StatusOK, StatusWarn, StatusBreach:
			dimension.Status, dimension.Detail = measured.Freshness, measured.FreshnessDetail
		default:
			dimension.Status, dimension.Detail = StatusUnmeasured, "no freshness reading yet"
		}
		return dimension
	}
	if !measured.Completed {
		dimension.Status, dimension.Detail = StatusUnmeasured, "no update of the table has completed"
		return dimension
	}
	var broken, failedGates []string
	for _, declared := range dimension.Rules {
		if severity, failed := measured.FailedGates[declared.Name]; failed && declared.Source == SourceGate {
			failedGates = append(failedGates, fmt.Sprintf("%s (%s)", declared.Name, severity))
		}
		if declared.Source != SourceExpectation {
			continue
		}
		counts := measured.Expectations[declared.Name]
		dimension.Passed += counts.Passed
		dimension.Failed += counts.Failed
		if counts.Failed > 0 {
			broken = append(broken, declared.Name)
		}
	}
	dimension.Status = StatusOK
	dimension.Detail = "met in update " + measured.Update
	var problems []string
	if len(broken) > 0 {
		problems = append(problems, fmt.Sprintf("%d of %d rows broke %s", dimension.Failed,
			dimension.Passed+dimension.Failed, strings.Join(broken, ", ")))
	}
	if len(failedGates) > 0 {
		problems = append(problems, "gate "+strings.Join(failedGates, ", ")+" failed")
	}
	if len(problems) > 0 {
		dimension.Status = StatusWarn
		dimension.Detail = strings.Join(problems, "; ") + " in update " + measured.Update
	}
	return dimension
}
