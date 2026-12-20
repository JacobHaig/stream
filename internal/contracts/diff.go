// Package contracts compares what tables promise their readers, and sorts
// those promises into quality dimensions (ADR-0038).
//
// A table promises its readers its contract (columns, types, NULLs, keys,
// rescued data and a freshness bound) and the rules the engine enforces on
// its rows: expectations that drop, quarantine or fail, and gates that
// fail. A rule that only warns lets a bad row in, so it promises nothing.
//
// The diff takes the reader's side. plan.Compare takes the producer's: it
// says what a change costs the table (a full refresh or not). The two can
// differ. Making a column NOT NULL needs a full refresh, because old rows
// may hold NULL, but no reader breaks when NULLs stop coming.
package contracts

import (
	"fmt"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// Promise is what one table promises its readers.
type Promise struct {
	// Table is the name the diff matches tables by: the table name, or
	// "pipeline.table" when the tables of several pipelines are compared.
	Table    string
	Contract *plan.Contract
	// Expectations and Gates are the table's row and table rules.
	Expectations []plan.Expectation
	Gates        []plan.Gate
	// RulesKnown says whether Expectations and Gates are known. The
	// catalog records the contract only, so a recorded version does not
	// know them, and the diff does not compare them.
	RulesKnown bool
}

// PromiseOf returns what a table definition promises, under the name.
func PromiseOf(name string, table *plan.Table) Promise {
	return Promise{Table: name, Contract: table.Contract, Expectations: table.Expectations,
		Gates: table.Gates, RulesKnown: true}
}

// promises reports whether the table promises its readers anything.
func (promise Promise) promises() bool {
	if promise.Contract != nil {
		return true
	}
	return slices.ContainsFunc(promise.Expectations, func(rule plan.Expectation) bool { return enforced(rule.Policy) }) ||
		slices.ContainsFunc(promise.Gates, func(rule plan.Gate) bool { return gateEnforced(rule.Grading) })
}

// enforced reports whether a rule with the policy keeps the rows that break
// it from readers: every policy but warn.
func enforced(policy plan.Policy) bool { return policy != plan.Warn }

// gateEnforced reports whether a gate with the grading keeps the rows that
// break it from readers: a level that fails the update or quarantines the
// rows. A gate that only logs or pauses the pipeline lets the rows in.
func gateEnforced(grading plan.Grading) bool {
	return grading.Has(plan.ActionFailUpdate) || grading.Has(plan.ActionQuarantine)
}

// The kinds of change. They are the stable part of the JSON report.
const (
	TableAdded           = "table_added"
	TableRemoved         = "table_removed"
	ContractAdded        = "contract_added"
	ContractRemoved      = "contract_removed"
	ColumnAdded          = "column_added"
	ColumnRemoved        = "column_removed"
	TypeWidened          = "type_widened"
	TypeNarrowed         = "type_narrowed"
	TypeChanged          = "type_changed"
	NowNotNull           = "now_not_null"
	NowNullable          = "now_nullable"
	KeyAdded             = "key_added"
	KeyStrengthened      = "key_strengthened"
	KeyChanged           = "key_changed"
	KeyRemoved           = "key_removed"
	ViolationModeChanged = "violation_mode_changed"
	RescuedDataAllowed   = "rescued_data_allowed"
	RescuedDataRefused   = "rescued_data_refused"
	FreshnessAdded       = "freshness_added"
	FreshnessTightened   = "freshness_tightened"
	FreshnessLoosened    = "freshness_loosened"
	FreshnessChanged     = "freshness_changed"
	FreshnessRemoved     = "freshness_removed"
	RequirementChanged   = "requirement_changed"
	RuleAdded            = "rule_added"
	RuleRemoved          = "rule_removed"
	RuleChanged          = "rule_changed"
	RuleEnforced         = "rule_enforced"
	RuleNoLongerEnforced = "rule_no_longer_enforced"
	RuleActionChanged    = "rule_action_changed"
	AllowedValueAdded    = "allowed_value_added"
	AllowedValueRemoved  = "allowed_value_removed"
)

// contractVersionDefault is the major version of a contract that declares
// none: the engine gives a first contract version 1.0.
const contractVersionDefault = 1

// Change is one change to what a table promises its readers.
type Change struct {
	// Kind is one of the kind constants, such as column_removed.
	Kind string `json:"kind"`
	// Column names the column the change is about, when there is one.
	Column string `json:"column,omitempty"`
	// Rule names the expectation or gate the change is about.
	Rule string `json:"rule,omitempty"`
	// Breaking is true when a reader that relied on the old promise can
	// break: a column it reads is gone, a value it handles no longer
	// arrives, or a guarantee it relied on is weaker.
	Breaking bool `json:"breaking"`
	// Detail says what changed, in one line.
	Detail string `json:"detail"`
}

// String formats the change as one line: its class, then its detail.
func (change Change) String() string {
	if change.Breaking {
		return "breaking: " + change.Detail
	}
	return "compatible: " + change.Detail
}

// TableDiff is every change to one table's promise.
type TableDiff struct {
	Table string `json:"table"`
	// OldVersion and NewVersion are the contract versions on each side,
	// empty where that side declares none.
	OldVersion string   `json:"old_version,omitempty"`
	NewVersion string   `json:"new_version,omitempty"`
	Changes    []Change `json:"changes"`
	// Breaking is true when one of the changes is breaking.
	Breaking bool `json:"breaking"`
	// Announced is true when the breaking changes come with a new major
	// contract version: the new contract declares a VERSION whose major
	// number is above the old one's. An announced break does not fail.
	Announced bool `json:"announced,omitempty"`
	// recorded is the old contract with its version, for Refusal.
	recorded *plan.Contract
}

// Failing reports whether the table has a breaking change that its version
// does not announce.
func (diff TableDiff) Failing() bool { return diff.Breaking && !diff.Announced }

// Report is the diff of two sets of tables.
type Report struct {
	// Tables are the tables whose promise changed, by name.
	Tables []TableDiff `json:"tables"`
	// Unchanged counts the tables whose promise did not change.
	Unchanged int `json:"unchanged"`
	// Breaking counts the breaking changes, and Compatible the others.
	Breaking   int `json:"breaking"`
	Compatible int `json:"compatible"`
	// Failing is true when a table has a breaking change that its version
	// does not announce. `stream contract diff` exits 1 then.
	Failing bool `json:"failing"`
}

// Diff compares two sets of tables, matched by Promise.Table. A table that
// promises nothing on either side is left out.
func Diff(old, new []Promise) Report {
	report := Report{Tables: []TableDiff{}}
	oldByName := map[string]Promise{}
	for _, promise := range old {
		oldByName[promise.Table] = promise
	}
	newByName := map[string]Promise{}
	for _, promise := range new {
		newByName[promise.Table] = promise
	}
	names := make([]string, 0, len(oldByName)+len(newByName))
	for name := range oldByName {
		names = append(names, name)
	}
	for name := range newByName {
		if _, seen := oldByName[name]; !seen {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		oldPromise, hasOld := oldByName[name]
		newPromise, hasNew := newByName[name]
		var diff TableDiff
		switch {
		case hasOld && hasNew:
			diff = DiffTable(oldPromise, newPromise)
		case hasOld:
			if !oldPromise.promises() {
				continue
			}
			diff = TableDiff{Table: name, OldVersion: versionText(oldPromise.Contract), Breaking: true,
				Changes: []Change{{Kind: TableRemoved, Breaking: true, Detail: "table " + name + " is removed"}}}
		default:
			if !newPromise.promises() {
				continue
			}
			diff = TableDiff{Table: name, NewVersion: versionText(newPromise.Contract),
				Changes: []Change{{Kind: TableAdded, Detail: "table " + name + " is added"}}}
		}
		if len(diff.Changes) == 0 {
			report.Unchanged++
			continue
		}
		for _, change := range diff.Changes {
			if change.Breaking {
				report.Breaking++
			} else {
				report.Compatible++
			}
		}
		report.Failing = report.Failing || diff.Failing()
		report.Tables = append(report.Tables, diff)
	}
	return report
}

// DiffTable compares two versions of one table's promise.
func DiffTable(old, new Promise) TableDiff {
	diff := TableDiff{Table: new.Table, OldVersion: versionText(old.Contract), NewVersion: versionText(new.Contract)}
	diff.Changes = DiffContracts(old.Contract, new.Contract)
	if old.RulesKnown && new.RulesKnown {
		diff.Changes = append(diff.Changes, diffExpectations(old.Expectations, new.Expectations)...)
		diff.Changes = append(diff.Changes, diffGates(old.Gates, new.Gates)...)
	}
	diff.Breaking = slices.ContainsFunc(diff.Changes, func(change Change) bool { return change.Breaking })
	diff.Announced = diff.Breaking && Announces(old.Contract, new.Contract)
	diff.recorded = old.Contract
	return diff
}

// versionText is the declared version of a contract, empty when there is
// no contract or it declares no version.
func versionText(contract *plan.Contract) string {
	if contract == nil || contract.Version.Zero() {
		return ""
	}
	return contract.Version.String()
}

// Announces reports whether the new contract announces a breaking change:
// it declares a VERSION whose major number is above the old contract's. An
// old contract with no version counts as 1.0, the version the engine gives
// a first contract.
func Announces(old, new *plan.Contract) bool {
	if new == nil || new.Version.Zero() {
		return false
	}
	oldMajor := contractVersionDefault
	if old != nil && !old.Version.Zero() {
		oldMajor = old.Version.Major
	}
	return new.Version.Major > oldMajor
}

// NextMajor is the version a contract should declare to announce a
// breaking change from the old one.
func NextMajor(old *plan.Contract) plan.ContractVersion {
	major := contractVersionDefault
	if old != nil && !old.Version.Zero() {
		major = old.Version.Major
	}
	return plan.ContractVersion{Major: major + 1}
}

// DiffContracts compares two contracts from the reader's side. Either may
// be nil: a table that starts declaring a contract adds a promise, and one
// that stops declaring it removes every promise.
func DiffContracts(old, new *plan.Contract) []Change {
	switch {
	case old == nil && new == nil:
		return nil
	case old == nil:
		return []Change{{Kind: ContractAdded, Detail: "a contract is declared"}}
	case new == nil:
		return []Change{{Kind: ContractRemoved, Breaking: true, Detail: "the contract is removed, and every promise in it"}}
	}
	var changes []Change
	for _, oldColumn := range old.Columns {
		newColumn, kept := new.Column(oldColumn.Name)
		if !kept {
			changes = append(changes, Change{Kind: ColumnRemoved, Column: oldColumn.Name, Breaking: true,
				Detail: fmt.Sprintf("column %s is removed", oldColumn.Name)})
			continue
		}
		changes = append(changes, diffColumn(oldColumn, newColumn)...)
	}
	for _, newColumn := range new.Columns {
		if _, existed := old.Column(newColumn.Name); !existed {
			changes = append(changes, Change{Kind: ColumnAdded, Column: newColumn.Name,
				Detail: fmt.Sprintf("column %s is added", newColumn)})
		}
	}
	if change, changed := diffKeys(old.Keys, new.Keys); changed {
		changes = append(changes, change)
	}
	if old.Mode != new.Mode {
		changes = append(changes, Change{Kind: ViolationModeChanged,
			Detail: fmt.Sprintf("on violation %s becomes %s; rows that break the contract still never reach readers",
				strings.ToUpper(old.Mode.String()), strings.ToUpper(new.Mode.String()))})
	}
	switch {
	case !old.AllowRescued && new.AllowRescued:
		changes = append(changes, Change{Kind: RescuedDataAllowed, Breaking: true,
			Detail: "_rescued_data may now hold data the contract does not describe"})
	case old.AllowRescued && !new.AllowRescued:
		changes = append(changes, Change{Kind: RescuedDataRefused, Detail: "_rescued_data is now always empty"})
	}
	if change, changed := diffFreshness(old.ServiceLevel, new.ServiceLevel); changed {
		changes = append(changes, change)
	}
	if !slices.EqualFunc(old.Requires, new.Requires, sameRequirement) {
		changes = append(changes, Change{Kind: RequirementChanged,
			Detail: "what the table needs from its inputs changed; its readers are not affected"})
	}
	return changes
}

// diffColumn compares one column that both contracts declare.
func diffColumn(old, new plan.ContractColumn) []Change {
	var changes []Change
	switch typeChange(old, new) {
	case TypeWidened:
		changes = append(changes, Change{Kind: TypeWidened, Column: new.Name,
			Detail: fmt.Sprintf("column %s widens from %s to %s", new.Name, old.TypeName(), new.TypeName())})
	case TypeNarrowed:
		changes = append(changes, Change{Kind: TypeNarrowed, Column: new.Name, Breaking: true,
			Detail: fmt.Sprintf("column %s narrows from %s to %s", new.Name, old.TypeName(), new.TypeName())})
	case TypeChanged:
		changes = append(changes, Change{Kind: TypeChanged, Column: new.Name, Breaking: true,
			Detail: fmt.Sprintf("column %s changes type from %s to %s", new.Name, old.TypeName(), new.TypeName())})
	}
	switch {
	case old.Nullable && !new.Nullable:
		changes = append(changes, Change{Kind: NowNotNull, Column: new.Name,
			Detail: fmt.Sprintf("column %s is now NOT NULL", new.Name)})
	case !old.Nullable && new.Nullable:
		changes = append(changes, Change{Kind: NowNullable, Column: new.Name, Breaking: true,
			Detail: fmt.Sprintf("column %s may now be NULL", new.Name)})
	}
	return changes
}

// typeChange classifies a change of a column's type: "" when the type is
// the same, TypeWidened when every old value still fits, TypeNarrowed when
// it is the other way round, and TypeChanged otherwise.
func typeChange(old, new plan.ContractColumn) string {
	if old.Kind == new.Kind && old.Precision == new.Precision && old.Scale == new.Scale && old.Nested == new.Nested {
		return ""
	}
	if old.Kind == new.Kind && old.Kind.Nested() {
		return TypeChanged
	}
	if old.Kind == row.KindDecimal && new.Kind == row.KindDecimal {
		switch {
		case old.Scale != new.Scale:
			return TypeChanged
		case new.Precision > old.Precision:
			return TypeWidened
		default:
			return TypeNarrowed
		}
	}
	switch {
	case old.Kind == new.Kind:
		return ""
	case row.CanWiden(old.Kind, new.Kind):
		return TypeWidened
	case row.CanWiden(new.Kind, old.Kind):
		return TypeNarrowed
	}
	return TypeChanged
}

// diffKeys compares the declared keys. Rows unique by a set of columns are
// unique by any larger set, so a key that keeps only some of its columns
// promises more, and one that gains a column promises less.
func diffKeys(old, new []string) (Change, bool) {
	switch {
	case slices.Equal(old, new):
		return Change{}, false
	case len(old) == 0:
		return Change{Kind: KeyAdded, Detail: "rows are now unique by " + strings.Join(new, ", ")}, true
	case len(new) == 0:
		return Change{Kind: KeyRemoved, Breaking: true,
			Detail: "rows are no longer promised unique by " + strings.Join(old, ", ")}, true
	case subset(new, old):
		return Change{Kind: KeyStrengthened,
			Detail: fmt.Sprintf("the key %s becomes %s, which promises more", strings.Join(old, ", "), strings.Join(new, ", "))}, true
	}
	return Change{Kind: KeyChanged, Breaking: true,
		Detail: fmt.Sprintf("the key %s becomes %s", strings.Join(old, ", "), strings.Join(new, ", "))}, true
}

// subset reports whether every member of part is in whole.
func subset(part, whole []string) bool {
	for _, member := range part {
		if !slices.Contains(whole, member) {
			return false
		}
	}
	return true
}

// diffFreshness compares the freshness bounds. The bound a reader relies on
// is the breach bound (error_after) of one measure; the warning level is
// for the operator.
func diffFreshness(old, new plan.ServiceLevel) (Change, bool) {
	oldBound, newBound := old.Freshness, new.Freshness
	switch {
	case !oldBound.Bounded() && !newBound.Bounded():
		return Change{}, false
	case !oldBound.Bounded():
		return Change{Kind: FreshnessAdded, Detail: "freshness is promised: " + newBound.String()}, true
	case !newBound.Bounded():
		return Change{Kind: FreshnessRemoved, Breaking: true, Detail: "freshness is no longer promised (was " + oldBound.String() + ")"}, true
	case oldBound.Of() != newBound.Of():
		return Change{Kind: FreshnessChanged, Breaking: true,
			Detail: fmt.Sprintf("freshness measures %s instead of %s", newBound.Of(), oldBound.Of())}, true
	case newBound.ErrorAfter > oldBound.ErrorAfter:
		return Change{Kind: FreshnessLoosened, Breaking: true,
			Detail: fmt.Sprintf("data may be %s late instead of %s", newBound.ErrorAfter, oldBound.ErrorAfter)}, true
	case newBound.ErrorAfter < oldBound.ErrorAfter:
		return Change{Kind: FreshnessTightened,
			Detail: fmt.Sprintf("data may be %s late instead of %s", newBound.ErrorAfter, oldBound.ErrorAfter)}, true
	}
	return Change{}, false
}

// sameRequirement reports whether two input requirements ask for the same.
func sameRequirement(left, right plan.Requirement) bool {
	return left.Input == right.Input && slices.Equal(left.Columns, right.Columns) && slices.Equal(left.Keys, right.Keys)
}

// rule is an expectation or a gate, as the diff compares it.
type rule struct {
	name     string
	cond     plan.Expr
	enforced bool
	// handling is what is done on a violation, as SQL writes it: the
	// policy of an expectation, or the levels of a gate. lead goes before
	// it in a sentence.
	handling string
	lead     string
	kind     string // "expectation" or "gate"
}

func diffExpectations(old, new []plan.Expectation) []Change {
	return diffRules(expectationRules(old), expectationRules(new))
}

func diffGates(old, new []plan.Gate) []Change {
	return diffRules(gateRules(old), gateRules(new))
}

func expectationRules(expectations []plan.Expectation) []rule {
	rules := make([]rule, len(expectations))
	for index, expectation := range expectations {
		rules[index] = rule{name: expectation.Name, cond: expectation.Cond, enforced: enforced(expectation.Policy),
			handling: policyText(expectation.Policy), lead: "on violation ", kind: "expectation"}
	}
	return rules
}

func gateRules(gates []plan.Gate) []rule {
	rules := make([]rule, len(gates))
	for index, gate := range gates {
		rules[index] = rule{name: gate.Name, cond: gate.Cond, enforced: gateEnforced(gate.Grading),
			handling: plan.GradingText(gate.Grading), kind: "gate"}
	}
	return rules
}

// diffRules compares two lists of rules by name. Only an enforced rule is a
// promise: removing or weakening one is breaking, and a rule that only
// warns can come and go freely.
func diffRules(old, new []rule) []Change {
	var changes []Change
	newByName := map[string]rule{}
	for _, newRule := range new {
		newByName[newRule.name] = newRule
	}
	oldNames := map[string]bool{}
	for _, oldRule := range old {
		oldNames[oldRule.name] = true
		newRule, kept := newByName[oldRule.name]
		if !kept {
			changes = append(changes, Change{Kind: RuleRemoved, Rule: oldRule.name, Breaking: oldRule.enforced,
				Detail: fmt.Sprintf("%s %s (%s) is removed", oldRule.kind, oldRule.name, condText(oldRule.cond))})
			continue
		}
		changes = append(changes, diffRule(oldRule, newRule)...)
	}
	for _, newRule := range new {
		if !oldNames[newRule.name] {
			changes = append(changes, Change{Kind: RuleAdded, Rule: newRule.name,
				Detail: fmt.Sprintf("%s %s (%s) is added, %s%s", newRule.kind, newRule.name, condText(newRule.cond), newRule.lead, newRule.handling)})
		}
	}
	return changes
}

// diffRule compares two versions of one named rule.
func diffRule(old, new rule) []Change {
	var changes []Change
	oldEnforced, newEnforced := old.enforced, new.enforced
	switch {
	case oldEnforced && !newEnforced:
		changes = append(changes, Change{Kind: RuleNoLongerEnforced, Rule: new.name, Breaking: true,
			Detail: fmt.Sprintf("%s %s now only warns, so rows that break it reach readers", new.kind, new.name)})
	case !oldEnforced && newEnforced:
		changes = append(changes, Change{Kind: RuleEnforced, Rule: new.name,
			Detail: fmt.Sprintf("%s %s is now enforced, %s%s", new.kind, new.name, new.lead, new.handling)})
	case old.handling != new.handling:
		changes = append(changes, Change{Kind: RuleActionChanged, Rule: new.name,
			Detail: fmt.Sprintf("%s %s: %s%s becomes %s", new.kind, new.name, new.lead, old.handling, new.handling)})
	}
	oldText, newText := condText(old.cond), condText(new.cond)
	if oldText == newText {
		return changes
	}
	// Only a rule that is enforced after the change promises anything: if
	// it only warns, the new condition does not keep a row from readers.
	promised := oldEnforced && newEnforced
	oldColumn, oldValues, oldIsList := allowedValues(old.cond)
	newColumn, newValues, newIsList := allowedValues(new.cond)
	if oldIsList && newIsList && oldColumn == newColumn {
		for _, value := range oldValues {
			if !slices.Contains(newValues, value) {
				changes = append(changes, Change{Kind: AllowedValueRemoved, Rule: new.name, Column: newColumn, Breaking: promised,
					Detail: fmt.Sprintf("%s %s no longer allows %s in %s", new.kind, new.name, value, newColumn)})
			}
		}
		for _, value := range newValues {
			if !slices.Contains(oldValues, value) {
				changes = append(changes, Change{Kind: AllowedValueAdded, Rule: new.name, Column: newColumn,
					Detail: fmt.Sprintf("%s %s now allows %s in %s", new.kind, new.name, value, newColumn)})
			}
		}
		return changes
	}
	// Whether one condition is weaker than another cannot be decided in
	// general, so a changed enforced rule is taken to be breaking.
	return append(changes, Change{Kind: RuleChanged, Rule: new.name, Breaking: promised,
		Detail: fmt.Sprintf("%s %s changes from (%s) to (%s)", new.kind, new.name, oldText, newText)})
}

// allowedValues reads a rule of the form "column IN (value, ...)": the
// column and the values as SQL literals. isList is false for any other rule.
func allowedValues(cond plan.Expr) (column string, values []string, isList bool) {
	list, isIn := cond.(plan.In)
	if !isIn || list.Not {
		return "", nil, false
	}
	target, isColumn := list.X.(plan.Col)
	if !isColumn {
		return "", nil, false
	}
	for _, item := range list.List {
		literal, isLiteral := item.(plan.Lit)
		if !isLiteral {
			return "", nil, false
		}
		values = append(values, literal.String())
	}
	return target.Name, values, true
}

// condText is a rule's condition as text, without the parentheses that
// wrap a whole condition.
func condText(cond plan.Expr) string {
	if cond == nil {
		return ""
	}
	text := cond.String()
	if !strings.HasPrefix(text, "(") || !strings.HasSuffix(text, ")") {
		return text
	}
	depth := 0
	for index, char := range text {
		switch char {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && index != len(text)-1 {
				return text // "(a) OR (b)": the parentheses are not one pair
			}
		}
	}
	return text[1 : len(text)-1]
}

// policyText is a policy as SQL writes it after ON VIOLATION.
func policyText(policy plan.Policy) string {
	return strings.ToUpper(fmt.Sprint(policy))
}
