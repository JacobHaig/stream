package contracts

import (
	"slices"
	"testing"
	"time"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

func column(name string, kind row.Kind, nullable bool) plan.ContractColumn {
	return plan.ContractColumn{Name: name, Kind: kind, Nullable: nullable}
}

func decimalColumn(name string, precision, scale int) plan.ContractColumn {
	return plan.ContractColumn{Name: name, Kind: row.KindDecimal, Precision: precision, Scale: scale, Nullable: true}
}

// base is the contract every case starts from.
func base() *plan.Contract {
	return &plan.Contract{
		Columns: []plan.ContractColumn{
			column("id", row.KindInt, false),
			column("amount", row.KindInt, true),
			decimalColumn("price", 10, 2),
			column("status", row.KindString, true),
		},
		Keys:    []string{"id"},
		Version: plan.ContractVersion{Major: 1},
	}
}

func edited(change func(*plan.Contract)) *plan.Contract {
	contract := base()
	contract.Columns = slices.Clone(contract.Columns)
	contract.Keys = slices.Clone(contract.Keys)
	change(contract)
	return contract
}

func setColumn(contract *plan.Contract, name string, change func(*plan.ContractColumn)) {
	for index := range contract.Columns {
		if contract.Columns[index].Name == name {
			change(&contract.Columns[index])
		}
	}
}

func bounded(errorAfter time.Duration) plan.ServiceLevel {
	return plan.ServiceLevel{Freshness: freshness.Declaration{ErrorAfter: errorAfter}}
}

// TestDiffContractsClassifiesEveryChange is the table test of every class
// of contract change, from the reader's side.
func TestDiffContractsClassifiesEveryChange(t *testing.T) {
	cases := []struct {
		name     string
		old, new *plan.Contract
		kind     string
		breaking bool
	}{
		{"contract added", nil, base(), ContractAdded, false},
		{"contract removed", base(), nil, ContractRemoved, true},
		{"column added", base(), edited(func(contract *plan.Contract) {
			contract.Columns = append(contract.Columns, column("note", row.KindString, true))
		}), ColumnAdded, false},
		{"column removed", base(), edited(func(contract *plan.Contract) {
			contract.Columns = contract.Columns[:3]
		}), ColumnRemoved, true},
		{"int widened to double", base(), edited(func(contract *plan.Contract) {
			setColumn(contract, "amount", func(found *plan.ContractColumn) { found.Kind = row.KindFloat })
		}), TypeWidened, false},
		{"double narrowed to int", edited(func(contract *plan.Contract) {
			setColumn(contract, "amount", func(found *plan.ContractColumn) { found.Kind = row.KindFloat })
		}), base(), TypeNarrowed, true},
		{"decimal widened", base(), edited(func(contract *plan.Contract) {
			setColumn(contract, "price", func(found *plan.ContractColumn) { found.Precision = 12 })
		}), TypeWidened, false},
		{"decimal narrowed", base(), edited(func(contract *plan.Contract) {
			setColumn(contract, "price", func(found *plan.ContractColumn) { found.Precision = 8 })
		}), TypeNarrowed, true},
		{"decimal scale changed", base(), edited(func(contract *plan.Contract) {
			setColumn(contract, "price", func(found *plan.ContractColumn) { found.Scale = 3 })
		}), TypeChanged, true},
		{"string to int", base(), edited(func(contract *plan.Contract) {
			setColumn(contract, "status", func(found *plan.ContractColumn) { found.Kind = row.KindInt })
		}), TypeChanged, true},
		{"nullable to not null", base(), edited(func(contract *plan.Contract) {
			setColumn(contract, "amount", func(found *plan.ContractColumn) { found.Nullable = false })
		}), NowNotNull, false},
		{"not null to nullable", base(), edited(func(contract *plan.Contract) {
			setColumn(contract, "id", func(found *plan.ContractColumn) { found.Nullable = true })
		}), NowNullable, true},
		{"key declared", edited(func(contract *plan.Contract) { contract.Keys = nil }), base(), KeyAdded, false},
		{"key removed", base(), edited(func(contract *plan.Contract) { contract.Keys = nil }), KeyRemoved, true},
		{"key changed", base(), edited(func(contract *plan.Contract) { contract.Keys = []string{"status"} }), KeyChanged, true},
		{"key gains a column", base(), edited(func(contract *plan.Contract) { contract.Keys = []string{"id", "status"} }), KeyChanged, true},
		{"key loses a column", edited(func(contract *plan.Contract) { contract.Keys = []string{"id", "status"} }), base(), KeyStrengthened, false},
		{"violation mode", base(), edited(func(contract *plan.Contract) { contract.Mode = plan.ContractDrop }), ViolationModeChanged, false},
		{"rescued data allowed", base(), edited(func(contract *plan.Contract) { contract.AllowRescued = true }), RescuedDataAllowed, true},
		{"rescued data refused", edited(func(contract *plan.Contract) { contract.AllowRescued = true }), base(), RescuedDataRefused, false},
		{"freshness added", base(), edited(func(contract *plan.Contract) { contract.ServiceLevel = bounded(time.Minute) }), FreshnessAdded, false},
		{"freshness removed", edited(func(contract *plan.Contract) { contract.ServiceLevel = bounded(time.Minute) }), base(), FreshnessRemoved, true},
		{"freshness loosened", edited(func(contract *plan.Contract) { contract.ServiceLevel = bounded(time.Minute) }),
			edited(func(contract *plan.Contract) { contract.ServiceLevel = bounded(time.Hour) }), FreshnessLoosened, true},
		{"freshness tightened", edited(func(contract *plan.Contract) { contract.ServiceLevel = bounded(time.Hour) }),
			edited(func(contract *plan.Contract) { contract.ServiceLevel = bounded(time.Minute) }), FreshnessTightened, false},
		{"freshness measure", edited(func(contract *plan.Contract) { contract.ServiceLevel = bounded(time.Minute) }),
			edited(func(contract *plan.Contract) {
				contract.ServiceLevel = plan.ServiceLevel{Freshness: freshness.Declaration{Measure: freshness.Processing, ErrorAfter: time.Minute}}
			}), FreshnessChanged, true},
		{"requirement", base(), edited(func(contract *plan.Contract) {
			contract.Requires = []plan.Requirement{{Input: "orders", Columns: []plan.ContractColumn{column("id", row.KindInt, false)}}}
		}), RequirementChanged, false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			changes := DiffContracts(testCase.old, testCase.new)
			if len(changes) != 1 {
				t.Fatalf("want one change, got %v", changes)
			}
			if changes[0].Kind != testCase.kind || changes[0].Breaking != testCase.breaking {
				t.Errorf("got %s (breaking %v), want %s (breaking %v): %s",
					changes[0].Kind, changes[0].Breaking, testCase.kind, testCase.breaking, changes[0].Detail)
			}
			if changes[0].Detail == "" {
				t.Error("the change has no detail")
			}
		})
	}
}

// TestDiffContractsUnchanged: the same contract, also with its columns in
// another order and only its version changed, has no change for readers.
func TestDiffContractsUnchanged(t *testing.T) {
	reordered := edited(func(contract *plan.Contract) {
		slices.Reverse(contract.Columns)
		contract.Version = plan.ContractVersion{Major: 1, Minor: 4}
	})
	if changes := DiffContracts(base(), reordered); len(changes) != 0 {
		t.Errorf("want no change, got %v", changes)
	}
	if changes := DiffContracts(nil, nil); len(changes) != 0 {
		t.Errorf("two missing contracts: want no change, got %v", changes)
	}
}

func inList(column string, values ...string) plan.Expr {
	items := make([]plan.Expr, len(values))
	for index, value := range values {
		items[index] = plan.V(value)
	}
	return plan.In{X: plan.C(column), List: items}
}

func expect(name string, cond plan.Expr, policy plan.Policy) plan.Expectation {
	return plan.Expectation{Name: name, Cond: cond, Policy: policy}
}

// TestDiffRulesClassifiesEveryChange is the table test of the changes to
// expectations and gates.
func TestDiffRulesClassifiesEveryChange(t *testing.T) {
	positive := plan.Binary{Op: plan.OpGt, L: plan.C("amount"), R: plan.V(0)}
	nonNegative := plan.Binary{Op: plan.OpGe, L: plan.C("amount"), R: plan.V(0)}
	cases := []struct {
		name     string
		old, new []plan.Expectation
		kinds    []string
		breaking []bool
	}{
		{"enforced rule added", nil, []plan.Expectation{expect("positive", positive, plan.Drop)},
			[]string{RuleAdded}, []bool{false}},
		{"enforced rule removed", []plan.Expectation{expect("positive", positive, plan.Drop)}, nil,
			[]string{RuleRemoved}, []bool{true}},
		{"warning rule removed", []plan.Expectation{expect("positive", positive, plan.Warn)}, nil,
			[]string{RuleRemoved}, []bool{false}},
		{"rule stops being enforced", []plan.Expectation{expect("positive", positive, plan.Fail)},
			[]plan.Expectation{expect("positive", positive, plan.Warn)},
			[]string{RuleNoLongerEnforced}, []bool{true}},
		{"rule becomes enforced", []plan.Expectation{expect("positive", positive, plan.Warn)},
			[]plan.Expectation{expect("positive", positive, plan.Quarantine)},
			[]string{RuleEnforced}, []bool{false}},
		{"rule action", []plan.Expectation{expect("positive", positive, plan.Drop)},
			[]plan.Expectation{expect("positive", positive, plan.Fail)},
			[]string{RuleActionChanged}, []bool{false}},
		{"enforced rule changed", []plan.Expectation{expect("positive", positive, plan.Drop)},
			[]plan.Expectation{expect("positive", nonNegative, plan.Drop)},
			[]string{RuleChanged}, []bool{true}},
		{"warning rule changed", []plan.Expectation{expect("positive", positive, plan.Warn)},
			[]plan.Expectation{expect("positive", nonNegative, plan.Warn)},
			[]string{RuleChanged}, []bool{false}},
		{"allowed value removed", []plan.Expectation{expect("known", inList("status", "new", "paid", "void"), plan.Drop)},
			[]plan.Expectation{expect("known", inList("status", "new", "paid"), plan.Drop)},
			[]string{AllowedValueRemoved}, []bool{true}},
		{"allowed value added", []plan.Expectation{expect("known", inList("status", "new", "paid"), plan.Drop)},
			[]plan.Expectation{expect("known", inList("status", "new", "paid", "void"), plan.Drop)},
			[]string{AllowedValueAdded}, []bool{false}},
		{"allowed value swapped", []plan.Expectation{expect("known", inList("status", "new", "void"), plan.Fail)},
			[]plan.Expectation{expect("known", inList("status", "new", "paid"), plan.Fail)},
			[]string{AllowedValueRemoved, AllowedValueAdded}, []bool{true, false}},
		{"list on another column", []plan.Expectation{expect("known", inList("status", "new"), plan.Fail)},
			[]plan.Expectation{expect("known", inList("kind", "new"), plan.Fail)},
			[]string{RuleChanged}, []bool{true}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			changes := diffExpectations(testCase.old, testCase.new)
			var kinds []string
			var breaking []bool
			for _, change := range changes {
				kinds, breaking = append(kinds, change.Kind), append(breaking, change.Breaking)
			}
			if !slices.Equal(kinds, testCase.kinds) || !slices.Equal(breaking, testCase.breaking) {
				t.Errorf("got %v %v, want %v %v: %v", kinds, breaking, testCase.kinds, testCase.breaking, changes)
			}
		})
	}
}

// TestDiffGates: a gate is compared like an expectation, by name.
func TestDiffGates(t *testing.T) {
	unique := plan.Gate{Name: "one_per_id", Cond: plan.Fn("unique", plan.C("id")), Grading: plan.FailOnly()}
	changes := diffGates([]plan.Gate{unique}, nil)
	if len(changes) != 1 || changes[0].Kind != RuleRemoved || !changes[0].Breaking {
		t.Errorf("removing a failing gate: got %v", changes)
	}
	warning := unique
	warning.Grading = plan.WarnOnly()
	changes = diffGates([]plan.Gate{unique}, []plan.Gate{warning})
	if len(changes) != 1 || changes[0].Kind != RuleNoLongerEnforced || !changes[0].Breaking {
		t.Errorf("a gate that only warns now: got %v", changes)
	}
	graded := unique
	graded.Grading = plan.Grading{Levels: []plan.Level{
		{Severity: plan.SeverityWarn, Count: 1, Action: plan.ActionLog},
		{Severity: plan.SeverityError, Count: 10, Action: plan.ActionFailUpdate}}}
	changes = diffGates([]plan.Gate{unique}, []plan.Gate{graded})
	want := "gate one_per_id: ERROR AT 1 THEN FAIL UPDATE becomes WARN AT 1 THEN LOG ERROR AT 10 THEN FAIL UPDATE"
	if len(changes) != 1 || changes[0].Kind != RuleActionChanged || changes[0].Detail != want {
		t.Errorf("new levels for a gate: got %v", changes)
	}
}

// TestDiffMatchesTablesAndAnnouncesVersions: tables are matched by name, a
// table that promises nothing is left out, and a breaking change fails
// unless the new contract declares a higher major version.
func TestDiffMatchesTablesAndAnnouncesVersions(t *testing.T) {
	removedColumn := edited(func(contract *plan.Contract) { contract.Columns = contract.Columns[1:] })
	announced := edited(func(contract *plan.Contract) {
		contract.Columns = contract.Columns[1:]
		contract.Keys = nil
		contract.Version = plan.ContractVersion{Major: 2}
	})
	old := []Promise{
		{Table: "orders", Contract: base(), RulesKnown: true},
		{Table: "refunds", Contract: base(), RulesKnown: true},
		{Table: "same", Contract: base(), RulesKnown: true},
		{Table: "gone", Contract: base(), RulesKnown: true},
		{Table: "plain_gone", RulesKnown: true},
	}
	new := []Promise{
		{Table: "orders", Contract: removedColumn, RulesKnown: true},
		{Table: "refunds", Contract: announced, RulesKnown: true},
		{Table: "same", Contract: base(), RulesKnown: true},
		{Table: "fresh", Contract: base(), RulesKnown: true},
		{Table: "plain_new", RulesKnown: true},
	}
	report := Diff(old, new)
	var names []string
	byName := map[string]TableDiff{}
	for _, diff := range report.Tables {
		names = append(names, diff.Table)
		byName[diff.Table] = diff
	}
	if want := []string{"fresh", "gone", "orders", "refunds"}; !slices.Equal(names, want) {
		t.Fatalf("tables %v, want %v", names, want)
	}
	if report.Unchanged != 1 {
		t.Errorf("unchanged %d, want 1", report.Unchanged)
	}
	if diff := byName["orders"]; !diff.Breaking || diff.Announced || !diff.Failing() {
		t.Errorf("orders: a removed column without a new major version must fail: %+v", diff)
	}
	if diff := byName["refunds"]; !diff.Breaking || !diff.Announced || diff.Failing() {
		t.Errorf("refunds: version 2.0 announces the break: %+v", diff)
	}
	if diff := byName["gone"]; diff.Changes[0].Kind != TableRemoved || !diff.Failing() {
		t.Errorf("gone: want a failing table_removed: %+v", diff)
	}
	if diff := byName["fresh"]; diff.Changes[0].Kind != TableAdded || diff.Breaking {
		t.Errorf("fresh: want a compatible table_added: %+v", diff)
	}
	if !report.Failing || report.Breaking != 4 || report.Compatible != 1 {
		t.Errorf("report: failing %v, %d breaking, %d compatible; want true, 4, 1", report.Failing, report.Breaking, report.Compatible)
	}
}

// TestDiffSkipsRulesARecordDoesNotKnow: the catalog records only the
// contract, so a diff against a recorded version does not report the
// table's expectations as added.
func TestDiffSkipsRulesARecordDoesNotKnow(t *testing.T) {
	recorded := Promise{Table: "orders", Contract: base()}
	code := Promise{Table: "orders", Contract: base(), RulesKnown: true,
		Expectations: []plan.Expectation{expect("known", inList("status", "new"), plan.Drop)}}
	if diff := DiffTable(recorded, code); len(diff.Changes) != 0 {
		t.Errorf("want no change, got %v", diff.Changes)
	}
}

// TestAnnounces covers the version rule on its own.
func TestAnnounces(t *testing.T) {
	versioned := func(major, minor int) *plan.Contract {
		return &plan.Contract{Version: plan.ContractVersion{Major: major, Minor: minor}}
	}
	cases := []struct {
		name     string
		old, new *plan.Contract
		want     bool
	}{
		{"major raised", versioned(1, 3), versioned(2, 0), true},
		{"minor raised", versioned(1, 3), versioned(1, 4), false},
		{"no version declared", versioned(1, 0), &plan.Contract{}, false},
		{"old without a version counts as 1.0", &plan.Contract{}, versioned(2, 0), true},
		{"old without a version, new 1.0", &plan.Contract{}, versioned(1, 0), false},
		{"contract removed", versioned(1, 0), nil, false},
	}
	for _, testCase := range cases {
		if got := Announces(testCase.old, testCase.new); got != testCase.want {
			t.Errorf("%s: got %v, want %v", testCase.name, got, testCase.want)
		}
	}
	if next := NextMajor(versioned(3, 2)); next.String() != "4.0" {
		t.Errorf("NextMajor(3.2) = %s, want 4.0", next)
	}
}
