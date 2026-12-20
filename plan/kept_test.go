package plan

import (
	"testing"

	"github.com/uhstray-io/stream/row"
)

func TestQuotedDefinitionLines(t *testing.T) {
	makeText := func(source, value string, gates ...Gate) string {
		return definition(&Table{Name: "orders", Kind: MaterializedView,
			Query: Filter{Input: Scan{Table: source}, Cond: Eq(C("note"), V(value))},
			Gates: gates})
	}
	source := "input`s\nGATE embedded\nname"
	value := "it's a\nGATE literal\nEXPECT rule\nCONTRACT term\nend"
	before := makeText(source, value)
	after := makeText(source, value, Gate{Name: "check\nGATE nested", Cond: Call{Name: "row_count"}, Grading: WarnOnly()})
	if GateCount(before) != 0 || GateCount(after) != 1 || QueryChanged(before, after) {
		t.Errorf("quoted text mistaken for a rule in %q or %q", before, after)
	}
	for _, changed := range []string{
		makeText("input`s\nGATE other\nname", value),
		makeText(source, "it's a\nGATE changed\nEXPECT rule\nCONTRACT term\nend"),
		makeText(source, "it's a\nGATE literal\nEXPECT changed\nCONTRACT term\nend"),
	} {
		if !QueryChanged(before, changed) {
			t.Errorf("missed query change in %q", changed)
		}
	}
}

// TestLetsInMore: only a change that can let in a row the table kept out
// counts. The definitions are written by the code that writes a
// fingerprint's, so that the two cannot drift apart.
func TestLetsInMore(t *testing.T) {
	expect := func(name, column string, policy Policy) Expectation {
		return Expectation{Name: name, Cond: IsNotNull(C(column)), Policy: policy}
	}
	contract := func(mode ContractMode, rescued bool) *Contract {
		return &Contract{Columns: []ContractColumn{{Name: "total", Kind: row.KindInt}}, Mode: mode, AllowRescued: rescued}
	}
	table := func(from string, contract *Contract, rules ...Expectation) string {
		return definition(&Table{Name: "totals", Kind: MaterializedView, Query: Scan{Table: from}, Expectations: rules, Contract: contract})
	}
	known, city := expect("known", "total", Drop), expect("city", "city", Quarantine)
	for _, testCase := range []struct {
		name          string
		before, after string
		more, query   bool
	}{
		{"nothing changed", table("users", nil, known), table("users", nil, known), false, false},
		{"another query", table("users", nil), table("people", nil), true, true},
		{"a rule comes", table("users", nil), table("users", nil, known), false, false},
		{"a rule goes", table("users", nil, known, city), table("users", nil, city), true, false},
		{"rules change places", table("users", nil, known, city), table("users", nil, city, known), false, false},
		{"a rule gets another name", table("users", nil, known), table("users", nil, expect("other", "total", Drop)), false, false},
		{"a rule gets another condition", table("users", nil, known), table("users", nil, expect("known", "city", Drop)), true, false},
		{"it holds what it dropped", table("users", nil, known), table("users", nil, expect("known", "total", Quarantine)), false, false},
		{"it only warns now", table("users", nil, known), table("users", nil, expect("known", "total", Warn)), true, false},
		{"it only warned", table("users", nil, expect("known", "total", Warn)), table("users", nil), false, false},
		{"a contract comes", table("users", nil), table("users", contract(ContractDrop, false)), false, false},
		{"a contract goes", table("users", contract(ContractDrop, false)), table("users", nil), true, false},
		{"it holds what the contract dropped", table("users", contract(ContractDrop, false)), table("users", contract(ContractQuarantine, false)), false, false},
		{"a contract refuses the epoch now", table("users", contract(ContractDrop, false)), table("users", contract(ContractFail, false)), true, false},
		{"a contract refused the epoch", table("users", contract(ContractFail, false)), table("users", nil), false, false},
		{"a contract allows rescued data", table("users", contract(ContractDrop, false)), table("users", contract(ContractDrop, true)), true, false},
	} {
		if got := LetsInMore(testCase.before, testCase.after); got != testCase.more {
			t.Errorf("%s: LetsInMore is %v", testCase.name, got)
		}
		if got := QueryChanged(testCase.before, testCase.after); got != testCase.query {
			t.Errorf("%s: QueryChanged is %v", testCase.name, got)
		}
	}
}
