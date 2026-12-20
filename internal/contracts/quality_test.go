package contracts

import (
	"testing"
	"time"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/plan"
)

func qualityPromise() Promise {
	contract := base()
	contract.ServiceLevel = bounded(5 * time.Minute)
	notNull := plan.Unary{Op: plan.OpIsNotNull, X: plan.C("status")}
	both := plan.Binary{Op: plan.OpAnd, L: notNull, R: plan.Unary{Op: plan.OpIsNotNull, X: plan.C("amount")}}
	return Promise{Table: "orders", Contract: contract, RulesKnown: true,
		Expectations: []plan.Expectation{
			expect("has_status", notNull, plan.Drop),
			expect("has_both", both, plan.Warn),
			expect("known_status", inList("status", "new", "paid"), plan.Warn),
		},
		Gates: []plan.Gate{
			{Name: "one_per_id", Cond: plan.Fn("unique", plan.C("id")), Policy: plan.Fail},
			{Name: "enough", Cond: plan.Binary{Op: plan.OpGe, L: plan.Fn("row_count"), R: plan.V(1)}, Policy: plan.Warn},
		}}
}

func byDimension(dimensions []Dimension) map[string]Dimension {
	found := map[string]Dimension{}
	for _, dimension := range dimensions {
		found[dimension.Name] = dimension
	}
	return found
}

func ruleNames(dimension Dimension) []string {
	var names []string
	for _, declared := range dimension.Rules {
		names = append(names, declared.Source+":"+declared.Name)
	}
	return names
}

// TestDeclaredSortsRulesIntoDimensions: each rule lands in the dimension
// it measures.
func TestDeclaredSortsRulesIntoDimensions(t *testing.T) {
	dimensions := Declared(qualityPromise(), nil)
	if len(dimensions) != 4 {
		t.Fatalf("want four dimensions, got %d", len(dimensions))
	}
	for index, name := range Dimensions {
		if dimensions[index].Name != name {
			t.Errorf("dimension %d is %s, want %s", index, dimensions[index].Name, name)
		}
	}
	found := byDimension(dimensions)
	cases := map[string][]string{
		Completeness: {"contract:", "expectation:has_status", "expectation:has_both", "gate:enough"},
		Uniqueness:   {"contract:", "gate:one_per_id"},
		Timeliness:   {"contract:"},
		Validity:     {"contract:", "expectation:known_status"},
	}
	for name, want := range cases {
		got := ruleNames(found[name])
		if len(got) != len(want) {
			t.Errorf("%s: rules %v, want %v", name, got, want)
			continue
		}
		for index := range want {
			if got[index] != want[index] {
				t.Errorf("%s: rules %v, want %v", name, got, want)
				break
			}
		}
		if found[name].Status != StatusUnmeasured {
			t.Errorf("%s: status %s, want unmeasured", name, found[name].Status)
		}
	}
	if text := found[Completeness].Rules[0].Text; text != "id NOT NULL" {
		t.Errorf("the contract's completeness rule is %q", text)
	}
	if found[Completeness].Rules[2].Enforced {
		t.Error("a warning rule is reported as enforced")
	}
}

// TestDeclaredWithNothing: a table with no contract and no rules has four
// dimensions with status none.
func TestDeclaredWithNothing(t *testing.T) {
	for _, dimension := range Declared(Promise{Table: "plain", RulesKnown: true}, nil) {
		if dimension.Status != StatusNone || dimension.Rules == nil {
			t.Errorf("%s: status %s, rules %v; want none and an empty list", dimension.Name, dimension.Status, dimension.Rules)
		}
	}
}

// TestDeclaredReadsAFreshnessProperty: a table with no contract bound uses
// its freshness.* properties.
func TestDeclaredReadsAFreshnessProperty(t *testing.T) {
	properties := freshness.Declaration{ErrorAfter: time.Hour}.Properties()
	timeliness := byDimension(Declared(Promise{Table: "plain"}, properties))[Timeliness]
	if len(timeliness.Rules) != 1 || timeliness.Rules[0].Source != SourceFreshness {
		t.Errorf("want one freshness rule, got %v", timeliness.Rules)
	}
}

// TestMeasure covers every status a measurement can give.
func TestMeasure(t *testing.T) {
	declared := Declared(qualityPromise(), nil)
	cases := []struct {
		name     string
		measured Measurement
		want     map[string]string
	}{
		{"nothing measured", Measurement{}, map[string]string{
			Completeness: StatusUnmeasured, Uniqueness: StatusUnmeasured, Timeliness: StatusUnmeasured, Validity: StatusUnmeasured}},
		{"all met", Measurement{Completed: true, Update: "3", Freshness: StatusOK,
			Expectations: map[string]Counts{"has_status": {Passed: 10}, "known_status": {Passed: 10}}},
			map[string]string{Completeness: StatusOK, Uniqueness: StatusOK, Timeliness: StatusOK, Validity: StatusOK}},
		{"rows broke rules, data late", Measurement{Completed: true, Update: "4", Freshness: StatusBreach,
			Expectations: map[string]Counts{"has_status": {Passed: 8, Failed: 2}, "known_status": {Passed: 9, Failed: 1}}},
			map[string]string{Completeness: StatusWarn, Uniqueness: StatusOK, Timeliness: StatusBreach, Validity: StatusWarn}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			found := byDimension(Measure(declared, testCase.measured))
			for name, want := range testCase.want {
				if found[name].Status != want {
					t.Errorf("%s: status %s, want %s (%s)", name, found[name].Status, want, found[name].Detail)
				}
			}
		})
	}
	broken := byDimension(Measure(declared, cases[2].measured))[Completeness]
	if broken.Passed != 8 || broken.Failed != 2 || broken.Detail != "2 of 10 rows broke has_status in update 4" {
		t.Errorf("completeness: %d passed, %d failed, %q", broken.Passed, broken.Failed, broken.Detail)
	}
	if none := Measure(Declared(Promise{Table: "plain"}, nil), cases[1].measured); none[0].Status != StatusNone {
		t.Errorf("a dimension with no rules is %s after a measurement, want none", none[0].Status)
	}
}
