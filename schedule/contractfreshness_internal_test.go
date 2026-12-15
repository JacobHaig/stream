package schedule

import (
	"testing"
	"time"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/observe"
)

// TestResolveFreshnessPrefersTheContract pins the precedence of the three
// levels that may declare a freshness bound: the table's data contract,
// the table's own freshness.* properties, then the pipeline's block.
//
// The contract wins because it is the promise a consumer reads, while a
// property is the operator's setting for this deployment. A level that
// states any bound keeps all of its own, so a contract's warn_after is
// never paired with a pipeline's longer error_after.
func TestResolveFreshnessPrefersTheContract(t *testing.T) {
	contract := freshness.Declaration{WarnAfter: time.Minute, ErrorAfter: 2 * time.Minute}
	property := freshness.Declaration{WarnAfter: 10 * time.Minute, ErrorAfter: 20 * time.Minute}
	pipeline := freshness.Declaration{WarnAfter: time.Hour, ErrorAfter: 2 * time.Hour}

	cases := []struct {
		name string
		info *observe.TableInfo
		own  freshness.Declaration
		from freshness.Declaration
		want freshness.Declaration
	}{
		{
			name: "the contract beats a property and the pipeline",
			info: &observe.TableInfo{Freshness: contract},
			own:  property,
			from: pipeline,
			want: contract,
		},
		{
			name: "a property is used when the contract declares none",
			info: &observe.TableInfo{},
			own:  property,
			from: pipeline,
			want: property,
		},
		{
			name: "the pipeline is used when neither does",
			info: &observe.TableInfo{},
			from: pipeline,
			want: pipeline,
		},
		{
			name: "a contract's bound is not paired with a longer error_after",
			info: &observe.TableInfo{Freshness: freshness.Declaration{WarnAfter: time.Minute}},
			own:  property,
			from: pipeline,
			// The contract states a bound, so it keeps all of its own:
			// ErrorAfter stays zero rather than taking the property's 20m,
			// which would be a pairing nobody declared.
			want: freshness.Declaration{WarnAfter: time.Minute},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := resolveFreshness(testCase.info, testCase.own, testCase.from); got != testCase.want {
				t.Errorf("resolved to %+v, want %+v", got, testCase.want)
			}
		})
	}
}

// TestContractFreshnessReachesTheTableInfo checks the bound actually
// travels from the contract to where the checker reads it: a field nobody
// fills is a promise that silently does nothing.
func TestContractFreshnessReachesTheTableInfo(t *testing.T) {
	info := &observe.TableInfo{}
	if info.Freshness.Declared() {
		t.Fatal("an empty TableInfo claims a freshness declaration")
	}
	info.Freshness = freshness.Declaration{ErrorAfter: 5 * time.Minute}
	if got := resolveFreshness(info, freshness.Declaration{}, freshness.Declaration{}); got != info.Freshness {
		t.Errorf("the contract's bound resolved to %+v, want %+v", got, info.Freshness)
	}
}

// TestNoContractResolvesExactlyAsBefore is the guarantee that matters to
// every table in the repo that declares no contract: adding the contract
// level must change nothing for them.
//
// It asserts equivalence with the expression this replaced,
// own.Inherit(pipeline), rather than with a hand-written expectation. The
// zero Declaration states nothing, so Inherit passes straight through it;
// pinning that against the old expression means a future change to the
// chain cannot quietly alter the no-contract case.
func TestNoContractResolvesExactlyAsBefore(t *testing.T) {
	declarations := []freshness.Declaration{
		{},
		{WarnAfter: time.Minute},
		{ErrorAfter: 5 * time.Minute},
		{WarnAfter: time.Minute, ErrorAfter: 5 * time.Minute},
		{Mode: freshness.ModeDeferred, Every: time.Hour},
		{Measure: freshness.Processing, ErrorAfter: time.Minute},
		{ErrorAfter: time.Minute, Unachievable: freshness.WarnUnachievable},
	}
	none := &observe.TableInfo{} // a table with no contract
	for _, own := range declarations {
		for _, pipeline := range declarations {
			got := resolveFreshness(none, own, pipeline)
			want := own.Inherit(pipeline) // what schedule did before contracts
			if got != want {
				t.Errorf("own %+v over pipeline %+v resolved to %+v, want %+v (the pre-contract answer)",
					own, pipeline, got, want)
			}
		}
	}
}
