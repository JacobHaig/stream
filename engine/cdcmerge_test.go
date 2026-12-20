package engine

import (
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
)

// mergeRulePipeline keeps one row per user. With keep, a user keeps the
// city of the first event; without it, the city follows the events.
func mergeRulePipeline(lake *lake, keep bool, options ...dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("rules", dyn.Storage(lake.storage))
	options = append(options, dyn.Keys("id"), dyn.SequenceBy("seq"))
	if keep {
		options = append(options, dyn.OnUpdate("city", "target.city"))
	}
	pipeline.AutoCDC("users", pipeline.ReadFiles("user_files", lake.landing, dyn.JSON), options...)
	return pipeline
}

// A change of merge rules is a change of the table's definition: by
// default the table is computed again from the events, and with
// refresh_policy = new_data_only the state saved under the old rules is
// refused with a call for a full refresh, never read into the new ones.
func TestMergeRuleChange(t *testing.T) {
	for _, test := range []struct {
		name      string
		from, to  bool
		policy    []dyn.TableOption
		want      map[string]int64
		wantError string
	}{
		{name: "add rules", from: false, to: true, want: map[string]int64{"id=1:int city=oslo:string seq=2:int": 1}},
		{name: "remove rules", from: true, to: false, want: map[string]int64{"id=1:int city=rome:string seq=2:int": 1}},
		{name: "add rules, new data only", from: false, to: true,
			policy: []dyn.TableOption{dyn.RefreshPolicy(dyn.RefreshNewDataOnly)}, wantError: "full refresh needed"},
		{name: "remove rules, new data only", from: true, to: false,
			policy: []dyn.TableOption{dyn.RefreshPolicy(dyn.RefreshNewDataOnly)}, wantError: "full refresh needed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			lake := newLake(t)
			lake.drop(`{"id":1,"city":"oslo","seq":1}`, `{"id":1,"city":"rome","seq":2}`)
			lake.mustRun(mergeRulePipeline(lake, test.from, test.policy...))
			_, err := lake.run(mergeRulePipeline(lake, test.to, test.policy...))
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("run error %v, want %q", err, test.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got, _ := lake.rows("users"); !maps.Equal(got, test.want) {
				t.Errorf("users = %v, want %v", got, test.want)
			}
		})
	}
}

// Rules whose result does not depend on the order of the events keep one
// row per key (ADR-0048). Over updates with late events, saved and
// restored between runs, the table equals the same events computed in
// one run, and the state lint says that the state does not grow.
func TestOrderFreeRulesKeepOneRow(t *testing.T) {
	define := func(lake *lake) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("rules", dyn.Storage(lake.storage))
		pipeline.AutoCDC("users", pipeline.ReadFiles("user_files", lake.landing, dyn.JSON),
			dyn.Keys("id"), dyn.SequenceBy("seq"),
			dyn.OnUpdate("city", "target.city"),
			dyn.OnUpdate("best", "GREATEST(target.best, source.best)"),
			dyn.OnUpdate("low", "LEAST(source.low, target.low)"))
		return pipeline
	}
	incremental, whole := newLake(t), newLake(t)
	files := [][]string{
		{`{"id":1,"city":"oslo","best":5,"low":5,"seq":10}`, `{"id":2,"city":"rome","best":1,"low":1,"seq":4}`},
		{`{"id":1,"city":"bergen","best":9,"low":7,"seq":20}`, `{"id":2,"city":"milan","best":null,"low":0,"seq":2}`},
		{`{"id":1,"city":"tromso","best":2,"low":1,"seq":5}`, `{"id":1,"city":"tromso","best":2,"low":1,"seq":5}`},
		{`{"id":1,"city":"alta","best":30,"low":3,"seq":15}`, `{"id":3,"city":"nice","best":4,"low":4,"seq":1}`},
	}
	for _, file := range files {
		incremental.drop(file...)
		whole.drop(file...)
		incremental.mustRun(define(incremental))
	}
	whole.mustRun(define(whole))
	got, _ := incremental.rows("users")
	want, _ := whole.rows("users")
	if !maps.Equal(got, want) {
		t.Fatalf("users = %v, want %v (one run over every event)", got, want)
	}
	// id 1: tromso came first (seq 5), the greatest best is 30, the least
	// low 1, and the newest event (seq 20) gives the rest.
	if want := "id=1:int city=tromso:string best=30:int low=1:int seq=20:int"; got[want] != 1 {
		t.Errorf("users = %v, want a row %s", got, want)
	}
	pipeline, err := define(incremental).Plan()
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range plan.StateOf(pipeline.Tables[0]) {
		if state.GrowsWithInput {
			t.Errorf("the state lint says %+v grows with the input", state)
		}
	}
}
