package engine

import (
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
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
