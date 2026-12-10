package replay

import (
	"testing"

	"github.com/uhstray-io/stream/engine"
)

// TestLayersCoverEveryOperator runs a few batches and checks that every
// operator of the pipeline lands in a named layer. The report adds up
// allocations per layer, so an operator in "other" is a report that
// quietly stops adding up; this test turns that into a failure, and its
// log lists the operators so a reader can see the placement.
func TestLayersCoverEveryOperator(t *testing.T) {
	var last engine.Event
	res := runSmall(t, Config{Size: Small, Seed: 1, Batches: 6, Measure: true}, func(ev engine.Event) {
		if ev.Type == engine.EventEpochCommitted && len(ev.Nodes) > 0 {
			last = ev
		}
	})
	if len(res.Failures) > 0 {
		t.Fatalf("the run failed its own checks: %v", res.Failures)
	}
	if len(last.Nodes) == 0 {
		t.Fatal("no committed epoch with operators")
	}
	layers := epochLayers(last.Nodes)
	seen := map[Layer]int{}
	for i, n := range last.Nodes {
		t.Logf("node %2d  %-24s  %s", n.ID, n.Label, layers[i])
		seen[layers[i]]++
		if layers[i] == LOther {
			t.Errorf("operator %q (node %d) is in no layer", n.Label, n.ID)
		}
	}
	for _, want := range []Layer{LSource, LBronze, LEvents, LUsers, LHistory, LGold} {
		if seen[want] == 0 {
			t.Errorf("no operator in layer %s", want)
		}
	}
}
