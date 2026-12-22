package cli

import (
	"slices"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/plan"
)

func windowSources(t *testing.T) plan.Node {
	t.Helper()
	query, err := bind.Query(nil, "events", `SELECT lag(v) OVER (ORDER BY v) AS previous,
 (SELECT max(x) FROM read_manual('x
2')) AS biggest FROM read_manual('v
1')`)
	if err != nil {
		t.Fatal(err)
	}
	return query
}

func TestLineageWindowSources(t *testing.T) {
	var names []string
	walkQuerySources(windowSources(t), func(source plan.Source) { names = append(names, source.Name()) })
	if !slices.Equal(names, []string{"events_manual", "events_manual2"}) {
		t.Fatalf("lineage found %v", names)
	}
}

func TestValidateWindowSources(t *testing.T) {
	if names := inputsOf(windowSources(t)); !slices.Equal(names, []string{"events_manual", "events_manual2"}) {
		t.Fatalf("validation found %v", names)
	}
}
