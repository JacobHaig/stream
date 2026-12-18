package editor

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

func branch(doc *Document, name, input, condition string) {
	filter := &Node{NodeID: name + "_filter", Kind: "filter", Fields: fieldsOf("condition", condition)}
	sink := &Node{NodeID: name + "_sink", Kind: "materialized_view", Fields: fieldsOf("name", name)}
	doc.Nodes = append(doc.Nodes, filter, sink)
	doc.Edges = append(doc.Edges, Edge{input, "rows", filter.NodeID, "rows"}, Edge{filter.NodeID, "rows", sink.NodeID, "rows"})
}

func TestValidateIndependentSteps(t *testing.T) {
	folder := landing(t)
	doc := demo(folder)
	branch(doc, "typo", "n_read", "country = '🎈' AND\n    amuont > 0")
	branch(doc, "syntax", "n_read", "amount >")
	branch(doc, "badfn", "n_read", "no_such_function(amount)")
	branch(doc, "loop", "loop_filter", "true")
	branch(doc, "good", "n_read", "amount > 1")
	branch(doc, "stale", "n_read", "amount > 1")
	doc.Lookup("stale_filter").Fields["limit"] = "2"
	opened := 0
	ctx := storage.WithOpener(t.Context(), func(ctx context.Context, path string) (storage.Bucket, error) {
		if path == folder {
			opened++
		}
		return storage.Open(ctx, path)
	})
	result := Validate(ctx, doc, Options{})
	if len(result.Problems) != 5 || result.SQL != "" {
		t.Errorf("got %+v and SQL %q", result.Problems, result.SQL)
	}
	if opened != 1 {
		t.Errorf("source opened %d times", opened)
	}
	for _, name := range []string{"typo", "syntax", "badfn", "loop", "stale"} {
		broken := result.Nodes[name+"_filter"]
		sink := result.Nodes[name+"_sink"]
		if broken.State != StateError || sink.State != StateBlocked || sink.BlockedBy != name+"_filter" || sink.Operator != nil {
			t.Errorf("%s: %+v / %+v, problems %+v", name, broken, sink, result.Problems)
		}
	}
	operators := map[int]string{}
	for _, name := range []string{"n_read", "n_filt", "n_with", "n_aggr", "n_sink", "good_filter", "good_sink"} {
		node := result.Nodes[name]
		if node.State != StateOK || len(node.Columns) == 0 || node.Operator == nil || *node.Operator < 0 {
			t.Errorf("healthy %s: %+v", name, node)
			continue
		}
		if old := operators[*node.Operator]; old != "" {
			t.Errorf("%s and %s have same operator", old, name)
		}
		operators[*node.Operator] = name
	}
	for _, problem := range result.Problems {
		if problem.Node == "typo_filter" {
			prefix := "country = '🎈' AND\n    "
			start := len([]rune(prefix)) + 1
			if problem.Column != "amuont" || problem.Input == "" || problem.Field != "condition" || problem.Phase != PhaseBind || problem.Suggestion != "amount" || !reflect.DeepEqual(problem.Span, []int{start, start + 6}) {
				t.Errorf("wrong span or suggestion %+v", problem)
			}
		}
	}
}

func TestValidateWaitingAndUnreadableSources(t *testing.T) {
	doc := demo(landing(t))
	for _, name := range []string{"waiting", "missing"} {
		folder := t.TempDir()
		if name == "missing" {
			folder = filepath.Join(folder, "absent")
		}
		doc.Nodes = append(doc.Nodes, &Node{NodeID: name, Kind: "read_files", Fields: fieldsOf("folder", folder, "format", "json")})
		branch(doc, name, name, "amount > 0")
	}
	ctx := storage.WithOpener(t.Context(), func(ctx context.Context, location string) (storage.Bucket, error) {
		if filepath.Base(location) == "absent" {
			return nil, os.ErrPermission
		}
		return storage.Open(ctx, location)
	})
	result := Validate(ctx, doc, Options{})
	for name, want := range map[string]string{"n_sink": StateOK, "waiting": StateWaiting, "waiting_filter": StateWaiting, "waiting_sink": StateBlocked, "missing": StateError, "missing_filter": StateBlocked, "missing_sink": StateBlocked} {
		if state := result.Nodes[name]; state.State != want || name == "n_sink" && len(state.Columns) == 0 {
			t.Errorf("%s: %+v, problems %+v", name, state, result.Problems)
		}
	}
}

func TestValidateColumnsAtEveryField(t *testing.T) {
	folder := landing(t)
	for _, test := range []struct{ node, field, value string }{
		{"n_filt", "condition", "   country = '🦊' AND amuont > 5"},
		{"n_with", "expression", "amount *\n raet"},
		{"n_aggr", "keys", "cuntry"},
		{"n_aggr", "aggregates", "sum(amount_usd) AS total, sum(amuont) AS typo"},
	} {
		t.Run(test.field, func(t *testing.T) {
			doc := demo(folder)
			doc.Lookup(test.node).Fields[test.field] = test.value
			result := Validate(t.Context(), doc, Options{})
			if len(result.Problems) != 1 {
				t.Fatalf("%+v", result.Problems)
			}
			issue := result.Problems[0]
			if issue.Node != test.node || issue.Field != test.field || len(issue.Span) != 2 || issue.Span[1] <= issue.Span[0] {
				t.Fatalf("unplaced error %+v", issue)
			}
		})
	}
}

func BenchmarkValidateFiftySteps(b *testing.B) {
	folder := b.TempDir()
	if err := os.WriteFile(filepath.Join(folder, "one.json"), []byte(`{"country":"NO","amount":12,"rate":1.2}`), 0644); err != nil {
		b.Fatal(err)
	}
	body := ""
	for index := range 10 {
		body += fmt.Sprintf("CREATE MATERIALIZED VIEW view%d AS SELECT country,sum(total) AS gross FROM (SELECT *, amount*rate AS total FROM read_files('%s',format=>'json') WHERE amount>0) GROUP BY country;\n", index, folder)
	}
	doc, err := FromSQL("demo", body)
	if err != nil {
		b.Fatal(err)
	}
	if len(doc.Nodes) != 50 {
		b.Fatal(len(doc.Nodes))
	}
	for b.Loop() {
		result := Validate(b.Context(), doc, Options{})
		if len(result.Nodes) != 50 || len(result.Problems) > 0 || result.SQL != body {
			b.Fatal(result.Problems)
		}
	}
}

func TestValidateJoinedOutputs(t *testing.T) {
	folder := landing(t)
	body := fmt.Sprintf(`CREATE STREAMING TABLE orders AS SELECT * FROM read_files('%s', format=>'json');
CREATE MATERIALIZED VIEW joined AS SELECT * FROM orders AS left_rows INNER JOIN (SELECT *, nodeID AS ref FROM orders WHERE amount>10) AS right_rows ON left_rows.nodeID=right_rows.ref;`, folder)
	doc, err := FromSQL("shop", body)
	if err != nil {
		t.Fatal(err)
	}
	result := Validate(t.Context(), doc, Options{})
	// Both inputs read orders, so every column is in both: that is a
	// warning about the stored names, not an error.
	if len(result.Errors()) != 0 || len(result.Problems) != 1 || result.Problems[0].Severity != SeverityWarning || result.SQL != body {
		t.Fatalf("%+v SQL %q", result.Problems, result.SQL)
	}
	if _, err := CompileDraft(t.Context(), doc, Options{}); err != nil {
		t.Fatal(err)
	}
	for _, node := range doc.Nodes {
		if node.Kind == "join" {
			node.Fields["on"] = "left_rows.nodeID=right_rows.fooo"
			result = Validate(t.Context(), doc, Options{})
			if len(result.Problems) != 1 || result.Problems[0].Field != "on" || result.Problems[0].Node != node.NodeID || len(result.Nodes[node.NodeID].InputColumns) == 0 {
				t.Fatalf("%+v", result.Problems)
			}
		}
	}
}
