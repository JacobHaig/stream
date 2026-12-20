package engine

import (
	"fmt"
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// orderTables is a pipeline of eight tables over the landing files: orders
// reads them, latest keeps the largest amount per order (so a later file
// takes rows back), silver is the given query over latest, and five
// tables read silver: totals groups it, pairs and wide join it with
// itself, big filters it and once takes its distinct rows. All but big
// keep state about silver's rows.
func orderTables(silver string, extra ...string) func(*lake) *dyn.Pipeline {
	return func(lake *lake) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
		pipeline.SQLFile("shop.sql", orderText(lake, silver, extra...))
		return pipeline
	}
}

// orderText is the SQL of orderTables.
func orderText(lake *lake, silver string, extra ...string) string {
	text := fmt.Sprintf(`
CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('%s', format => 'json');
CREATE MATERIALIZED VIEW latest AS SELECT id, region, MAX(amount) AS amount FROM orders GROUP BY id, region;
CREATE MATERIALIZED VIEW silver AS %s;
CREATE MATERIALIZED VIEW totals AS SELECT region, SUM(amount) AS total, COUNT(*) AS lines FROM silver GROUP BY region;
CREATE MATERIALIZED VIEW pairs AS SELECT one.id AS first, two.id AS second FROM silver one JOIN silver two ON one.region = two.region;
CREATE MATERIALIZED VIEW big AS SELECT id, amount FROM silver WHERE amount > 5;
CREATE MATERIALIZED VIEW wide AS SELECT one.id, one.region, one.amount, two.id AS other FROM silver one JOIN silver two ON one.region = two.region;
CREATE MATERIALIZED VIEW once AS SELECT DISTINCT region, amount FROM silver;
`, lake.landing, silver)
	for _, statement := range extra {
		text += statement + "\n"
	}
	return text
}

// TestIndirectlyNonBreakingTablesAreKept adds a column to silver. Silver
// is computed again to fill it; the three tables below it read none of it,
// so they keep their rows and state, take in only the new file, and end
// equal to a full computation of the new definition.
func TestIndirectlyNonBreakingTablesAreKept(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"region":"eu","amount":10}`, `{"id":2,"region":"us","amount":3}`)
	lake.drop(`{"id":3,"region":"eu","amount":4}`)
	lake.mustRun(orderTables("SELECT id, region, amount FROM latest")(lake))

	// A new file arrives in the same update as the edit.
	lake.drop(`{"id":4,"region":"us","amount":8}`, `{"id":5,"region":"eu","amount":1}`)
	edited := orderTables("SELECT id, region, amount, amount * 2 AS twice FROM latest")
	engine := lake.mustRun(edited(lake))
	want := map[string]Decision{"orders": DecisionUnchanged, "latest": DecisionUnchanged, "silver": DecisionRecompute,
		"totals": DecisionKeep, "pairs": DecisionKeep, "big": DecisionKeep, "wide": DecisionKeep, "once": DecisionKeep}
	if got := decisions(t, engine, "shop"); !maps.Equal(got, want) {
		t.Fatalf("decisions %v, want %v", got, want)
	}
	for _, table := range lastCommit(t, lake.ckpt, "shop").Tables {
		if table.Recomputed != (table.Name == "silver") {
			t.Errorf("%s: recomputed %v", table.Name, table.Recomputed)
		}
	}
	sameAs(t, lake, edited, "orders", "latest", "silver", "totals", "pairs", "big", "wide", "once")

	// The kept tables go on from their state, also when rows they hold
	// from before the edit are taken back (orders 1 and 4 grow).
	lake.drop(`{"id":6,"region":"us","amount":9}`)
	lake.mustRun(edited(lake))
	sameAs(t, lake, edited, "orders", "latest", "silver", "totals", "pairs", "big", "wide", "once")
	lake.drop(`{"id":1,"region":"eu","amount":25}`, `{"id":4,"region":"us","amount":30}`)
	lake.mustRun(edited(lake))
	sameAs(t, lake, edited, "orders", "latest", "silver", "totals", "pairs", "big", "wide", "once")
	if rows, _ := lake.rows("pairs"); len(rows) == 0 {
		t.Fatal("pairs is empty: the test compares nothing")
	}
}

// TestCheckOnlyMeasuresTheStoredRows changes only a check that reports on
// silver. Silver is not computed again and no table gets a new version:
// the check is measured over the rows silver holds, and the event log has
// what it measured. New data afterwards goes on from the kept state.
func TestCheckOnlyMeasuresTheStoredRows(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"region":"eu","amount":10}`, `{"id":2,"region":"us","amount":3}`)
	lake.drop(`{"id":3,"region":"eu","amount":4}`, `{"id":1,"region":"eu","amount":12}`)
	lake.mustRun(orderTables("SELECT id, region, amount FROM latest")(lake))
	versions := func() map[string]int {
		counts := map[string]int{}
		for _, name := range []string{"orders", "latest", "silver", "totals", "pairs", "big", "wide", "once"} {
			commits, err := table.Log(t.Context(), plan.TableLocation(lake.storage, name))
			if err != nil {
				t.Fatal(err)
			}
			counts[name] = len(commits)
		}
		return counts
	}
	before := versions()

	silverChecked := withSilverCheck("CONSTRAINT big_amount EXPECT (amount > 4)")
	engine := lake.mustRun(silverChecked(lake))
	got := decisions(t, engine, "shop")
	for name, decision := range got {
		if decision != DecisionKeep && decision != DecisionUnchanged || name == "silver" && decision != DecisionKeep {
			t.Fatalf("decisions %v, want silver kept and no table computed again", got)
		}
	}
	if after := versions(); !maps.Equal(after, before) {
		t.Fatalf("table versions went from %v to %v: a table was written", before, after)
	}
	events, err := ReadEvents(t.Context(), lake.ckpt, "shop")
	if err != nil {
		t.Fatal(err)
	}
	var measured []string
	for _, event := range events {
		if event.Type == EventChecksRun {
			for _, checkedTable := range event.Tables {
				for _, result := range checkedTable.Expectations {
					measured = append(measured, fmt.Sprintf("%s %s passed %d failed %d", checkedTable.Name, result.Name, result.Passed, result.Failed))
				}
			}
		}
		if event.Type == EventEpochCommitted {
			for _, committed := range event.Tables {
				if committed.Recomputed {
					t.Errorf("epoch %d recomputed %s", event.Epoch, committed.Name)
				}
			}
		}
	}
	// silver holds orders 1 (12), 2 (3) and 3 (4): one amount above 4.
	if got := strings.Join(measured, "; "); got != "silver big_amount passed 1 failed 2" {
		t.Fatalf("the checks measured %q, want silver big_amount passed 1 failed 2", got)
	}

	// New data goes on from the kept state, and is checked as it comes.
	lake.drop(`{"id":4,"region":"us","amount":8}`, `{"id":2,"region":"us","amount":9}`)
	lake.mustRun(silverChecked(lake))
	sameAs(t, lake, silverChecked, "orders", "latest", "silver", "totals", "pairs", "big", "wide", "once")
}

// withSilverCheck gives silver of an orderTables pipeline a constraint.
func withSilverCheck(constraint string) func(*lake) *dyn.Pipeline {
	return func(lake *lake) *dyn.Pipeline {
		text := strings.Replace(orderText(lake, "SELECT id, region, amount FROM latest"), "CREATE MATERIALIZED VIEW silver AS",
			"CREATE MATERIALIZED VIEW silver ("+constraint+") AS", 1)
		pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
		pipeline.SQLFile("shop.sql", text)
		return pipeline
	}
}

// TestKeptTablesWithChangedTables mixes a kept table with a changed one
// below it: report reads the kept table totals and changes its filter, so
// it is computed again from what totals holds.
func TestKeptTablesWithChangedTables(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"region":"eu","amount":10}`, `{"id":2,"region":"us","amount":3}`)
	before := orderTables("SELECT id, region, amount FROM latest", "CREATE MATERIALIZED VIEW report AS SELECT region, total FROM totals WHERE total > 1;")
	lake.mustRun(before(lake))
	lake.drop(`{"id":3,"region":"us","amount":8}`)
	after := orderTables("SELECT id, region, amount, amount + 1 AS next FROM latest", "CREATE MATERIALIZED VIEW report AS SELECT region, total FROM totals WHERE total > 5;")
	engine := lake.mustRun(after(lake))
	got := decisions(t, engine, "shop")
	if got["totals"] != DecisionKeep || got["report"] != DecisionRecompute || got["silver"] != DecisionRecompute {
		t.Fatalf("decisions %v", got)
	}
	sameAs(t, lake, after, "orders", "latest", "silver", "totals", "pairs", "big", "wide", "once", "report")
}

// TestBreakingChangesRecomputeBelow: a change that alters silver's rows
// (a filter) recomputes every table below it.
func TestBreakingChangesRecomputeBelow(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"region":"eu","amount":10}`, `{"id":2,"region":"us","amount":3}`)
	lake.mustRun(orderTables("SELECT id, region, amount FROM latest")(lake))
	edited := orderTables("SELECT id, region, amount FROM latest WHERE amount > 3")
	engine := lake.mustRun(edited(lake))
	for table, decision := range decisions(t, engine, "shop") {
		if want := map[bool]Decision{true: DecisionUnchanged, false: DecisionRecompute}[table == "orders" || table == "latest"]; decision != want {
			t.Errorf("%s: %s, want %s", table, decision, want)
		}
	}
	sameAs(t, lake, edited, "silver", "totals", "pairs", "big", "wide", "once")
}

// sqlPipeline is a pipeline "shop" of SQL statements over the landing
// files; {landing} in a statement is the landing folder.
func sqlPipeline(lake *lake, statements ...string) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	text := ""
	for _, statement := range statements {
		text += strings.ReplaceAll(statement, "{landing}", lake.landing) + "\n"
	}
	pipeline.SQLFile("shop.sql", text)
	return pipeline
}

// TestPlanCategories plans edits of a committed pipeline and checks the
// action and the category of each table.
func TestPlanCategories(t *testing.T) {
	const (
		orders   = `CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('{landing}', format => 'json');`
		silver   = `CREATE MATERIALIZED VIEW silver AS SELECT id, region, amount FROM orders;`
		totals   = `CREATE MATERIALIZED VIEW totals AS SELECT region, SUM(amount) AS total FROM silver GROUP BY region;`
		big      = `CREATE MATERIALIZED VIEW big AS SELECT id FROM silver WHERE amount > 5;`
		everyone = `CREATE MATERIALIZED VIEW everyone AS SELECT * FROM silver;`
	)
	type want struct {
		decision Decision
		action   Action
		category Category
	}
	var (
		unchanged          = want{DecisionUnchanged, ActionKeep, ""}
		kept               = want{DecisionKeep, ActionKeep, CategoryIndirectlyNonBreaking}
		addsColumns        = want{DecisionRecompute, ActionRecompute, CategoryDirectlyNonBreaking}
		changesRows        = want{DecisionRecompute, ActionRecompute, CategoryDirectlyBreaking}
		followsRows        = want{DecisionRecompute, ActionRecompute, CategoryIndirectlyBreaking}
		fillsColumns       = want{DecisionRecompute, ActionRecompute, CategoryIndirectlyNonBreaking}
		recomputedAllSame  = want{DecisionRecompute, ActionRecompute, CategoryIndirectlyNonBreaking}
		needsRefresh       = want{DecisionBreaking, ActionFullRefresh, CategoryDirectlyBreaking}
		needsRefreshBelow  = want{DecisionBreaking, ActionFullRefresh, CategoryIndirectlyBreaking}
		checksOnly         = want{DecisionKeep, ActionCheckOnly, CategoryDirectlyNonBreaking}
		created            = want{DecisionRecompute, ActionCreate, ""}
		removed            = want{DecisionRecompute, ActionRemove, CategoryDirectlyBreaking}
		keptByPolicyChange = want{DecisionNewDataOnly, ActionKeep, CategoryDirectlyBreaking}
	)
	for _, test := range []struct {
		name          string
		before, after []string
		want          map[string]want
	}{
		{
			name:   "nothing changed",
			before: []string{orders, silver, totals},
			after:  []string{orders, silver, totals},
			want:   map[string]want{"orders": unchanged, "silver": unchanged, "totals": unchanged},
		},
		{
			name:   "an added column keeps the tables below",
			before: []string{orders, silver, totals, big},
			after:  []string{orders, `CREATE MATERIALIZED VIEW silver AS SELECT id, region, amount, amount * 2 AS twice FROM orders;`, totals, big},
			want:   map[string]want{"orders": unchanged, "silver": addsColumns, "totals": kept, "big": kept},
		},
		{
			name:   "an added aggregate keeps the tables below",
			before: []string{orders, silver, totals, `CREATE MATERIALIZED VIEW report AS SELECT region FROM totals WHERE total > 1;`},
			after: []string{orders, silver, `CREATE MATERIALIZED VIEW totals AS SELECT region, SUM(amount) AS total, COUNT(*) AS lines FROM silver GROUP BY region;`,
				`CREATE MATERIALIZED VIEW report AS SELECT region FROM totals WHERE total > 1;`},
			want: map[string]want{"orders": unchanged, "silver": unchanged, "totals": addsColumns, "report": kept},
		},
		{
			name:   "an added aggregate under HAVING keeps the tables below",
			before: []string{orders, silver, `CREATE MATERIALIZED VIEW totals AS SELECT region, SUM(amount) AS total FROM silver GROUP BY region HAVING SUM(amount) > 1;`, `CREATE MATERIALIZED VIEW report AS SELECT region FROM totals;`},
			after: []string{orders, silver, `CREATE MATERIALIZED VIEW totals AS SELECT region, SUM(amount) AS total, COUNT(*) AS lines FROM silver GROUP BY region HAVING SUM(amount) > 1;`,
				`CREATE MATERIALIZED VIEW report AS SELECT region FROM totals;`},
			want: map[string]want{"orders": unchanged, "silver": unchanged, "totals": addsColumns, "report": kept},
		},
		{
			name:   "a changed HAVING changes the rows below",
			before: []string{orders, silver, `CREATE MATERIALIZED VIEW totals AS SELECT region, SUM(amount) AS total FROM silver GROUP BY region HAVING SUM(amount) > 1;`, `CREATE MATERIALIZED VIEW report AS SELECT region FROM totals;`},
			after: []string{orders, silver, `CREATE MATERIALIZED VIEW totals AS SELECT region, SUM(amount) AS total FROM silver GROUP BY region HAVING SUM(amount) > 5;`,
				`CREATE MATERIALIZED VIEW report AS SELECT region FROM totals;`},
			want: map[string]want{"orders": unchanged, "silver": unchanged, "totals": changesRows, "report": followsRows},
		},
		{
			name:   "a star below takes the new column and is computed again",
			before: []string{orders, silver, everyone, big},
			after:  []string{orders, `CREATE MATERIALIZED VIEW silver AS SELECT id, region, amount, amount * 2 AS twice FROM orders;`, everyone, big},
			want:   map[string]want{"orders": unchanged, "silver": addsColumns, "everyone": fillsColumns, "big": kept},
		},
		{
			name:   "a filter changes the rows below",
			before: []string{orders, silver, totals, big},
			after:  []string{orders, `CREATE MATERIALIZED VIEW silver AS SELECT id, region, amount FROM orders WHERE amount > 1;`, totals, big},
			want:   map[string]want{"orders": unchanged, "silver": changesRows, "totals": followsRows, "big": followsRows},
		},
		{
			name:   "a changed expression changes the rows below",
			before: []string{orders, silver, totals},
			after:  []string{orders, `CREATE MATERIALIZED VIEW silver AS SELECT id, region, amount + 1 AS amount FROM orders;`, totals},
			want:   map[string]want{"orders": unchanged, "silver": changesRows, "totals": followsRows},
		},
		{
			name:   "a dropped column needs a full refresh",
			before: []string{orders, silver, big},
			after:  []string{orders, `CREATE MATERIALIZED VIEW silver AS SELECT id, amount FROM orders;`, big},
			want:   map[string]want{"orders": unchanged, "silver": needsRefresh, "big": followsRows},
		},
		{
			name:   "a dropped column below a star needs a full refresh there",
			before: []string{orders, silver, everyone},
			after:  []string{orders, `CREATE MATERIALIZED VIEW silver AS SELECT id, amount FROM orders;`, everyone},
			want:   map[string]want{"orders": unchanged, "silver": needsRefresh, "everyone": needsRefreshBelow},
		},
		{
			name:   "a changed check that only reports",
			before: []string{orders, silver, totals},
			after: []string{orders, `CREATE MATERIALIZED VIEW silver (CONSTRAINT positive EXPECT (amount > 0)) AS SELECT id, region, amount FROM orders;`,
				totals},
			want: map[string]want{"orders": unchanged, "silver": checksOnly, "totals": kept},
		},
		{
			name:   "a check that drops rows",
			before: []string{orders, silver, totals},
			after: []string{orders, `CREATE MATERIALIZED VIEW silver (CONSTRAINT positive EXPECT (amount > 0) ON VIOLATION DROP ROW) AS SELECT id, region, amount FROM orders;`,
				totals},
			want: map[string]want{"orders": unchanged, "silver": changesRows, "totals": followsRows},
		},
		{
			name:   "a new and a removed table",
			before: []string{orders, silver, big},
			after:  []string{orders, silver, totals},
			want:   map[string]want{"orders": unchanged, "silver": unchanged, "totals": created, "big": removed},
		},
		{
			name:   "a table with new_data_only keeps no table below a change",
			before: []string{orders, silver, totals, `CREATE MATERIALIZED VIEW tail TBLPROPERTIES ('refresh_policy' = 'new_data_only') AS SELECT id FROM orders;`},
			after: []string{orders, `CREATE MATERIALIZED VIEW silver AS SELECT id, region, amount, 1 AS one FROM orders;`, totals,
				`CREATE MATERIALIZED VIEW tail TBLPROPERTIES ('refresh_policy' = 'new_data_only') AS SELECT id FROM orders;`},
			want: map[string]want{"orders": unchanged, "silver": addsColumns, "totals": recomputedAllSame, "tail": unchanged},
		},
		{
			name:   "new_data_only on the changed table itself",
			before: []string{orders, silver},
			after:  []string{orders, `CREATE MATERIALIZED VIEW silver TBLPROPERTIES ('refresh_policy' = 'new_data_only') AS SELECT id, region, amount FROM orders WHERE id > 1;`},
			want:   map[string]want{"orders": unchanged, "silver": keptByPolicyChange},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			lake := newLake(t)
			lake.drop(`{"id":1,"region":"eu","amount":10}`, `{"id":2,"region":"us","amount":3}`)
			lake.mustRun(sqlPipeline(lake, test.before...))
			prog, err := sqlPipeline(lake, test.after...).Compile(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			changes, err := PlanChange(t.Context(), lake.ckpt, "shop", prog)
			if err != nil {
				t.Fatal(err)
			}
			got := map[string]want{}
			for _, change := range changes {
				got[change.Table] = want{change.Decision, change.Action, change.Category}
				if change.Reason == "" {
					t.Errorf("%s: no reason", change.Table)
				}
			}
			if !maps.Equal(got, test.want) {
				for _, change := range changes {
					t.Logf("%s: %s %s %s: %s", change.Table, change.Decision, change.Action, change.Category, change.Reason)
				}
				t.Fatalf("got %v\nwant %v", got, test.want)
			}
		})
	}
}

// TestPlanCategoriesOfASource: a source that reads another folder changes
// the rows of the table that reads it, and of the tables below it.
func TestPlanCategoriesOfASource(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"region":"eu","amount":10}`)
	pipeline := func() *dyn.Pipeline {
		return sqlPipeline(lake, `CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('{landing}', format => 'json');`,
			`CREATE MATERIALIZED VIEW silver AS SELECT id FROM orders;`)
	}
	lake.mustRun(pipeline())
	lake.landing = memURL("elsewhere")
	lake.drop(`{"id":1,"region":"eu","amount":10}`)
	prog, err := pipeline().Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	changes, err := PlanChange(t.Context(), lake.ckpt, "shop", prog)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 2 {
		t.Fatalf("changes %+v", changes)
	}
	for _, change := range changes {
		if change.Category != CategoryIndirectlyBreaking || change.Action != ActionRecompute {
			t.Errorf("%s: %s %s, want recompute %s (%s)", change.Table, change.Action, change.Category, CategoryIndirectlyBreaking, change.Reason)
		}
	}
}

// TestPlanCategoriesWithoutAStoredShape: a commit written before shapes
// were stored cannot tell which change keeps rows, so every change counts
// as breaking and nothing is kept.
func TestPlanCategoriesWithoutAStoredShape(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"region":"eu","amount":10}`)
	const orders = `CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('{landing}', format => 'json');`
	const totals = `CREATE MATERIALIZED VIEW totals AS SELECT region, SUM(amount) AS total FROM silver GROUP BY region;`
	before, err := sqlPipeline(lake, orders, `CREATE MATERIALIZED VIEW silver AS SELECT id, region, amount FROM orders;`, totals).Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	stored := map[string]tableMeta{}
	for _, table := range before.Tables() {
		stored[table.Name] = tableMeta{Fingerprint: table.Fingerprint, Definition: table.Definition, Schema: table.Schema}
	}
	after, err := sqlPipeline(lake, orders, `CREATE MATERIALIZED VIEW silver AS SELECT id, region, amount, 1 AS one FROM orders;`, totals).Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	changes, plan, err := decide(&program{tables: after.Tables()}, stored, true)
	if err != nil {
		t.Fatal(err)
	}
	categories := map[string]Category{}
	for _, change := range changes {
		categories[change.Table] = change.Category
	}
	if categories["silver"] != CategoryDirectlyBreaking || categories["totals"] != CategoryIndirectlyBreaking || len(plan.Keep) > 0 {
		t.Fatalf("categories %v, kept %v", categories, plan.Keep)
	}
}
