package e2e

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/scenario/pageviews"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// reportsAfterDay is the expected views_per_page of the Go pipeline
// "reports" after days 1 and 2: the page views of page_views_slim (which
// keeps the "/health" views), counted per page.
var reportsAfterDay = [][]string{
	lines(
		"page=/cart views=1",
		"page=/health views=1",
		"page=/home views=1",
	),
	lines(
		"page=/cart views=1",
		"page=/health views=2",
		"page=/home views=2",
		"page=/pay views=1",
	),
}

// TestServeMixedGoAndSQL runs one in-process server (§2.2 of the plan) with
// the medallion SQL pipeline and a Go pipeline, "reports", built with the
// DataFrame API, that reads the SQL pipeline's page_views_slim table. The
// Go pipeline checks its sources only once an hour, so its updates after
// day 1 and day 2 can only come from the SQL pipeline's commits waking it.
func TestServeMixedGoAndSQL(t *testing.T) {
	if testing.Short() {
		t.Skip("runs a server for several seconds; skipped with -short")
	}
	p := newProject(t, "")
	// The .sql files name the landing folders relative to the working
	// folder, as `stream serve` does after it changes into the project.
	t.Chdir(p.dir)
	layout := pageviews.Layout{Root: p.dir}

	medallion := stream.NewPipeline(pipeline, stream.Storage(layout.Lake()))
	must(t, medallion.LoadSQLDir(p.dir))
	reports := stream.NewPipeline("reports", stream.Storage(layout.Lake()))
	slim := reports.ReadTable(layout.Table("page_views_slim"))
	reports.MaterializedView("views_per_page", slim.GroupBy("page").Agg(stream.Count().As("views")))

	addr := make(chan string, 1)
	srv := server.New(
		server.Pipeline(medallion, schedule.Every(200*time.Millisecond), schedule.Origin("sql", p.dir)),
		server.Pipeline(reports, schedule.Every(time.Hour)), // origin: found from the definition
		server.Checkpoints(layout.Checkpoints()), server.Name("shop"),
		server.Address("127.0.0.1:0"), server.Dashboard(), server.Metrics(),
		server.NoSignals(), server.Token(""), server.Logger(testLogger(t)),
		server.OnListen(func(a string) { addr <- a }),
	)
	ctx, cancel := context.WithCancel(context.Background())
	s := &serveProc{done: make(chan struct{})}
	go func() {
		s.err = srv.Run(ctx)
		close(s.done)
	}()
	t.Cleanup(func() {
		cancel()
		<-s.done
	})
	select {
	case a := <-addr:
		s.base = "http://" + a
	case <-s.done:
		t.Fatalf("server.Run: %v", s.err)
	case <-time.After(30 * time.Second):
		t.Fatal("the server did not listen within 30s")
	}

	// Both pipelines appear, with their origins and the link between them.
	var list observe.PipelineList
	s.get(t, "/api/pipelines", &list)
	byName := map[string]observe.Pipeline{}
	for _, pl := range list.Pipelines {
		byName[pl.Name] = pl
	}
	if got := slices.Sorted(maps.Keys(byName)); !slices.Equal(got, []string{pipeline, "reports"}) {
		t.Fatalf("pipelines %v, want medallion and reports", got)
	}
	if o := byName[pipeline].Origin; o != "sql" {
		t.Errorf("medallion origin %q, want sql", o)
	}
	if o := byName["reports"].Origin; o != "dataframe" {
		t.Errorf("reports origin %q, want dataframe", o)
	}
	if up, down := byName["reports"].Upstreams, byName[pipeline].Downstreams; !slices.Contains(up, pipeline) || !slices.Contains(down, "reports") {
		t.Errorf("reports upstreams %v, medallion downstreams %v; want medallion -> reports", up, down)
	}
	hasLink := func(l observe.PipelineList) bool {
		return slices.ContainsFunc(l.Links, func(k observe.Link) bool {
			return k.From == observe.TableRef{Pipeline: pipeline, Table: "page_views_slim"} && k.To.Pipeline == "reports"
		})
	}
	if !hasLink(list) {
		t.Errorf("links %+v, want medallion.page_views_slim -> reports", list.Links)
	}
	var detail observe.PipelineDetail
	s.get(t, "/api/pipelines/reports", &detail)
	if !slices.ContainsFunc(detail.Graph.Edges, func(e observe.GraphEdge) bool {
		return e.From == pipeline+".page_views_slim" && e.To == "views_per_page"
	}) {
		t.Errorf("reports graph edges %+v, want medallion.page_views_slim -> views_per_page", detail.Graph.Edges)
	}

	// The startup updates: no input yet.
	reportsIDs := func() map[int64]observe.Update {
		var l updateList
		s.get(t, "/api/pipelines/reports/updates?limit=500", &l)
		out := map[int64]observe.Update{}
		for _, u := range l.Updates {
			out[u.ID] = u
		}
		return out
	}
	s.waitFor(t, 30*time.Second, "both startup updates to end", func() (bool, string) {
		var l observe.PipelineList
		if err := s.tryGet("/api/pipelines", &l); err != nil {
			return false, err.Error()
		}
		for _, pl := range l.Pipelines {
			if pl.LastUpdate == nil || !pl.LastUpdate.State.Done() || pl.CurrentUpdate != nil {
				return false, pl.Name + " " + string(pl.State)
			}
		}
		return true, ""
	})

	for i, day := range pageviews.Days[:2] {
		before := reportsIDs()
		p.dropDay(t, day)
		s.waitTables(t, fmt.Sprintf("the medallion tables after day %d", day.Number), medallionAfterDay[i])
		want := slices.Sorted(slices.Values(reportsAfterDay[i]))
		// Wait for the rows and for the update that wrote them to end.
		var woken []observe.Update
		s.waitFor(t, 30*time.Second, fmt.Sprintf("reports.views_per_page after day %d", day.Number), func() (bool, string) {
			got, err := s.previewRowsOf("reports", "views_per_page")
			if err != nil {
				return false, err.Error()
			}
			if !slices.Equal(got, want) {
				return false, fmt.Sprintf("got %s, want %s", strings.Join(got, " | "), strings.Join(want, " | "))
			}
			woken = woken[:0]
			for id, u := range reportsIDs() {
				if _, old := before[id]; !old {
					if !u.State.Done() {
						return false, fmt.Sprintf("update %d is %s", id, u.State)
					}
					if u.Rows > 0 {
						woken = append(woken, u)
					}
				}
			}
			return len(woken) > 0, "no new reports update wrote rows"
		})
		// The update that wrote it was woken by medallion's commit: the
		// hourly trigger had not come round.
		for _, u := range woken {
			if u.Cause != "upstream" || u.State != "completed" {
				t.Errorf("day %d: reports update %d has cause %s and state %s, want upstream and completed", day.Number, u.ID, u.Cause, u.State)
			}
		}
		t.Logf("day %d: %d reports update(s) woken by medallion", day.Number, len(woken))
	}

	// The link carries the rows page_views_slim wrote in its last update.
	s.waitFor(t, 10*time.Second, "the link to show rows", func() (bool, string) {
		var l observe.PipelineList
		if err := s.tryGet("/api/pipelines", &l); err != nil {
			return false, err.Error()
		}
		for _, k := range l.Links {
			if k.From.Table == "page_views_slim" && k.To.Pipeline == "reports" {
				return k.Rows == 3, fmt.Sprintf("link rows %d, want 3 (day 2's slim rows)", k.Rows)
			}
		}
		return false, "no link"
	})
}
