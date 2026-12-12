package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// post sends a JSON body and returns the status and the body.
func (api *client) post(path, body string) (int, []byte) {
	api.t.Helper()
	request, err := http.NewRequest("POST", api.base+path, strings.NewReader(body))
	if err != nil {
		api.t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	if api.token != "" {
		request.Header.Set("Authorization", "Bearer "+api.token)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		api.t.Fatal(err)
	}
	defer response.Body.Close()
	answer, _ := io.ReadAll(response.Body)
	return response.StatusCode, answer
}

// inspected is a pipeline whose middle step drops rows, so that the panel
// has something to show on both sides of a node: every landing row is read,
// the rows of page p1 are filtered out, and what is left is counted.
func (bed *lake) inspected() *stream.Pipeline {
	pipeline := stream.NewPipeline("ingest", stream.Storage(bed.storage))
	pipeline.StreamingTable("views", pipeline.ReadFiles("view_files", bed.landing+"/", stream.JSON).
		Where("page = 'p0'"),
		stream.Expect("has_user", stream.Col("user_id").IsNotNull(), stream.Drop))
	return pipeline
}

// inspector starts a server over one pipeline and returns a client for it.
func inspector(t *testing.T) (*lake, *client, *httptest.Server) {
	t.Helper()
	bed := newLake(t)
	bed.drop(t, 6)
	srv := server.New(
		server.Pipeline(bed.inspected(), schedule.Every(30*time.Millisecond)),
		server.Checkpoints(bed.checkpoints), server.NoSignals(), server.Logger(quiet()),
	)
	test := httptest.NewServer(srv.Handler())
	t.Cleanup(test.Close)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	go func() { done <- srv.RunService(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("RunService = %v", err)
		}
	})
	return bed, &client{t: t, base: test.URL}, test
}

// nodeOf returns the id of the node whose label contains want.
func nodeOf(t *testing.T, api *client, want string) int {
	t.Helper()
	var listed struct {
		Nodes    []inspect.NodeInfo `json:"nodes"`
		Watching bool               `json:"watching"`
		Error    string             `json:"error"`
	}
	api.get("/api/inspect/ingest/nodes", &listed)
	if listed.Error != "" {
		t.Fatalf("node list: %s", listed.Error)
	}
	for _, node := range listed.Nodes {
		if strings.Contains(node.Label, want) {
			return node.Node
		}
	}
	t.Fatalf("no node whose label holds %q in %+v", want, listed.Nodes)
	return -1
}

// TestInspectShowsRowsAtEveryNode walks the whole feature: the node list,
// the live stream, the rows in and out of one node, the dropped rows with
// the reason, and the column profile. It is the test for "a developer can
// see real rows at any node while the pipeline runs".
func TestInspectShowsRowsAtEveryNode(t *testing.T) {
	bed, api, test := inspector(t)
	filter := nodeOf(t, api, "filter")

	// Nobody is watching yet, so nothing is remembered and asking for rows
	// says so instead of inventing them.
	var before inspect.Rows
	api.get(fmt.Sprintf("/api/inspect/ingest/nodes/%d/rows", filter), &before)
	if len(before.Rows) != 0 || before.Note == "" {
		t.Errorf("rows before anyone watched = %+v, want none and a note", before)
	}

	// Watch, then drop a file: the epoch that reads it is streamed.
	frames := openSSE(t, test.URL+fmt.Sprintf("/api/inspect/ingest/tap?rows=50&profiles=1&nodes=%d", filter))
	bed.drop(t, 6)
	var epoch uint64
	frames.waitFor(t, "an epoch with rows", func(event, data string) bool {
		if event != "tap" {
			return false
		}
		var frame struct {
			Epoch  uint64 `json:"epoch"`
			Source string `json:"source"`
			Nodes  []struct {
				Node    int             `json:"id"`
				RowsIn  int             `json:"rows_in"`
				RowsOut int             `json:"rows_out"`
				Sample  *inspect.Sample `json:"sample"`
			} `json:"nodes"`
		}
		if err := json.Unmarshal([]byte(data), &frame); err != nil {
			t.Fatalf("tap frame: %v\n%s", err, data)
		}
		for _, node := range frame.Nodes {
			if node.Node == filter && node.Sample != nil && node.RowsOut > 0 {
				epoch = frame.Epoch
				return true
			}
		}
		return false
	})

	// The rows coming out of the filter, in the one response shape.
	var out inspect.Rows
	api.get(fmt.Sprintf("/api/inspect/ingest/nodes/%d/rows?epoch=%d&limit=50", filter, epoch), &out)
	if len(out.Rows) == 0 || len(out.Rows) != len(out.Weights) {
		t.Fatalf("rows out = %d, weights = %d, want the same, more than none", len(out.Rows), len(out.Weights))
	}
	if out.Provenance.WroteAnything {
		t.Error("looking at a node reported that it wrote something")
	}
	if out.Provenance.Epoch != epoch || out.Provenance.Sampled != len(out.Rows) {
		t.Errorf("provenance = %+v, want epoch %d and %d sampled", out.Provenance, epoch, len(out.Rows))
	}
	for _, weight := range out.Weights {
		if weight == 0 {
			t.Errorf("a change with weight 0 in %v", out.Weights)
		}
	}
	names := columnNames(out.Schema)
	if names != "page,user_id" && names != "user_id,page" {
		t.Errorf("schema = %s, want the landing columns", names)
	}

	// The rows going in are the rows of the node before it, and there are
	// more of them, because this filter drops half.
	var into inspect.Rows
	api.get(fmt.Sprintf("/api/inspect/ingest/nodes/%d/rows?epoch=%d&side=in&limit=50", filter, epoch), &into)
	if into.Provenance.Total <= out.Provenance.Total {
		t.Errorf("rows in (%d) are not more than rows out (%d) at a filter that drops", into.Provenance.Total, out.Provenance.Total)
	}

	// Compare says the same thing in one answer, and names the rows that
	// went.
	var compare inspect.Comparison
	api.get(fmt.Sprintf("/api/inspect/ingest/nodes/%d/compare?epoch=%d&limit=50", filter, epoch), &compare)
	if compare.Align != inspect.AlignKeep {
		t.Errorf("align = %q, want keep: a filter keeps a subset of its input", compare.Align)
	}
	if compare.RowsIn != into.Provenance.Total || compare.RowsOut != out.Provenance.Total {
		t.Errorf("compare counts = %d in, %d out; rows endpoints said %d and %d",
			compare.RowsIn, compare.RowsOut, into.Provenance.Total, out.Provenance.Total)
	}
	if compare.Dropped != compare.RowsIn-compare.RowsOut {
		t.Errorf("dropped = %d, want %d", compare.Dropped, compare.RowsIn-compare.RowsOut)
	}
	if len(compare.Output.Dropped) == 0 {
		t.Fatal("a filter that dropped rows listed none of them")
	}
	// The header counts the rows the panel shows, which are the ones
	// coming out; a comparison that counted nothing would read "0 rows"
	// above a table full of them.
	if compare.Provenance.Sampled != len(compare.Output.Rows) {
		t.Errorf("compare header says %d rows over a table of %d", compare.Provenance.Sampled, len(compare.Output.Rows))
	}

	// The dropped side on its own, for the panel's third tab.
	var dropped inspect.Rows
	api.get(fmt.Sprintf("/api/inspect/ingest/nodes/%d/rows?epoch=%d&side=dropped&limit=50", filter, epoch), &dropped)
	if len(dropped.Dropped) == 0 || dropped.Provenance.Total != compare.Dropped {
		t.Errorf("dropped rows = %d of %d, want %d", len(dropped.Dropped), dropped.Provenance.Total, compare.Dropped)
	}

	// A profile of what came out, over the rows that were sampled.
	var profiles inspect.ProfileSet
	api.get(fmt.Sprintf("/api/inspect/ingest/nodes/%d/profile?epoch=%d", filter, epoch), &profiles)
	if len(profiles.Profiles) == 0 {
		t.Fatalf("no profiles: %+v", profiles)
	}
	for _, profile := range profiles.Profiles {
		if profile.Name == "page" && profile.Distinct != 1 {
			t.Errorf("page has %d distinct values after a filter on one value", profile.Distinct)
		}
	}
}

// TestInspectPreviewWritesNothing checks the other half of the ask: rows
// before anything is deployed or stored. A preview of a pipeline whose
// tables have never been written must still show rows at every step, and
// must leave the lake empty.
func TestInspectPreviewWritesNothing(t *testing.T) {
	bed := newLake(t)
	bed.drop(t, 8)
	srv := server.New(
		server.Pipeline(bed.inspected(), schedule.Every(time.Hour)),
		server.Checkpoints(bed.checkpoints), server.NoSignals(), server.Logger(quiet()),
	)
	test := httptest.NewServer(srv.Handler())
	t.Cleanup(test.Close)
	api := &client{t: t, base: test.URL}

	code, body := api.post("/api/inspect/ingest/preview", `{"rows":100,"sample":20}`)
	if code != http.StatusOK {
		t.Fatalf("preview = %d %s", code, body)
	}
	var report inspect.Report
	if err := json.Unmarshal(body, &report); err != nil {
		t.Fatalf("preview body: %v\n%s", err, body)
	}
	if len(report.Sources) != 1 || report.Sources[0].Rows != 8 {
		t.Fatalf("sources = %+v, want the 8 landing rows", report.Sources)
	}
	var filter, table *inspect.Step
	for index := range report.Steps {
		switch {
		case strings.Contains(report.Steps[index].Label, "filter"):
			filter = &report.Steps[index]
		case strings.HasPrefix(report.Steps[index].Label, "table "):
			table = &report.Steps[index]
		}
	}
	if filter == nil || table == nil {
		t.Fatalf("steps = %+v, want a filter and a table", report.Steps)
	}
	if filter.RowsIn != 8 || filter.RowsOut != 4 || filter.Dropped != 4 {
		t.Errorf("filter: in=%d out=%d dropped=%d, want 8/4/4", filter.RowsIn, filter.RowsOut, filter.Dropped)
	}
	if filter.Sample == nil || len(filter.Sample.Rows) == 0 {
		t.Error("the filter step showed no rows")
	}

	// Nothing was written: no table files and no checkpoint.
	for _, dir := range []string{bed.storage, bed.checkpoints} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Errorf("%s holds %v after a preview, want nothing", filepath.Base(dir), names(entries))
		}
	}

	// The same rows through the one response shape, with the source and
	// the cost on them.
	node := nodeOf(t, api, "filter")
	var rows inspect.Rows
	api.get(fmt.Sprintf("/api/inspect/ingest/nodes/%d/rows?source=preview&limit=20", node), &rows)
	if rows.Source != inspect.FromPreview || rows.Provenance.WroteAnything {
		t.Errorf("preview rows = source %q, wrote %v; want preview and false", rows.Source, rows.Provenance.WroteAnything)
	}
	if len(rows.Rows) != 4 || rows.Provenance.Total != 4 {
		t.Errorf("preview rows = %d of %d, want 4 of 4", len(rows.Rows), rows.Provenance.Total)
	}
	if rows.Provenance.FilesRead == 0 {
		t.Error("a preview that read a file reported no files read")
	}

	var compare inspect.Comparison
	api.get(fmt.Sprintf("/api/inspect/ingest/nodes/%d/compare?source=preview&limit=20", node), &compare)
	if compare.RowsIn != 8 || compare.RowsOut != 4 || compare.Align != inspect.AlignKeep {
		t.Errorf("preview compare = %d in, %d out, align %q; want 8/4/keep", compare.RowsIn, compare.RowsOut, compare.Align)
	}
	if compare.Provenance.Sampled != len(compare.Output.Rows) {
		t.Errorf("compare header says %d rows over a table of %d", compare.Provenance.Sampled, len(compare.Output.Rows))
	}
	// A preview knows the condition each dropped row failed, because it
	// compiled the pipeline and has the plan's checks in hand.
	if len(compare.Output.Dropped) == 0 {
		t.Fatal("the preview dropped 4 rows and explained none")
	}
	for _, dropped := range compare.Output.Dropped {
		if !strings.Contains(dropped.Why, "page") {
			t.Errorf("dropped row %+v, want the page condition as the reason", dropped)
		}
	}
}

// TestInspectIsSilentWhenNobodyWatches is the cost claim at the API: with
// no tap stream open, a pipeline that runs remembers no epochs, so there is
// nothing to serve and nothing was spent making it.
func TestInspectIsSilentWhenNobodyWatches(t *testing.T) {
	bed, api, _ := inspector(t)
	bed.drop(t, 4)
	waitFor(t, "an update", func() bool {
		var list struct {
			Updates []struct {
				State string `json:"state"`
			} `json:"updates"`
		}
		api.get("/api/pipelines/ingest/updates", &list)
		return len(list.Updates) > 0 && list.Updates[0].State == "completed"
	})
	var listed struct {
		Watching bool `json:"watching"`
		Epochs   []struct {
			Epoch uint64 `json:"epoch"`
		} `json:"epochs"`
	}
	api.get("/api/inspect/ingest/nodes", &listed)
	if listed.Watching || len(listed.Epochs) != 0 {
		t.Errorf("an unwatched pipeline remembered %d epochs (watching=%v), want none",
			len(listed.Epochs), listed.Watching)
	}
}

func columnNames(schema []inspect.Column) string {
	var out []string
	for _, column := range schema {
		out = append(out, column.Name)
	}
	return strings.Join(out, ",")
}

func names(entries []os.DirEntry) []string {
	var out []string
	for _, entry := range entries {
		out = append(out, entry.Name())
	}
	return out
}
