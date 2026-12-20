package observe

import (
	"os"
	"path/filepath"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/table"
)

// Describe reads a source's kind, path and backlog from the source hooks.
func TestDescribeSources(t *testing.T) {
	dir := t.TempDir()
	landing := filepath.Join(dir, "landing")
	if err := os.MkdirAll(landing, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a.json", "b.json"} {
		if err := os.WriteFile(filepath.Join(landing, name), []byte(`{"n": 1}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	src := files.Rows("raw_files", landing+"/", files.JSON)
	fi := sourceInfo(src.Name(), src, src.Latest)
	if fi.Kind != "files" || fi.Path == "" || fi.Backlog == nil {
		t.Fatalf("files source = %+v", fi)
	}
	if n, size, oldest, err := fi.Backlog(t.Context(), nil); err != nil || n != 2 || size != 18 || oldest.IsZero() {
		t.Errorf("backlog = %d files, %d bytes, oldest %s, %v; want 2 files, 18 bytes and a landing time",
			n, size, oldest, err)
	}
	feed := table.Rows("other_feed", filepath.Join(dir, "lake", "other"))
	ti := sourceInfo(feed.Name(), feed, feed.Latest)
	if ti.Kind != "table" || ti.TableLocation == "" {
		t.Errorf("table source = %+v", ti)
	}

	// Through a pipeline: the kind is right even when the source does not
	// expose its path yet.
	p := stream.NewPipeline("shop", stream.Storage(filepath.Join(dir, "lake")))
	p.StreamingTable("raw", p.ReadFiles("raw_files", landing+"/", stream.JSON))
	info, err := Describe(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	if len(info.Sources) != 1 || info.Sources[0].Kind != "files" {
		t.Errorf("sources = %+v", info.Sources)
	}
}

// The pipeline summary counts tables by kind, so the dashboard can draw a
// pipeline's kinds without a request per pipeline.
func TestDescribeTableKinds(t *testing.T) {
	dir := t.TempDir()
	landing := filepath.Join(dir, "landing")
	if err := os.MkdirAll(landing, 0o755); err != nil {
		t.Fatal(err)
	}
	pipeline := stream.NewPipeline("shop", stream.Storage(filepath.Join(dir, "lake")))
	raw := pipeline.StreamingTable("raw", pipeline.ReadFiles("raw_files", landing+"/", stream.JSON))
	pipeline.StreamingTable("clean", raw)
	pipeline.AutoCDC("users", raw, stream.Keys("id"), stream.SequenceBy("seq"))
	pipeline.MaterializedView("totals", raw)
	info, err := Describe(t.Context(), pipeline)
	if err != nil {
		t.Fatal(err)
	}
	kinds := info.TableKinds()
	want := map[string]int{KindStreamingTable: 2, KindAutoCDC: 1, KindMaterializedView: 1}
	if len(kinds) != len(want) {
		t.Fatalf("table kinds = %v, want %v", kinds, want)
	}
	for kind, count := range want {
		if kinds[kind] != count {
			t.Errorf("table kinds = %v, want %v", kinds, want)
		}
	}
	var missing *PipelineInfo
	if kinds := missing.TableKinds(); kinds == nil || len(kinds) != 0 {
		t.Errorf("table kinds of no pipeline = %v, want an empty map", kinds)
	}
}
