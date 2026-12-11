package engine

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/typedtest"
)

// TestSinkAheadOfCheckpoints: openWriters refuses to run a pipeline whose
// own table holds epochs the checkpoints do not know about, because the
// writer is idempotent per epoch and would skip them. An extra sink is the
// same kind of writer and was not checked, so the epochs it had already
// seen were dropped on the floor: the export stayed as it was and nothing
// said why.
func TestSinkAheadOfCheckpoints(t *testing.T) {
	ckpt, store, exp := memURL("ckpt"), memURL("p"), memURL("export")
	src := typedtest.NewSource[Item]("in")
	build := func() *typed.Pipeline {
		pipeline := typed.NewPipeline("p", typed.Storage(store))
		pipeline.StreamingTable("t", pipeline.Read[Item](src),
			typed.ExportTo[Item](table.Sink[Item](exp, table.WriterID{Pipeline: "p", Table: "export"})))
		return pipeline
	}
	run := func() error {
		engine := New(testOpts(ckpt)...)
		engine.Add(build(), Triggered())
		return engine.Run(t.Context())
	}
	for i := range int64(3) {
		src.Insert(Item{SKU: "a", Qty: i})
		if err := run(); err != nil {
			t.Fatalf("epoch %d: %v", i+1, err)
		}
	}
	before := contents[Item](t, exp)
	if len(before) != 3 {
		t.Fatalf("export before = %v, want 3 rows", before)
	}

	// The pipeline's own table is removed and its checkpoints cleared, by
	// hand, but the export is left alone: it still holds epochs 1 to 3.
	if err := table.Drop(t.Context(), loc(store, "t")); err != nil {
		t.Fatal(err)
	}
	bucket, err := storage.Open(t.Context(), ckpt+"/p")
	if err != nil {
		t.Fatal(err)
	}
	if err := (checkpoints{bucket}).clear(t.Context()); err != nil {
		t.Fatal(err)
	}

	src.Insert(Item{SKU: "b", Qty: 9})
	err = run()
	if err == nil {
		t.Fatalf("the run went ahead; export = %v (the epochs the sink had already seen were dropped)", contents[Item](t, exp))
	}
	for _, want := range []string{"export", "FullRefresh"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not name %q: %v", want, err)
		}
	}
}
