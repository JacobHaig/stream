package stream_test

import (
	"slices"
	"testing"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/row"
)

func TestRecordString(t *testing.T) {
	schema := row.MustSchema(
		row.Column{ID: 1, Name: "id", Kind: row.KindInt},
		row.Column{ID: 2, Name: "seq", Kind: row.KindInt},
	)
	r := stream.Record{Row: row.Make(row.Int(1)), Schema: schema}
	if got, want := r.String(), "id=1 seq=NULL"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}

func TestSnapshotChanges(t *testing.T) {
	schema := row.MustSchema(
		row.Column{ID: 1, Name: "id", Kind: row.KindInt},
		row.Column{ID: 2, Name: "seq", Kind: row.KindInt},
	)
	old := row.Make(row.Int(1))
	kept := row.Make(row.Int(2))
	added := row.Make(row.Int(3), row.Int(7))
	before := stream.Snapshot{Schema: schema, Rows: map[row.Row]int64{old: 1, kept: 1}}
	after := stream.Snapshot{Schema: schema, Rows: map[row.Row]int64{kept: 1, added: 2}}

	gotAdded, gotRemoved := after.Changes(before)
	if want := []string{"id=3 seq=7", "id=3 seq=7"}; !slices.Equal(gotAdded, want) {
		t.Errorf("added = %q, want %q", gotAdded, want)
	}
	// A row written before seq existed reads seq as NULL.
	if want := []string{"id=1 seq=NULL"}; !slices.Equal(gotRemoved, want) {
		t.Errorf("removed = %q, want %q", gotRemoved, want)
	}
	if want := []string{"id=2 seq=NULL", "id=3 seq=7", "id=3 seq=7"}; !slices.Equal(after.Lines(), want) {
		t.Errorf("Lines() = %q, want %q", after.Lines(), want)
	}
}

func TestReadSnapshot(t *testing.T) {
	ctx := t.Context()
	lake, in := memURL(t), memURL(t)
	p := stream.NewPipeline("p", stream.Storage(lake))
	p.StreamingTable("t", p.ReadFiles("files", in+"/v/", stream.JSON))
	location := p.TableLocation("t")

	empty, err := stream.ReadSnapshot(ctx, location)
	if err != nil || len(empty.Lines()) != 0 {
		t.Fatalf("a table that does not exist: %q, %v; want no rows", empty.Lines(), err)
	}

	put(t, in, "v/1.jsonl", "{\"a\":2,\"b\":\"x\"}\n{\"a\":1,\"b\":\"y\"}\n")
	e := engine.New(engine.Checkpoints(lake + "/_checkpoints"))
	if err := e.Add(p, engine.Triggered()); err != nil {
		t.Fatal(err)
	}
	if err := e.Run(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := stream.ReadSnapshot(ctx, location)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"a=1 b=y", "a=2 b=x"}; !slices.Equal(s.Lines(), want) {
		t.Errorf("Lines() = %q, want %q", s.Lines(), want)
	}
}
