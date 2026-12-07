package plan

import (
	"context"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/table"
)

// The dynamic sources and sinks of the storage packages implement the plan
// contract.
var (
	_ Source           = (*files.RowsSource)(nil)
	_ AppendOnlySource = (*files.RowsSource)(nil)
	_ Source           = (*table.RowsSource)(nil)
	_ AppendOnlySource = (*table.RowsSource)(nil)
	_ Sink             = (*table.RowsSink)(nil)
)

type namedSource struct {
	memSource
	desc string
}

func (s *namedSource) String() string { return s.desc }

func TestSourceSchemaOption(t *testing.T) {
	src := &memSource{name: "s", schema: schema("a int")}
	pinned := schema("a int, b string")
	var calls int
	prog, err := Compile(context.Background(), pipe(mv("t", Scan{Source: src}), mv("u", Scan{Source: src})),
		SourceSchema(func(_ context.Context, s Source) (*row.Schema, error) { calls++; return pinned, nil }))
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || names(prog.Table("t").Schema) != "a,b" {
		t.Errorf("calls %d, schema %s", calls, prog.Table("t").Schema)
	}
	// The schema is not part of the fingerprint.
	if compileT(t, pipe(mv("t", Scan{Source: src}))).Table("t").Fingerprint != prog.Table("t").Fingerprint {
		t.Error("fingerprint depends on the source schema")
	}
}

func TestFingerprintOfDescribedSource(t *testing.T) {
	fp := func(desc string) string {
		s := &namedSource{memSource{name: "s", schema: schema("a int")}, desc}
		p := pipe(mv("t", Scan{Source: s}))
		p.Tables[0].Properties = map[string]string{"k": "v"}
		prog := compileT(t, p)
		if prog.Table("t").Properties["k"] != "v" {
			t.Error("properties not in TableInfo")
		}
		return prog.Table("t").Fingerprint
	}
	if fp("read_files('s3://x/', format => 'json')") == fp("read_files('s3://y/', format => 'json')") {
		t.Error("a source's String() is not in the fingerprint")
	}
}
