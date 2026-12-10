package catalog_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

func col(name string, k row.Kind) row.Column { return row.Column{Name: name, Kind: k, Nullable: true} }

// writeTable commits rows into <lake>/<name> as pipeline p.
func writeTable(t *testing.T, lake, p, name string, epoch uint64, schema *row.Schema, rows ...row.Row) {
	t.Helper()
	w, err := table.OpenWriter(t.Context(), filepath.Join(lake, name), table.WriterID{Pipeline: p, Table: name})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.CommitRows(t.Context(), epoch, schema, zset.Insert(rows...)); err != nil {
		t.Fatal(err)
	}
}

// A lake nobody registered still lists every table it holds, with the
// right columns and row count: no user action, no engine.
func TestDerivedFromLake(t *testing.T) {
	lake := t.TempDir()
	schema := row.MustSchema(col("id", row.KindInt), col("name", row.KindString))
	writeTable(t, lake, "shop", "orders", 1, schema, row.Make(row.Int(1), row.String("a")), row.Make(row.Int(2), row.String("b")))
	// A checkpoint folder is not a table.
	if err := os.MkdirAll(filepath.Join(lake, "_checkpoints", "shop"), 0o777); err != nil {
		t.Fatal(err)
	}

	r := catalog.NewReader(lake, catalog.Options{})
	tree, err := r.Tree(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(tree.Catalogs) != 1 || tree.Catalogs[0].Name != catalog.DefaultCatalog {
		t.Fatalf("catalogs = %+v, want one named %s", tree.Catalogs, catalog.DefaultCatalog)
	}
	c := tree.Catalogs[0]
	if len(c.Schemas) != 1 || c.Schemas[0].Name != catalog.DefaultSchema {
		t.Fatalf("schemas = %+v, want one named %s", c.Schemas, catalog.DefaultSchema)
	}
	tables := c.Schemas[0].Tables
	if len(tables) != 1 || tables[0].Name != "orders" {
		t.Fatalf("tables = %+v, want orders", tables)
	}
	if tables[0].Format != catalog.FormatStream {
		t.Fatalf("format = %q, want %q", tables[0].Format, catalog.FormatStream)
	}
	if tables[0].Stats.Rows == nil || *tables[0].Stats.Rows != 2 {
		t.Fatalf("rows = %v, want 2", tables[0].Stats.Rows)
	}

	ref := catalog.Ref{Catalog: catalog.DefaultCatalog, Schema: catalog.DefaultSchema, Name: "orders"}
	d, err := r.Table(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	if got := colNames(d.Columns); !slices.Equal(got, []string{"id", "name"}) {
		t.Fatalf("columns = %v, want id, name", got)
	}
	if len(d.Versions) != 1 || d.Versions[0].Operation != "WRITE" || d.Versions[0].RowsAdded != 2 {
		t.Fatalf("versions = %+v", d.Versions)
	}
	if len(d.SchemaHistory) != 1 || d.SchemaHistory[0].Version != 1 {
		t.Fatalf("schema history = %+v", d.SchemaHistory)
	}
	p, err := r.Preview(t.Context(), ref, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Rows) != 2 || p.Total != 2 || p.Truncated {
		t.Fatalf("preview = %+v", p)
	}
}

// Registration puts a table in its pipeline's schema, with its type,
// lineage and location, and writes files a person can read and edit.
func TestSyncAndRead(t *testing.T) {
	lake := t.TempDir()
	schema := row.MustSchema(col("id", row.KindInt))
	writeTable(t, lake, "shop", "orders", 1, schema, row.Make(row.Int(1)))

	s := catalog.Open(lake)
	snap := catalog.Snapshot{
		Catalog: catalog.DefaultCatalog,
		Schemas: []catalog.SchemaInfo{{Name: "shop", Pipeline: "shop"}},
		Tables: []catalog.Entry{{
			Schema: "shop", Name: "orders", Type: catalog.TypeStreamingTable, Format: catalog.FormatStream,
			Location: filepath.Join(lake, "orders"), Pipeline: "shop", Upstream: []string{"source:files"},
			Downstream: []string{"main.shop.daily"},
		}},
	}
	n, err := catalog.Sync(t.Context(), s, snap)
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("wrote %d files, want 3 (catalog, schema, table)", n)
	}
	// Running it again writes nothing: the files are already right.
	if n, err := catalog.Sync(t.Context(), s, snap); err != nil || n != 0 {
		t.Fatalf("second sync wrote %d files (err %v), want 0", n, err)
	}

	data, err := os.ReadFile(filepath.Join(lake, "_catalog", "shop", "orders.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "\n  \"name\": \"orders\",") {
		t.Fatalf("the descriptor is not indented JSON:\n%s", data)
	}

	r := catalog.NewReader(lake, catalog.Options{})
	tree, err := r.Tree(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(tree.Catalogs) != 1 || len(tree.Catalogs[0].Schemas) != 1 {
		t.Fatalf("tree = %+v, want one catalog with one schema", tree)
	}
	sv := tree.Catalogs[0].Schemas[0]
	if sv.Name != "shop" || sv.Pipeline != "shop" {
		t.Fatalf("schema = %+v, want shop", sv)
	}
	if len(sv.Tables) != 1 {
		t.Fatalf("tables = %+v, want one (the lake scan must not list it twice)", sv.Tables)
	}
	got := sv.Tables[0]
	if got.Type != catalog.TypeStreamingTable || got.Pipeline != "shop" ||
		!slices.Equal(got.Upstream, []string{"source:files"}) || !slices.Equal(got.Downstream, []string{"main.shop.daily"}) {
		t.Fatalf("entry = %+v", got.Entry)
	}
	if got.Stats.Rows == nil || *got.Stats.Rows != 1 {
		t.Fatalf("rows = %v, want 1", got.Stats.Rows)
	}
}

// A comment somebody wrote into a descriptor survives the next sync.
func TestSyncKeepsTheUsersComment(t *testing.T) {
	lake := t.TempDir()
	s := catalog.Open(lake)
	e := catalog.Entry{Schema: "shop", Name: "orders", Type: catalog.TypeStreamingTable,
		Format: catalog.FormatStream, Location: filepath.Join(lake, "orders")}
	if _, err := catalog.Sync(t.Context(), s, catalog.Snapshot{Tables: []catalog.Entry{e}}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(lake, "_catalog", "shop", "orders.json")
	var stored map[string]any
	readJSON(t, path, &stored)
	stored["comment"] = "the orders as they arrive"
	writeJSON(t, path, stored)

	// The service now reports a changed type: the fact is updated, the
	// comment is not touched.
	e.Type = catalog.TypeMaterializedView
	if _, err := catalog.Sync(t.Context(), s, catalog.Snapshot{Tables: []catalog.Entry{e}}); err != nil {
		t.Fatal(err)
	}
	readJSON(t, path, &stored)
	if stored["comment"] != "the orders as they arrive" {
		t.Fatalf("comment = %v, want the user's", stored["comment"])
	}
	if stored["type"] != catalog.TypeMaterializedView {
		t.Fatalf("type = %v, want it updated", stored["type"])
	}
}

// A table the service knows about but that has not committed yet is in
// the catalog, with the columns its plan declares.
func TestLiveTablesWithoutALake(t *testing.T) {
	live := []catalog.Entry{{
		Catalog: "main", Schema: "shop", Name: "orders", Type: catalog.TypeStreamingTable,
		Columns: []catalog.Column{{Name: "id", Type: "int", Nullable: true}},
	}}
	r := catalog.NewReader("", catalog.Options{Live: func() []catalog.Entry { return live }})
	tree, err := r.Tree(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(tree.Catalogs) != 1 || len(tree.Catalogs[0].Schemas[0].Tables) != 1 {
		t.Fatalf("tree = %+v", tree)
	}
	d, err := r.Table(t.Context(), catalog.Ref{Catalog: "main", Schema: "shop", Name: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if got := colNames(d.Columns); !slices.Equal(got, []string{"id"}) {
		t.Fatalf("columns = %v, want id", got)
	}
	if _, err := r.Table(t.Context(), catalog.Ref{Catalog: "main", Schema: "shop", Name: "nope"}); err == nil {
		t.Fatal("an unknown table must be an error")
	}
}

// The live description wins over the file, and the file's comment still
// survives, so the dashboard never shows a stale type.
func TestLiveWinsOverTheFile(t *testing.T) {
	lake := t.TempDir()
	s := catalog.Open(lake)
	stored := catalog.Entry{Schema: "shop", Name: "orders", Type: catalog.TypeStreamingTable,
		Comment: "written by hand", Location: filepath.Join(lake, "orders")}
	if _, err := catalog.Sync(t.Context(), s, catalog.Snapshot{Tables: []catalog.Entry{stored}}); err != nil {
		t.Fatal(err)
	}
	live := catalog.Entry{Catalog: "main", Schema: "shop", Name: "orders", Type: catalog.TypeMaterializedView,
		Location: filepath.Join(lake, "orders"), Pipeline: "shop"}
	r := catalog.NewReader(lake, catalog.Options{Live: func() []catalog.Entry { return []catalog.Entry{live} }})
	e, err := r.Entry(t.Context(), catalog.Ref{Catalog: "main", Schema: "shop", Name: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if e.Type != catalog.TypeMaterializedView {
		t.Fatalf("type = %q, want the live one", e.Type)
	}
	if e.Comment != "written by hand" {
		t.Fatalf("comment = %q, want the stored one", e.Comment)
	}
}

func TestValidName(t *testing.T) {
	for _, s := range []string{"main", "shop", "a.b", "a-b_c+d", "T1"} {
		if !catalog.ValidName(s) {
			t.Errorf("ValidName(%q) = false, want true", s)
		}
	}
	for _, s := range []string{"", "_log", ".hidden", "a/b", "a\\b", "a b", strings.Repeat("x", 129)} {
		if catalog.ValidName(s) {
			t.Errorf("ValidName(%q) = true, want false", s)
		}
	}
}

func colNames(cols []catalog.Column) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name
	}
	return out
}

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		t.Fatal(err)
	}
}

func writeJSON(t *testing.T, path string, v any) {
	t.Helper()
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o666); err != nil {
		t.Fatal(err)
	}
}
