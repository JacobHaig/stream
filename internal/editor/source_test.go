package editor

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const imported = "-- raw; header\r\ncReATE OR REFRESH STREAMING TABLE raw COMMENT 'so;urce' as\r\n" +
	"select * FROM STREAM read_files(r'landing\\orders', format => 'JSON', maxFilesPerEpoch => 7) where amount /* keep */ > 10; -- one\r\n" +
	"/* totals */ CREATE MATERIALIZED VIEW totals AS select country, sum(amount) as total FROM raw GROUP BY country;\n" +
	"CREATE MATERIALIZED VIEW picked AS SELECT country, amount FROM (select *, amount * 2 as extra from raw where country <> 'x;y') where extra > 12 -- trailer"

func TestRoundTripFields(t *testing.T) {
	for _, test := range []struct{ kind, field, value, before, after string }{
		{"filter", "condition", "amount > 40", "> 10", "> 40"},
		{"read_files", "folder", "new folder", `r'landing\orders'`, "'new folder'"},
		{"read_files", "max_files", "42", "=> 7", "=> 42"},
		{"aggregate", "aggregates", "sum(extra) AS total", "sum(amount)", "sum(extra)"},
		{"with_column", "expression", "amount * 7", "amount * 2", "amount * 7"},
		{"select", "columns", "country, extra", "country, amount FROM", "country, extra FROM"},
		{"streaming_table", "comment", " new 'comment' ", "'so;urce'", `' new \'comment\' '`},
	} {
		t.Run(test.kind+"."+test.field, func(t *testing.T) {
			doc, err := FromSQL("shop", imported)
			if err != nil {
				t.Fatal(err)
			}
			for _, node := range doc.Nodes {
				if node.Kind == test.kind {
					node.Fields[test.field] = test.value
					break
				}
			}
			generated, err := doc.Generate(Compact, nil)
			if err != nil {
				t.Fatal(err)
			}
			if want := strings.Replace(imported, test.before, test.after, 1); generated.Text() != want {
				t.Errorf("want %s\ngot %s", want, generated.Text())
			}
		})
	}
}

func TestRoundTripProject(t *testing.T) {
	root := t.TempDir()
	project := Project{Root: root}
	if err := os.Mkdir(filepath.Join(root, "shop"), 0755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "shop", "shop.sql")
	if err := os.WriteFile(path, []byte(imported), 0644); err != nil {
		t.Fatal(err)
	}
	doc, base, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := project.Load("shop")
	if err != nil || !reflect.DeepEqual(second, doc) {
		t.Fatalf("unstable import %v", err)
	}
	doc.Nodes[0].Position.Left = 514
	saved, err := project.Save(doc, base)
	if err != nil || saved.SQL != imported {
		t.Fatalf("layout edit rewrote SQL %s %v", saved.SQL, err)
	}
	old := doc.Sinks()[0]
	doc.Lookup(old).Fields["name"] = "renamed"
	saved, err = project.Save(doc, saved.Revision)
	if err != nil {
		t.Fatal(err)
	}
	want := strings.ReplaceAll(strings.Replace(imported, "TABLE raw", "TABLE renamed", 1), "FROM raw", "FROM renamed")
	want = strings.Replace(want, "from raw", "from renamed", 1)
	if saved.SQL != want {
		t.Fatalf("rename got %s", saved.SQL)
	}
	again, _, err := project.Load("shop")
	if err != nil || !reflect.DeepEqual(doc.Nodes, again.Nodes) || !reflect.DeepEqual(doc.Edges, again.Edges) {
		t.Fatalf("identity or positions lost %v", err)
	}
}

func TestRoundTripExamples(t *testing.T) {
	supported := map[string]bool{
		"testdata/medallion/bronze.sql":                          true,
		"examples/sql-one-file/orders.sql":                       true,
		"examples/sql-many-files/bronze.sql":                     true,
		"examples/sql-medallion/bronze.sql":                      true,
		"examples/sql-many-pipelines/pipelines/audit/audit.sql":  true,
		"examples/run-serve/project/pipelines/ingest/orders.sql": true,
	}
	for _, root := range []string{"testdata", "examples"} {
		err := filepath.WalkDir(filepath.Join("../..", root), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() || filepath.Ext(path) != ".sql" {
				return nil
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			doc, err := FromSQL("demo", string(body))
			if err != nil {
				if !errors.Is(err, errUnsupportedShape) {
					t.Errorf("%s: %v", path, err)
				}
				if supported[strings.TrimPrefix(filepath.ToSlash(path), "../../")] {
					t.Errorf("lost support for %s: %v", path, err)
				}
				return nil
			}
			generated, err := doc.Generate(Compact, nil)
			if err != nil || generated.Text() != string(body) {
				t.Errorf("%s changed: %v", path, err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// A query whose steps would be ambiguous is kept as written in a SQL
// query step.
func TestImportKeepsAnAmbiguousQueryAsSQL(t *testing.T) {
	for _, query := range []string{
		"SELECT * FROM read_files('x', format => 'json', FORMAT => 'csv')",
		"SELECT * FROM read_files('x', format => type)",
		"SELECT * FROM read_files('x', format => 'json', maxFilesPerEpoch => '')",
		"SELECT * FROM read_files('x', format => 'json') AS events",
		"SELECT sum(amount), country FROM read_files('x', format => 'json') GROUP BY country",
		"SELECT sum(amount) FROM read_files('x', format => 'json') GROUP BY country",
		"SELECT country AS region, sum(amount) FROM read_files('x', format => 'json') GROUP BY country",
		"SELECT * FROM read_files('x', format => 'json') GROUP BY country",
	} {
		document := roundTrips(t, "CREATE MATERIALIZED VIEW orders AS "+query)
		if got := kindsOf(document); got != "sql materialized_view" {
			t.Errorf("%s: steps %s", query, got)
		}
	}
}

func TestSaveRefusesUnsupportedBase(t *testing.T) {
	root := t.TempDir()
	project := Project{Root: root}
	if err := os.Mkdir(filepath.Join(root, "shop"), 0755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "shop", "shop.sql")
	original := "CREATE MATERIALIZED VIEW orders AS SELECT 1 AS one; CREATE MATERIALIZED VIEW orders AS SELECT 2 AS two"
	if err := os.WriteFile(path, []byte(original), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := project.Save(demo("x"), revision([]byte(original), nil)); !errors.Is(err, errUnsupportedShape) {
		t.Fatalf("save: %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != original {
		t.Fatal("overwrote unsupported SQL")
	}
}

func TestRoundTripOptionalFields(t *testing.T) {
	const body = "-- header\nCREATE OR REFRESH STREAMING TABLE orders AS SELECT * FROM STREAM read_files('it''s', format => 'json') -- trail"
	doc, err := FromSQL("shop", body)
	if err != nil {
		t.Fatal(err)
	}
	doc.Nodes[0].Fields["max_files"] = "3"
	doc.Nodes[1].Fields["comment"] = "added"
	generated, err := doc.Generate(Compact, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := strings.Replace(strings.Replace(body, "orders AS", "orders COMMENT 'added' AS", 1), "'json')", "'json', maxFilesPerEpoch => 3)", 1)
	if generated.Text() != want {
		t.Fatalf("got %s", generated.Text())
	}
	again, err := FromSQL("shop", want)
	if err != nil {
		t.Fatal(err)
	}
	delete(again.Nodes[0].Fields, "max_files")
	delete(again.Nodes[1].Fields, "comment")
	generated, err = again.Generate(Compact, nil)
	if err != nil || generated.Text() != strings.Replace(body, "orders AS", "orders  AS", 1) {
		t.Fatalf("removing fields: %v %+v", err, generated)
	}
}

func TestProjectRetainsIDsAfterExternalEdit(t *testing.T) {
	project := Project{Root: t.TempDir()}
	doc := demo("landing")
	initial, err := project.Save(doc, "")
	if err != nil {
		t.Fatal(err)
	}
	external := strings.Replace(strings.Replace(initial.SQL, "500", "615", 1), "gold_by_country", "renamed", 1)
	if err := os.WriteFile(initial.Path, []byte(external), 0644); err != nil {
		t.Fatal(err)
	}
	loaded, base, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range doc.Nodes {
		if got := loaded.Lookup(node.NodeID); got == nil || got.Position != node.Position {
			t.Errorf("lost %s", node.NodeID)
		}
	}
	if loaded.Lookup("n_filt").Field("condition") != "amount > 615" || loaded.Lookup("n_sink").Field("name") != "renamed" {
		t.Fatal("stale layout fields replaced external edits")
	}
	saved, err := project.Save(loaded, base)
	if err != nil || saved.SQL != external {
		t.Fatalf("resaving: %v %s", err, saved.SQL)
	}
}

func TestRoundTripRefusesCommentLoss(t *testing.T) {
	doc, err := FromSQL("shop", imported)
	if err != nil {
		t.Fatal(err)
	}
	doc.Nodes[1].Fields["condition"] = "country = 'NO'"
	if _, err := doc.Generate(Compact, nil); err == nil || !strings.Contains(err.Error(), "comment") {
		t.Fatalf("expected explicit comment loss error, got %v", err)
	}
}

func TestOutputWithoutLayoutKeepsComments(t *testing.T) {
	const original = "-- keep this note\nCREATE MATERIALIZED VIEW kept AS SELECT * FROM read_files('input', format => 'json');"
	draft, err := FromSQL("shop", original)
	if err != nil {
		t.Fatal(err)
	}
	draft.original.statements[0].sink = "previous_layout_id"
	generated, err := draft.Generate(Compact, nil)
	if err != nil || generated.Text() != original {
		t.Fatalf("changed SQL after losing layout: %v, %v", generated, err)
	}
}

func TestDeletingOutputProtectsSQLComments(t *testing.T) {
	const kept = "CREATE MATERIALIZED VIEW kept AS SELECT * FROM read_files('input', format => 'json');"
	for _, test := range []struct {
		note   string
		inside string
		refuse bool
	}{
		{"-- important\n", "", true},
		{"", "/* decision */", true},
		{"", "", false},
	} {
		removed := test.note + "CREATE MATERIALIZED VIEW gone AS SELECT * " + test.inside + " FROM read_files('a--b', format => 'json');"
		original, err := FromSQL("shop", removed+kept)
		if err != nil {
			t.Fatal(err)
		}
		draft, err := FromSQL("shop", kept)
		if err != nil {
			t.Fatal(err)
		}
		draft.original = original.original
		result, err := draft.Generate(Compact, nil)
		if test.refuse {
			if err == nil || !strings.Contains(err.Error(), "comment") {
				t.Errorf("silently removed comments in %s: %v", removed, err)
			}
		} else if err != nil || result.Text() != kept {
			t.Errorf("plain deletion: %v, %v", result, err)
		}
	}
}

func TestRoundTripSharedStepsAndRepeatedFilters(t *testing.T) {
	doc := demo(landing(t))
	branch(doc, "second", "n_filt", "country = 'NO'")
	project := Project{Root: t.TempDir()}
	saved, err := project.Save(doc, "")
	if err != nil {
		t.Fatal(err)
	}
	loaded, _, err := project.Load("shop")
	if err != nil || !reflect.DeepEqual(doc.Nodes, loaded.Nodes) || !reflect.DeepEqual(doc.Edges, loaded.Edges) {
		t.Fatalf("lost shared steps: %v", err)
	}
	raw, err := FromSQL("shop", saved.SQL)
	if err != nil {
		t.Fatal(err)
	}
	filters := 0
	for _, node := range raw.Nodes {
		if node.Kind == "filter" {
			filters++
		}
	}
	if filters != 3 {
		t.Fatalf("lost separate filters: %s", saved.SQL)
	}
	result := Validate(t.Context(), loaded, Options{})
	if len(result.Problems) != 0 || result.SQL != saved.SQL {
		t.Fatalf("saved SQL differs: %+v", result)
	}
}
