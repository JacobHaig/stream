package catalog_test

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/catalog"
)

// TestLake checks a lake that was written by something else: every table
// it holds is in the catalog, with its columns and its size. Point it at
// the lake of a demo or of a real project:
//
//	STREAM_LAKE=./_scratch/shop/_lake go test ./internal/catalog -run TestLake -v
//
// It is the check behind "today's tables appear with no user action": the
// lake is not prepared for it in any way.
func TestLake(t *testing.T) {
	lake := os.Getenv("STREAM_LAKE")
	if lake == "" {
		t.Skip("set STREAM_LAKE to the lake to check")
	}
	store := catalog.Open(lake)
	found, err := store.Scan(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(found) == 0 {
		t.Fatalf("no table in %s: is it a lake?", lake)
	}
	reader := catalog.NewReader(lake, catalog.Options{})
	tree, err := reader.Tree(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]catalog.TableView{}
	for _, catalogView := range tree.Catalogs {
		for _, schemaView := range catalogView.Schemas {
			for _, tableView := range schemaView.Tables {
				listed[tableView.Name] = tableView
				t.Logf("%s.%s.%s  %-18s %-7s rows=%v bytes=%d versions=%d",
					tableView.Catalog, tableView.Schema, tableView.Name, tableView.Type, tableView.Format,
					rowsOf(tableView.Stats), tableView.Stats.Bytes, tableView.Stats.Versions)
			}
		}
	}
	for _, foundTable := range found {
		tableView, ok := listed[foundTable.Name]
		if !ok {
			t.Errorf("the lake holds %s, the catalog does not list it", foundTable.Name)
			continue
		}
		if tableView.Error != "" {
			t.Errorf("%s: %s", foundTable.Name, tableView.Error)
			continue
		}
		if tableView.Stats.Versions == 0 {
			t.Errorf("%s: no version", foundTable.Name)
		}
		details, err := reader.Table(t.Context(), tableView.Ref())
		if err != nil {
			t.Errorf("%s: %v", foundTable.Name, err)
			continue
		}
		if len(details.Columns) == 0 {
			t.Errorf("%s: no columns", foundTable.Name)
		}
		if len(details.Versions) == 0 {
			t.Errorf("%s: no version history", foundTable.Name)
		}
		t.Logf("  %s: %s", foundTable.Name, strings.Join(colTypes(details.Columns), ", "))
	}
}

func rowsOf(stats catalog.Stats) string {
	if stats.Rows == nil {
		return "?"
	}
	return strconv.FormatInt(*stats.Rows, 10)
}

func colTypes(cols []catalog.Column) []string {
	out := make([]string, len(cols))
	for i, column := range cols {
		out[i] = column.Name + " " + column.Type
	}
	return out
}
