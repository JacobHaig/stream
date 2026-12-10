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
	s := catalog.Open(lake)
	found, err := s.Scan(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(found) == 0 {
		t.Fatalf("no table in %s: is it a lake?", lake)
	}
	r := catalog.NewReader(lake, catalog.Options{})
	tree, err := r.Tree(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]catalog.TableView{}
	for _, c := range tree.Catalogs {
		for _, sc := range c.Schemas {
			for _, tb := range sc.Tables {
				listed[tb.Name] = tb
				t.Logf("%s.%s.%s  %-18s %-7s rows=%v bytes=%d versions=%d",
					tb.Catalog, tb.Schema, tb.Name, tb.Type, tb.Format,
					rowsOf(tb.Stats), tb.Stats.Bytes, tb.Stats.Versions)
			}
		}
	}
	for _, f := range found {
		tb, ok := listed[f.Name]
		if !ok {
			t.Errorf("the lake holds %s, the catalog does not list it", f.Name)
			continue
		}
		if tb.Error != "" {
			t.Errorf("%s: %s", f.Name, tb.Error)
			continue
		}
		if tb.Stats.Versions == 0 {
			t.Errorf("%s: no version", f.Name)
		}
		d, err := r.Table(t.Context(), tb.Ref())
		if err != nil {
			t.Errorf("%s: %v", f.Name, err)
			continue
		}
		if len(d.Columns) == 0 {
			t.Errorf("%s: no columns", f.Name)
		}
		if len(d.Versions) == 0 {
			t.Errorf("%s: no version history", f.Name)
		}
		t.Logf("  %s: %s", f.Name, strings.Join(colTypes(d.Columns), ", "))
	}
}

func rowsOf(s catalog.Stats) string {
	if s.Rows == nil {
		return "?"
	}
	return strconv.FormatInt(*s.Rows, 10)
}

func colTypes(cols []catalog.Column) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name + " " + c.Type
	}
	return out
}
