package deltamirror

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/proto/parquet"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// delta-rs, DuckDB's delta extension and pyarrow all read this mirror in
// the prototype run recorded in
// plans/development/2026-12-10-table-format.md. These tests hold the
// behaviour those readers depend on, without needing them installed.

var schema = row.MustSchema(
	row.Column{Name: "id", Kind: row.KindInt},
	row.Column{Name: "name", Kind: row.KindString},
)

func mkRow(rowID int64, name string) row.Row {
	return row.Make(row.Int(rowID), row.String(name))
}

// newTable writes one epoch and returns the table location.
func newTable(t *testing.T, changes zset.Batch[row.Row]) string {
	t.Helper()
	loc := filepath.Join(t.TempDir(), "tbl")
	writer, err := table.OpenWriter(t.Context(), loc, table.WriterID{Pipeline: "p", Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := writer.CommitRows(t.Context(), 1, schema, changes); err != nil {
		t.Fatal(err)
	}
	return loc
}

func commit(t *testing.T, loc string, epoch uint64, changes zset.Batch[row.Row]) {
	t.Helper()
	writer, err := table.OpenWriter(t.Context(), loc, table.WriterID{Pipeline: "p", Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := writer.CommitRows(t.Context(), epoch, schema, changes); err != nil {
		t.Fatal(err)
	}
}

func TestWeightsModeKeepsOneRowPerDistinctRow(t *testing.T) {
	loc := newTable(t, zset.Batch[row.Row]{
		{Row: mkRow(1, "a"), Weight: 1},
		{Row: mkRow(2, "b"), Weight: 3},
	})
	dir := filepath.Join(t.TempDir(), "mirror")
	stats, err := Mirror(t.Context(), loc, dir, Weights, parquet.None)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Rows != 2 {
		t.Errorf("wrote %d rows, want one per distinct row (2)", stats.Rows)
	}
	if stats.Weight != 4 {
		t.Errorf("total weight is %d, want 4", stats.Weight)
	}
}

func TestExplodeModeRepeatsARowItsWeightTimes(t *testing.T) {
	loc := newTable(t, zset.Batch[row.Row]{
		{Row: mkRow(1, "a"), Weight: 1},
		{Row: mkRow(2, "b"), Weight: 3},
	})
	dir := filepath.Join(t.TempDir(), "mirror")
	stats, err := Mirror(t.Context(), loc, dir, Explode, parquet.None)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Rows != 4 || stats.Weight != 4 {
		t.Errorf("wrote %d rows of total weight %d, want 4 and 4", stats.Rows, stats.Weight)
	}
}

func TestRetractedRowsAreGone(t *testing.T) {
	loc := newTable(t, zset.Batch[row.Row]{
		{Row: mkRow(1, "stays"), Weight: 1},
		{Row: mkRow(2, "goes"), Weight: 1},
	})
	commit(t, loc, 2, zset.Batch[row.Row]{{Row: mkRow(2, "goes"), Weight: -1}})

	dir := filepath.Join(t.TempDir(), "mirror")
	stats, err := Mirror(t.Context(), loc, dir, Explode, parquet.None)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Rows != 1 {
		t.Errorf("wrote %d rows, want 1: the retracted row should be gone", stats.Rows)
	}
}

func TestMirroringTheSameVersionTwiceDoesNothing(t *testing.T) {
	loc := newTable(t, zset.Batch[row.Row]{{Row: mkRow(1, "a"), Weight: 1}})
	dir := filepath.Join(t.TempDir(), "mirror")
	first, err := Mirror(t.Context(), loc, dir, Weights, parquet.None)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Mirror(t.Context(), loc, dir, Weights, parquet.None)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Skipped {
		t.Error("the second run wrote a commit; the Delta txn action should have stopped it")
	}
	if second.DeltaVersion != first.DeltaVersion {
		t.Errorf("the second run moved to version %d from %d", second.DeltaVersion, first.DeltaVersion)
	}
	if count := len(logEntries(t, dir)); count != 1 {
		t.Errorf("the log has %d entries, want 1", count)
	}
}

func TestANewTableVersionAddsADeltaVersionThatReplacesTheFile(t *testing.T) {
	loc := newTable(t, zset.Batch[row.Row]{{Row: mkRow(1, "a"), Weight: 1}})
	dir := filepath.Join(t.TempDir(), "mirror")
	if _, err := Mirror(t.Context(), loc, dir, Weights, parquet.None); err != nil {
		t.Fatal(err)
	}
	commit(t, loc, 2, zset.Batch[row.Row]{{Row: mkRow(2, "b"), Weight: 1}})
	stats, err := Mirror(t.Context(), loc, dir, Weights, parquet.None)
	if err != nil {
		t.Fatal(err)
	}
	if stats.DeltaVersion != 1 || stats.Rows != 2 {
		t.Fatalf("delta version %d with %d rows, want version 1 with 2 rows", stats.DeltaVersion, stats.Rows)
	}

	// Version 1 must remove the file version 0 added, or a reader that
	// replays the log sees both and double counts.
	version0, version1 := parseActions(t, dir, 0), parseActions(t, dir, 1)
	if len(version0.adds) != 1 || len(version1.adds) != 1 {
		t.Fatalf("adds: %v and %v", version0.adds, version1.adds)
	}
	if len(version1.removes) != 1 || version1.removes[0] != version0.adds[0] {
		t.Errorf("version 1 removes %v, want the file version 0 added (%v)", version1.removes, version0.adds)
	}
	if version1.txn != 2 {
		t.Errorf("the txn action names table version %d, want 2", version1.txn)
	}
}

func TestTheLogStartsWithProtocolAndMetaData(t *testing.T) {
	loc := newTable(t, zset.Batch[row.Row]{{Row: mkRow(1, "a"), Weight: 1}})
	dir := filepath.Join(t.TempDir(), "mirror")
	if _, err := Mirror(t.Context(), loc, dir, Weights, parquet.None); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(readLog(t, dir, 0)), "\n")
	if len(lines) < 2 {
		t.Fatalf("the log entry has %d lines", len(lines))
	}
	if !strings.HasPrefix(lines[0], `{"protocol"`) {
		t.Errorf("the first action is %s, want protocol", lines[0])
	}
	if !strings.HasPrefix(lines[1], `{"metaData"`) {
		t.Errorf("the second action is %s, want metaData", lines[1])
	}
	// The weight column has to reach the Delta schema, or a reader cannot
	// sum it.
	if !strings.Contains(lines[1], WeightColumn) {
		t.Errorf("metaData does not name %s", WeightColumn)
	}
}

func logEntries(t *testing.T, dir string) []string {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, "_delta_log", "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func readLog(t *testing.T, dir string, version int64) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(logKey(version))))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

type actions struct {
	adds    []string
	removes []string
	txn     int64
}

func parseActions(t *testing.T, dir string, version int64) actions {
	t.Helper()
	var found actions
	for line := range strings.Lines(readLog(t, dir, version)) {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var one struct {
			Add    *struct{ Path string }   `json:"add"`
			Remove *struct{ Path string }   `json:"remove"`
			Txn    *struct{ Version int64 } `json:"txn"`
		}
		if err := json.Unmarshal([]byte(line), &one); err != nil {
			t.Fatal(err)
		}
		switch {
		case one.Add != nil:
			found.adds = append(found.adds, one.Add.Path)
		case one.Remove != nil:
			found.removes = append(found.removes, one.Remove.Path)
		case one.Txn != nil:
			found.txn = one.Txn.Version
		}
	}
	return found
}
