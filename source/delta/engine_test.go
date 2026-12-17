package delta_test

import (
	"bytes"
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/delta"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

type sale struct {
	SaleID int64  `parquet:"sale_id"`
	Region string `parquet:"region"`
}

func sales(first, count int) []sale {
	lines := make([]sale, count)
	for index := range lines {
		lines[index] = sale{int64(first + index), fmt.Sprintf("region-%d", (first+index)%3)}
	}
	return lines
}

const salesHeader = `{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"sales","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[` +
	`{\"name\":\"sale_id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"region\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}",` +
	`"partitionColumns":[],"configuration":{}}}`

// salesLake is a Delta table and a pipeline that reads it.
type salesLake struct {
	test    *testing.T
	folder  string
	bucket  storage.Bucket
	version int
}

func newSalesLake(t *testing.T) *salesLake {
	folder := t.TempDir()
	bucket, err := storage.Open(t.Context(), filepath.Join(folder, "delta"))
	if err != nil {
		t.Fatal(err)
	}
	return &salesLake{test: t, folder: folder, bucket: bucket}
}

func (lake *salesLake) put(key string, content []byte) {
	lake.test.Helper()
	if err := lake.bucket.Put(lake.test.Context(), key, bytes.NewReader(content)); err != nil {
		lake.test.Fatal(err)
	}
}

func (lake *salesLake) commit(actions ...string) {
	lake.test.Helper()
	lake.put(fmt.Sprintf("_delta_log/%020d.json", lake.version), []byte(strings.Join(actions, "\n")))
	lake.version++
}

func (lake *salesLake) add(key string, lines []sale, changes bool) string {
	lake.test.Helper()
	var content bytes.Buffer
	if err := parquet.Write(&content, lines); err != nil {
		lake.test.Fatal(err)
	}
	lake.put(key, content.Bytes())
	return fmt.Sprintf(`{"add":{"path":%q,"partitionValues":{},"size":%d,"dataChange":%t}}`, key, content.Len(), changes)
}

func (lake *salesLake) drop(key string, changes bool) string {
	return fmt.Sprintf(`{"remove":{"path":%q,"dataChange":%t}}`, key, changes)
}

func (lake *salesLake) pipeline(kind plan.TableKind) *plan.Pipeline {
	lake.test.Helper()
	src, err := delta.New("sales", filepath.Join(lake.folder, "delta"), nil)
	if err != nil {
		lake.test.Fatal(err)
	}
	return &plan.Pipeline{Name: "report", Storage: filepath.Join(lake.folder, "tables"), Tables: []*plan.Table{
		{Name: "copied", Kind: kind, Query: plan.Scan{Source: src}},
		{Name: "totals", Kind: plan.MaterializedView, Query: plan.Aggregate{
			Input: plan.Scan{Table: "copied"},
			Keys:  []plan.Item{{Expr: plan.Col{Name: "region"}}},
			Aggs:  []plan.Agg{{Func: plan.AggCount, Name: "sales"}},
		}},
	}}
}

// run runs the pipeline once, as a new process would, and returns the last
// epoch of the copy and the rows of both tables.
func (lake *salesLake) run(options ...engine.Option) (version int64, copied map[string]int64, totals string) {
	lake.test.Helper()
	options = append(options, engine.Checkpoints(filepath.Join(lake.folder, "checkpoints")))
	runner := engine.New(options...)
	if err := runner.Add(engine.FromPlan(lake.pipeline(plan.MaterializedView)), engine.Triggered()); err != nil {
		lake.test.Fatal(err)
	}
	if err := runner.Run(lake.test.Context()); err != nil {
		lake.test.Fatal(err)
	}
	read := func(name string) (int64, map[string]int64) {
		snapshot, err := table.Read(lake.test.Context(), filepath.Join(lake.folder, "tables", name))
		if err != nil {
			lake.test.Fatal(err)
		}
		rows := map[string]int64{}
		for _, change := range snapshot.Rows {
			rows[change.Row.String()] += change.Weight
		}
		return snapshot.Version, rows
	}
	version, copied = read("copied")
	_, counts := read("totals")
	return version, copied, fmt.Sprint(counts)
}

func rowsOf(batches ...[]sale) map[string]int64 {
	rows := map[string]int64{}
	for _, batch := range batches {
		for _, line := range batch {
			rows[fmt.Sprintf("(%d, %s)", line.SaleID, line.Region)]++
		}
	}
	return rows
}

func TestPipelineFollowsTheTableAcrossRestarts(t *testing.T) {
	lake := newSalesLake(t)
	lake.commit(salesHeader, lake.add("a.parquet", sales(1, 6), true))
	_, copied, totals := lake.run()
	if want := rowsOf(sales(1, 6)); !maps.Equal(copied, want) || totals != "map[(region-0, 2):1 (region-1, 2):1 (region-2, 2):1]" {
		t.Fatal(copied, totals)
	}
	// Appended, rewritten without two of its rows, while nothing ran.
	lake.commit(lake.add("b.parquet", sales(7, 1), true))
	lake.commit(lake.drop("a.parquet", true), lake.add("c.parquet", sales(3, 4), true))
	version, copied, totals := lake.run()
	if want := rowsOf(sales(3, 5)); !maps.Equal(copied, want) || totals != "map[(region-0, 2):1 (region-1, 2):1 (region-2, 1):1]" {
		t.Fatal(copied, totals)
	}
	// Compacted: the pipeline has nothing to do, and later changes still fit.
	lake.commit(lake.drop("b.parquet", false), lake.drop("c.parquet", false), lake.add("d.parquet", sales(3, 5), false))
	if after, _, _ := lake.run(); after != version {
		t.Fatalf("a compaction wrote version %d after %d", after, version)
	}
	lake.commit(lake.drop("d.parquet", true), lake.add("e.parquet", sales(4, 1), true))
	if _, copied, totals = lake.run(); !maps.Equal(copied, rowsOf(sales(4, 1))) || totals != "map[(region-1, 1):1]" {
		t.Fatal(copied, totals)
	}
}

// The first read of a table too large for the engine's memory arrives in
// pieces, and gives the same tables.
func TestPipelineReadsALargeTableInPieces(t *testing.T) {
	lake := newSalesLake(t)
	lake.commit(salesHeader, lake.add("a.parquet", sales(1, 90000), true), lake.add("b.parquet", sales(90001, 90000), true))
	_, copied, totals := lake.run(engine.MemoryLimit(48 << 20))
	if !maps.Equal(copied, rowsOf(sales(1, 180000))) || totals != "map[(region-0, 60000):1 (region-1, 60000):1 (region-2, 60000):1]" {
		t.Fatal(len(copied), totals)
	}
}

func TestStreamingTableIsRefused(t *testing.T) {
	lake := newSalesLake(t)
	lake.commit(salesHeader, lake.add("a.parquet", sales(1, 1), true))
	_, err := plan.Compile(t.Context(), lake.pipeline(plan.StreamingTable))
	if err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatal(err)
	}
}

func TestPreview(t *testing.T) {
	lake := newSalesLake(t)
	lake.commit(salesHeader, lake.add("a.parquet", sales(1, 50), true))
	report, err := inspect.Preview(t.Context(), lake.pipeline(plan.MaterializedView), inspect.Options{Budget: inspect.Budget{Rows: 7}})
	if err != nil {
		t.Fatal(err)
	}
	if read := report.Sources[0]; read.Error != "" || read.Rows != 7 || !read.Truncated || read.Files != 1 || read.Spans[0].Name != "a.parquet" {
		t.Fatalf("%+v", read)
	}
}

// Pointed at another table, the pipeline must not go on from its offset
// in the first one.
func TestPipelineNoticesAnotherLocation(t *testing.T) {
	lake := newSalesLake(t)
	lake.commit(salesHeader, lake.add("a.parquet", sales(1, 3), true))
	lake.run()
	other := newSalesLake(t)
	other.commit(strings.Replace(salesHeader, `"id":"sales"`, `"id":"other"`, 1), other.add("a.parquet", sales(50, 1), true))
	fingerprint := func(lake *salesLake) string {
		compiled, err := plan.Compile(t.Context(), lake.pipeline(plan.MaterializedView))
		if err != nil {
			t.Fatal(err)
		}
		return compiled.Tables()[0].Fingerprint
	}
	if fingerprint(lake) == fingerprint(other) || fingerprint(lake) != fingerprint(lake) {
		t.Fatal("the location is not part of the table's definition")
	}
	moved := other.pipeline(plan.MaterializedView)
	moved.Storage = filepath.Join(lake.folder, "tables")
	runner := engine.New(engine.Checkpoints(filepath.Join(lake.folder, "checkpoints")), engine.Retries(0))
	if err := runner.Add(engine.FromPlan(moved), engine.Triggered()); err != nil {
		t.Fatal(err)
	}
	if err := runner.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "full refresh") {
		t.Fatal(err)
	}
}
