package delta

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
)

// order is the row of the tables the tests write.
type order struct {
	OrderID  int64   `parquet:"order_id"`
	Customer *string `parquet:"customer,optional"`
	Amount   float64 `parquet:"amount"`
}

const orderFields = `{"name":"order_id","type":"long","nullable":true,"metadata":{}},` +
	`{"name":"customer","type":"string","nullable":true,"metadata":{}},` +
	`{"name":"amount","type":"double","nullable":true,"metadata":{}}`

func (line order) row() row.Row {
	customer := row.Null()
	if line.Customer != nil {
		customer = row.String(*line.Customer)
	}
	return row.Make(row.Int(line.OrderID), customer, row.Float(line.Amount))
}

func orders(first, count int) []order {
	lines := make([]order, count)
	for index := range lines {
		number := first + index
		lines[index] = order{OrderID: int64(number), Amount: float64(number) / 4}
		if number%3 != 0 {
			name := fmt.Sprintf("customer-%d", number%7)
			lines[index].Customer = &name
		}
	}
	return lines
}

// fixture is a Delta table a test writes, one commit at a time.
type fixture struct {
	test     *testing.T
	location string
	bucket   storage.Bucket
	version  int
	sizes    map[string]int
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	return fixtureAt(t, t.TempDir(), storage.Open)
}

func fixtureAt(t *testing.T, location string, open storage.Opener) *fixture {
	t.Helper()
	bucket, err := open(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{test: t, location: location, bucket: bucket, sizes: map[string]int{}}
}

func (table *fixture) source() plan.Source {
	table.test.Helper()
	src, err := New("orders", table.location, nil)
	if err != nil {
		table.test.Fatal(err)
	}
	return src
}

func (table *fixture) put(key string, content []byte) {
	table.test.Helper()
	if err := table.bucket.Put(table.test.Context(), key, bytes.NewReader(content)); err != nil {
		table.test.Fatal(err)
	}
	table.sizes[key] = len(content)
}

// commit writes the next log entry.
func (table *fixture) commit(actions ...string) {
	table.test.Helper()
	table.put(commitKey(int64(table.version)), []byte(strings.Join(actions, "\n")+"\n"))
	table.version++
}

// create writes version 0 of a table of orders.
func (table *fixture) create(actions ...string) {
	table.test.Helper()
	table.commit(append([]string{protocol(1), metadata("table-1", orderFields)}, actions...)...)
}

func protocol(reader int) string {
	return fmt.Sprintf(`{"protocol":{"minReaderVersion":%d,"minWriterVersion":2}}`, reader)
}

func metadata(tableID, fields string, partitions ...string) string {
	return metadataWith(tableID, fields, map[string]string{}, partitions...)
}

func metadataWith(tableID, fields string, configuration map[string]string, partitions ...string) string {
	if partitions == nil {
		partitions = []string{}
	}
	text, err := json.Marshal(map[string]any{"metaData": map[string]any{
		"id": tableID, "format": map[string]any{"provider": "parquet", "options": map[string]any{}},
		"schemaString":     `{"type":"struct","fields":[` + fields + `]}`,
		"partitionColumns": partitions, "configuration": configuration, "createdTime": 1,
	}})
	if err != nil {
		panic(err)
	}
	return string(text)
}

// write stores rows as a Parquet file and returns the action that adds it.
func write[T any](table *fixture, key string, lines []T, options ...parquet.WriterOption) string {
	table.test.Helper()
	var content bytes.Buffer
	if err := parquet.Write(&content, lines, options...); err != nil {
		table.test.Fatal(err)
	}
	table.put(key, content.Bytes())
	return table.add(key, true)
}

func (table *fixture) add(key string, changes bool) string {
	return fmt.Sprintf(`{"add":{"path":%q,"partitionValues":{},"size":%d,"modificationTime":1,"dataChange":%t}}`,
		key, table.sizes[key], changes)
}

func remove(key string, changes bool) string {
	return fmt.Sprintf(`{"remove":{"path":%q,"deletionTimestamp":1,"dataChange":%t}}`, key, changes)
}

// position is the offset of a version of the table.
func position(version int) []byte {
	if version < 0 {
		return nil
	}
	return fmt.Appendf(nil, `{"table":"table-1","version":%d}`, version)
}

// contents adds up a batch, by row.
func contents(batch plan.Batch) map[row.Row]int64 {
	total := map[row.Row]int64{}
	for _, change := range batch.Rows {
		total[change.Row] += change.Weight
	}
	maps.DeleteFunc(total, func(_ row.Row, weight int64) bool { return weight == 0 })
	return total
}

func mustRead(t *testing.T, src plan.Source, from, upto []byte) plan.Batch {
	t.Helper()
	batch, err := src.Read(t.Context(), from, upto)
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

func mustLatest(t *testing.T, src plan.Source, from []byte) []byte {
	t.Helper()
	latest, err := src.Latest(t.Context(), from)
	if err != nil {
		t.Fatal(err)
	}
	return latest
}

// text shows the rows of a batch, sorted, for a short comparison.
func text(batch plan.Batch) string {
	var lines []string
	for line, weight := range contents(batch) {
		lines = append(lines, fmt.Sprintf("%+d%v", weight, line))
	}
	slices.Sort(lines)
	return strings.Join(lines, " ")
}
