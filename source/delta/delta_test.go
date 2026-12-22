package delta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/uhstray-io/stream/internal/nodemem"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3/s3test"
)

// Any range of versions must give exactly the difference between the two
// versions' rows, whatever the commits did, and whether the source has just
// started or has been following the table.
func TestRangesMatchTheTableAtBothEnds(t *testing.T) {
	for seed := range uint64(6) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 1))
			table := newFixture(t)
			live := map[string][]order{}
			versions := []map[row.Row]int64{}
			record := func() {
				total := map[row.Row]int64{}
				for _, lines := range live {
					for _, line := range lines {
						total[line.row()]++
					}
				}
				versions = append(versions, total)
			}
			number := 0
			fresh := func(lines []order) string {
				number++
				key := fmt.Sprintf("part-%05d-%d.parquet", random.IntN(90000), number)
				live[key] = lines
				return write(table, key, lines)
			}
			pick := func() string {
				keys := slices.Sorted(maps.Keys(live))
				return keys[random.IntN(len(keys))]
			}
			table.create()
			record()
			following := table.source()
			var followed []byte
			total := map[row.Row]int64{}
			for step := range 24 {
				switch action := random.IntN(5); {
				case action <= 1 || len(live) == 0: // append, with rows that repeat
					table.commit(fresh(orders(random.IntN(40), 1+random.IntN(30))), fresh(orders(step, 2)))
				case action == 2: // delete a file
					key := pick()
					delete(live, key)
					table.commit(remove(key, true))
				case action == 3: // rewrite a file without some of its rows
					key := pick()
					kept := live[key][random.IntN(len(live[key])):]
					delete(live, key)
					table.commit(fresh(kept), remove(key, true))
				default: // compact every file into one
					var all []order
					actions := []string{}
					for _, key := range slices.Sorted(maps.Keys(live)) {
						all = append(all, live[key]...)
						actions = append(actions, remove(key, false))
						delete(live, key)
					}
					added := fresh(all)
					table.commit(append(actions, strings.Replace(added, `"dataChange":true`, `"dataChange":false`, 1))...)
				}
				record()
				latest := mustLatest(t, following, followed)
				for line, weight := range contents(mustRead(t, following, followed, latest)) {
					total[line] += weight
				}
				maps.DeleteFunc(total, func(_ row.Row, weight int64) bool { return weight == 0 })
				if followed = latest; !maps.Equal(total, versions[len(versions)-1]) {
					t.Fatalf("step %d: the changes do not add up to the table", step)
				}
			}
			for range 40 {
				from := random.IntN(len(versions)+1) - 1
				upto := max(from, 0) + random.IntN(len(versions)-max(from, 0))
				want := maps.Clone(versions[upto])
				if from >= 0 {
					for line, weight := range versions[from] {
						want[line] -= weight
					}
				}
				maps.DeleteFunc(want, func(_ row.Row, weight int64) bool { return weight == 0 })
				for _, src := range []plan.Source{following, table.source()} {
					if got := contents(mustRead(t, src, position(from), position(upto))); !maps.Equal(got, want) {
						t.Fatalf("range (%d, %d]: got %d rows, want %d", from, upto, len(got), len(want))
					}
				}
			}
			again := mustRead(t, table.source(), nil, position(len(versions)-1))
			if once := mustRead(t, following, nil, position(len(versions)-1)); !slices.Equal(once.Rows, again.Rows) {
				t.Fatal("reading a range twice gives the rows in another order")
			}
		})
	}
}

func TestLatestSkipsCommitsThatChangeNoRows(t *testing.T) {
	table := newFixture(t)
	table.create()
	src := table.source()
	if latest := mustLatest(t, src, nil); latest != nil {
		t.Fatalf("an empty table has something to read: %s", latest)
	}
	table.commit(write(table, "a.parquet", orders(1, 2)))
	first := mustLatest(t, src, nil)
	table.commit(`{"commitInfo":{"operation":"SET TBLPROPERTIES"}}`, `{"txn":{"appId":"a","version":1}}`, `{"somethingNew":{}}`)
	write(table, "b.parquet", orders(1, 2))
	table.commit(remove("a.parquet", false), table.add("b.parquet", false))
	if latest := mustLatest(t, src, first); string(latest) != string(first) {
		t.Fatalf("latest %s, want %s", latest, first)
	}
	if got := contents(mustRead(t, src, nil, position(3))); len(got) != 2 {
		t.Fatal(got)
	}
	// VACUUM removes the compacted file, which no later range needs.
	if err := table.bucket.Delete(t.Context(), "a.parquet"); err != nil {
		t.Fatal(err)
	}
	table.commit(remove("b.parquet", true), write(table, "c.parquet", orders(2, 2)))
	if got := text(mustRead(t, src, first, mustLatest(t, src, first))); got != "+1(3, NULL, 0.75) -1(1, customer-1, 0.25)" {
		t.Fatal(got)
	}
}

// A file that came and went inside a range is not needed to read it, so the
// range still reads after VACUUM has removed the file.
func TestRangeSkipsFilesThatCameAndWent(t *testing.T) {
	table := newFixture(t)
	table.create(write(table, "a.parquet", orders(1, 1)))
	table.commit(write(table, "b.parquet", orders(2, 1)))
	table.commit(remove("b.parquet", true), write(table, "c.parquet", orders(3, 1)))
	if err := table.bucket.Delete(t.Context(), "b.parquet"); err != nil {
		t.Fatal(err)
	}
	if got := text(mustRead(t, table.source(), position(0), position(2))); got != "+1(3, NULL, 0.75)" {
		t.Fatal(got)
	}
	if _, err := table.source().Read(t.Context(), position(1), position(2)); err == nil || !strings.Contains(err.Error(), "VACUUM") {
		t.Fatal(err)
	}
}

func TestSchemaFollowsAddedColumns(t *testing.T) {
	table := newFixture(t)
	table.create(write(table, "a.parquet", orders(1, 1)))
	src := table.source()
	first := mustLatest(t, src, nil)
	type noted struct {
		Note string `parquet:"note"`
		order
	}
	note := `{"name":"note","type":"string","nullable":true,"metadata":{}},`
	table.commit(metadata("table-1", note+orderFields), write(table, "b.parquet", []noted{{"new", orders(2, 1)[0]}}))
	second := mustLatest(t, src, first)
	batch := mustRead(t, src, first, second)
	if got := batch.Schema.String(); got != "order_id int, customer string, amount float, note string" {
		t.Fatal("a new column moved the others: ", got)
	}
	if got := text(batch); got != "+1(2, customer-2, 0.5, new)" {
		t.Fatal(got)
	}
	changes, err := src.(*source).SchemaChanges(t.Context(), first, second)
	if err != nil || row.MaxImpact(changes) != row.ImpactAppend {
		t.Fatal(changes, err)
	}
	if schema, err := src.(*source).SchemaAt(t.Context(), first); err != nil || schema.Len() != 3 {
		t.Fatal(schema, err)
	}
	// A dropped column cannot be followed, and must say so.
	table.commit(metadata("table-1", orderFields), remove("a.parquet", true), remove("b.parquet", true),
		write(table, "c.parquet", orders(3, 1)))
	third := mustLatest(t, src, second)
	if changes, err = src.(*source).SchemaChanges(t.Context(), second, third); err != nil || row.MaxImpact(changes) != row.ImpactBreaking {
		t.Fatal(changes, err)
	}
	if got := text(mustRead(t, src, nil, third)); got != "+1(3, NULL, 0.75)" {
		t.Fatal(got)
	}
}

func TestPartitionValues(t *testing.T) {
	field := func(name, kind string) string {
		return fmt.Sprintf(`{"name":%q,"type":%q,"nullable":true,"metadata":{}}`, name, kind)
	}
	table := newFixture(t)
	names := []string{"region", "day", "hour", "stock", "open", "rate", "price"}
	types := []string{"string", "date", "timestamp", "integer", "boolean", "double", "decimal(10,2)"}
	fields := orderFields
	for index, name := range names {
		fields += "," + field(name, types[index])
	}
	// The path is a URI, so the folder named "a b%3A" is written escaped.
	write(table, "region=a b%3A/one.parquet", orders(1, 1))
	write(table, "two.parquet", orders(2, 1))
	add := func(path, key, values string) string {
		return fmt.Sprintf(`{"add":{"path":%q,"partitionValues":{%s},"size":%d,"dataChange":true}}`, path, values, table.sizes[key])
	}
	table.commit(protocol(2), metadata("table-1", fields, names...),
		add("region=a%20b%253A/one.parquet", "region=a b%3A/one.parquet",
			`"region":"a b:","day":"1969-12-31","hour":"2024-02-29 23:59:59.5","stock":"-7","open":"true","rate":"2.5","price":"-12.5"`),
		add("two.parquet", "two.parquet", `"region":"","day":null,"hour":"2024-02-29T23:00:00Z","stock":null,"open":"false","rate":null,"price":"99999999.99"`))
	got := text(mustRead(t, table.source(), nil, position(0)))
	want := "+1(1, customer-1, 0.25, a b:, 1969-12-31, 2024-02-29T23:59:59.5Z, -7, true, 2.5, -12.50) " +
		"+1(2, customer-2, 0.5, NULL, NULL, 2024-02-29T23:00:00Z, NULL, false, NULL, 99999999.99)"
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// readOtherWriter commits one file of testdata as version 0 of a table with
// these columns, each written "name type", and reads it.
func (table *fixture) readOtherWriter(name string, columns ...string) plan.Batch {
	table.test.Helper()
	content, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		table.test.Fatal(err)
	}
	table.put(name, content)
	var fields []string
	for _, column := range columns {
		name, kind, _ := strings.Cut(column, " ")
		fields = append(fields, fmt.Sprintf(`{"name":%q,"type":%q,"nullable":true,"metadata":{}}`, name, kind))
	}
	table.version = 0
	table.commit(protocol(1), metadata("table-1", strings.Join(fields, ",")), table.add(name, true))
	batch := mustRead(table.test, table.source(), nil, position(0))
	if len(batch.Rows) != 1500 {
		table.test.Fatal(len(batch.Rows))
	}
	return batch
}

// The files in testdata were written by Arrow's C++ writer, not by the
// library that reads them here. testdata/make.py says how.
func TestReadsAnotherWritersFile(t *testing.T) {
	table := newFixture(t)
	read := table.readOtherWriter
	batch := read("pyarrow.parquet", "flag boolean", "tiny byte", "small short", "whole integer", "big long", "single float",
		"precise double", "label string", "raw binary", "day date", "at timestamp", "at_nanos timestamp", "added_later string")
	for index, want := range map[int]string{
		0: "(true, -128, -32768, -2147483648, -9223372036854775808, 0.5, 0.1, é0, 0x00ff, 1969-12-31, 1969-12-31T23:59:59.999999Z, 1969-12-31T23:59:59.999999Z)",
		1: "()", // every third row is NULL throughout
		2: "(true, 2, 2, 2, 2, 2.5, 0.30000000000000004, é2, 0x02ff, 1970-01-03, 1970-01-01T00:00:02.000002Z, 1970-01-01T00:00:02.000002Z)",
	} {
		if got := batch.Rows[index].Row.String(); got != want {
			t.Errorf("row %d\ngot  %s\nwant %s", index, got, want)
		}
	}
	old := read("pyarrow-int96.parquet", "big long", "at timestamp")
	for index, change := range batch.Rows {
		if want := row.Make(change.Row.Get(4), change.Row.Get(10)); old.Rows[index].Row != want {
			t.Fatalf("row %d: INT96 gives %v, want %v", index, old.Rows[index].Row, want)
		}
		if number := int64(index); index%3 == 2 && change.Row.Get(4) != row.Int(number) {
			t.Fatalf("row %d holds %v", index, change.Row)
		}
	}
}

// Spark and Delta store a decimal of up to 18 digits as an integer, and
// Arrow stores every decimal as fixed-length bytes. Both read to the same
// exact values, 38 digits included.
func TestReadsAnotherWritersDecimals(t *testing.T) {
	table := newFixture(t)
	columns := []string{"price decimal(9,2)", "ledger decimal(18,4)", "huge decimal(38,10)"}
	integers := table.readOtherWriter("pyarrow-decimal-integers.parquet", columns...)
	fixed := table.readOtherWriter("pyarrow-decimal-fixed.parquet", columns...)
	for index, want := range map[int]string{
		0:    "(-9999999.99, 99999999999999.9999, -9999999999999999999999999999.9999999999)",
		1:    "()",
		2:    "(-49.86, -6979.0542, 1000000000000000000246913578.0246913578)",
		3:    "(-49.79, -6968.5813, -1000000000000000000370370367.0370370367)",
		1499: "(54.93, 8698.8771, -1000000000000000185061726729.5061726711)",
	} {
		if got := integers.Rows[index].Row.String(); got != want {
			t.Errorf("row %d\ngot  %s\nwant %s", index, got, want)
		}
	}
	for index, change := range integers.Rows {
		if fixed.Rows[index].Row != change.Row {
			t.Fatalf("row %d: fixed-length bytes give %v, integers %v", index, fixed.Rows[index].Row, change.Row)
		}
	}
	// A column that Delta's type widening made wider reads the old file
	// rescaled.
	wider := table.readOtherWriter("pyarrow-decimal-integers.parquet", "price decimal(12,5)", "ledger decimal(20,4)")
	if got, want := wider.Rows[2].Row.String(), "(-49.86000, -6979.0542)"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestRefusals(t *testing.T) {
	good := func(table *fixture) string { return write(table, "a.parquet", orders(1, 3)) }
	column := func(kind string) string {
		return `{"name":"odd","type":` + kind + `,"nullable":true,"metadata":{}}`
	}
	// addOf is an add action for a file by any path at all.
	addOf := func(path string) string {
		return fmt.Sprintf(`{"add":{"path":%q,"partitionValues":{},"size":10,"dataChange":true}}`, path)
	}
	tests := map[string]struct {
		build func(table *fixture)
		want  string
	}{
		"no table": {func(*fixture) {}, "no Delta table"},
		"reader version 4": {func(table *fixture) {
			table.commit(protocol(4), metadata("table-1", orderFields))
		}, "needs reader version 4"},
		"no reader version": {func(table *fixture) {
			table.commit(`{"protocol":{}}`, metadata("table-1", orderFields))
		}, "needs reader version 0"},
		"deletion vectors": {func(table *fixture) {
			table.commit(`{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["v2Checkpoint","deletionVectors"]}}`, metadata("table-1", orderFields))
		}, `reader feature "deletionVectors"`},
		"features missing": {func(table *fixture) { table.commit(protocol(3), metadata("table-1", orderFields)) }, "without readerFeatures"},
		"a later upgrade": {func(table *fixture) {
			table.create(good(table))
			table.commit(protocol(4))
		}, "version 1: protocol"},
		"a deletion vector": {func(table *fixture) {
			table.create(strings.Replace(good(table), `"size"`, `"deletionVector":{"storageType":"u"},"size"`, 1))
		}, "deletion vectors are not supported"},
		"column mapping": {func(table *fixture) {
			table.commit(protocol(2), metadataWith("table-1", orderFields, map[string]string{"delta.columnMapping.mode": "name"}))
		}, "column mapping"},
		"another format": {func(table *fixture) {
			table.commit(protocol(1), strings.Replace(metadata("table-1", orderFields), `"parquet"`, `"orc"`, 1))
		}, `format "orc"`},
		"decimal of 39 digits": {func(table *fixture) {
			table.commit(protocol(1), metadata("table-1", column(`"decimal(39,2)"`)))
		}, `column "odd" has type decimal(39,2), which is not a decimal`},
		"negative scale": {func(table *fixture) {
			table.commit(protocol(1), metadata("table-1", column(`"decimal(10,-2)"`)))
		}, `column "odd" has type decimal(10,-2), which is not a decimal`},
		"struct": {func(table *fixture) {
			table.commit(protocol(1), metadata("table-1", column(`{"type":"struct","fields":[]}`)))
		}, `column "odd" is a struct with no fields`},
		"damaged schema": {func(table *fixture) { table.commit(protocol(1), metadata("table-1", `{`)) }, "schemaString"},
		"twice a column": {func(table *fixture) {
			table.commit(protocol(1), metadata("table-1", column(`"long"`)+","+column(`"long"`)))
		}, "duplicate column"},
		"absent partition": {func(table *fixture) { table.commit(protocol(1), metadata("table-1", orderFields, "region")) }, "not in the schema"},
		"no metadata":      {func(table *fixture) { table.commit(protocol(1)) }, "no metaData"},
		"no protocol":      {func(table *fixture) { table.commit(metadata("table-1", orderFields)) }, "no protocol"},
		"empty commit":     {func(table *fixture) { table.put(commitKey(0), nil) }, "the log entry is empty"},
		"cut commit":       {func(table *fixture) { table.create(`{"add":{"path":"a.par`) }, "action 3"},
		"not an action":    {func(table *fixture) { table.create(`17`) }, "action 3"},
		"no dataChange": {func(table *fixture) {
			table.create(`{"add":{"path":"a.parquet","size":1,"partitionValues":{}}}`)
		}, "dataChange is missing"},
		"no size": {func(table *fixture) {
			table.create(`{"add":{"path":"a.parquet","dataChange":true,"partitionValues":{}}}`)
		}, "size is 0"},
		"a file twice":    {func(table *fixture) { table.create(good(table), remove("a.parquet", true)) }, "names this file twice"},
		"expired history": {func(table *fixture) { table.version = 10; table.create(good(table)) }, "version 0 is missing from the log"},
		"a gap": {func(table *fixture) {
			table.create(good(table))
			table.version = 2
			table.commit(remove("a.parquet", true))
		}, "version 1 is missing from the log"},
		"huge version":   {func(table *fixture) { table.put(logPrefix+strings.Repeat("9", 20)+".json", []byte("{}")) }, "too large"},
		"parent path":    {func(table *fixture) { table.create(addOf("../secret.parquet")) }, "contains a .. segment"},
		"escaped parent": {func(table *fixture) { table.create(addOf("%2e%2e/secret.parquet")) }, "contains a .. segment"},
		"inner parent":   {func(table *fixture) { table.create(addOf("a/%2E%2E%2F..%2fsecret.parquet")) }, "contains a .. segment"},
		"absolute path":  {func(table *fixture) { table.create(addOf("/etc/passwd")) }, "is absolute"},
		"escaped root":   {func(table *fixture) { table.create(addOf("%2Fetc/passwd")) }, "starts with '/'"},
		"url path":       {func(table *fixture) { table.create(addOf("s3://other/a.parquet")) }, "is absolute"},
		"file url":       {func(table *fixture) { table.create(addOf("file:///etc/passwd")) }, "is absolute"},
		"backslash":      {func(table *fixture) { table.create(addOf(`..\\secret.parquet`)) }, "backslash"},
		"nul byte":       {func(table *fixture) { table.create(addOf("a%00.parquet")) }, "NUL"},
		"bad escape":     {func(table *fixture) { table.create(addOf("a%zz.parquet")) }, "invalid URL escape"},
		"log path":       {func(table *fixture) { table.create(addOf("_delta_log/00000000000000000000.json")) }, "inside the transaction log"},
		"unsafe remove":  {func(table *fixture) { table.create(remove("../secret.parquet", true)) }, "contains a .. segment"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			table := newFixture(t)
			test.build(table)
			for _, call := range []func(plan.Source) error{
				func(src plan.Source) error { _, err := src.Schema(t.Context()); return err },
				func(src plan.Source) error { _, err := src.Latest(t.Context(), nil); return err },
				func(src plan.Source) error {
					_, err := src.(plan.SampleSource).SampleRead(t.Context(), 1, 0)
					return err
				},
			} {
				err := call(table.source())
				if err == nil || !strings.Contains(err.Error(), test.want) {
					t.Errorf("error %v, want %q", err, test.want)
				}
			}
		})
	}
}

func TestStoredTypes(t *testing.T) {
	stamp := func(unit parquet.TimeUnit) parquet.Type { return parquet.Timestamp(unit).Type() }
	for name, test := range map[string]struct {
		kind   row.Kind
		stored parquet.Type
		value  parquet.Value
		want   string // empty: refused
	}{
		"millis":                {row.KindTimestamp, stamp(parquet.Millisecond), parquet.Int64Value(-1), "1969-12-31T23:59:59.999Z"},
		"millis out of range":   {row.KindTimestamp, stamp(parquet.Millisecond), parquet.Int64Value(1 << 60), ""},
		"nanos round down":      {row.KindTimestamp, stamp(parquet.Nanosecond), parquet.Int64Value(-1), "1969-12-31T23:59:59.999999Z"},
		"nanos":                 {row.KindTimestamp, stamp(parquet.Nanosecond), parquet.Int64Value(1999), "1970-01-01T00:00:00.000001Z"},
		"time without a zone":   {row.KindTimestamp, parquet.TimestampAdjusted(parquet.Microsecond, false).Type(), parquet.Int64Value(1), ""},
		"integer as a time":     {row.KindTimestamp, parquet.Int64Type, parquet.Int64Value(1), ""},
		"widened int":           {row.KindFloat, parquet.Int32Type, parquet.Int32Value(7), "7.0"},
		"widened long":          {row.KindFloat, parquet.Int64Type, parquet.Int64Value(7), "7.0"},
		"decimal as an integer": {row.KindInt, parquet.Decimal(2, 9, parquet.Int32Type).Type(), parquet.Int32Value(7), ""},
		"date as an integer":    {row.KindInt, parquet.Date().Type(), parquet.Int32Value(7), ""},
		"integer as a date":     {row.KindDate, parquet.Int32Type, parquet.Int32Value(7), ""},
		"plain bytes as text":   {row.KindString, parquet.ByteArrayType, parquet.ByteArrayValue([]byte("seven")), "seven"},
		"text as bytes":         {row.KindBytes, parquet.String().Type(), parquet.ByteArrayValue([]byte("seven")), ""},
		"decimal as text":       {row.KindString, parquet.Decimal(2, 9, parquet.ByteArrayType).Type(), parquet.ByteArrayValue([]byte("7")), ""},
	} {
		convert, err := converter(row.Column{Kind: test.kind}, test.stored)
		var got row.Value
		if err == nil {
			got, err = convert(test.value)
		}
		if test.want == "" && err == nil || test.want != "" && (err != nil || got.String() != test.want) {
			t.Errorf("%s: %v, %v, want %q", name, got, err, test.want)
		}
	}
}

func TestStoredDecimals(t *testing.T) {
	column := func(precision, scale int) row.Column {
		return row.Column{Kind: row.KindDecimal, Precision: precision, Scale: scale}
	}
	fixed := func(size int) parquet.Type { return parquet.FixedLenByteArrayType(size) }
	bytesOf := func(data ...byte) parquet.Value { return parquet.FixedLenByteArrayValue(data) }
	for name, test := range map[string]struct {
		column row.Column
		stored parquet.Type
		value  parquet.Value
		want   string // empty: refused
	}{
		"int32":                     {column(9, 2), parquet.Decimal(2, 9, parquet.Int32Type).Type(), parquet.Int32Value(-1250), "-12.50"},
		"int64":                     {column(18, 4), parquet.Decimal(4, 18, parquet.Int64Type).Type(), parquet.Int64Value(1), "0.0001"},
		"one byte":                  {column(3, 1), parquet.Decimal(1, 3, fixed(1)).Type(), bytesOf(0x9c), "-10.0"},
		"sixteen bytes":             {column(38, 0), parquet.Decimal(0, 38, fixed(16)).Type(), bytesOf(0x4b, 0x3b, 0x4c, 0xa8, 0x5a, 0x86, 0xc4, 0x7a, 0x09, 0x8a, 0x22, 0x3f, 0xff, 0xff, 0xff, 0xff), "99999999999999999999999999999999999999"},
		"sign bytes in front":       {column(3, 0), parquet.Decimal(0, 3, parquet.ByteArrayType).Type(), parquet.ByteArrayValue(append(bytes.Repeat([]byte{0xff}, 17), 0x85)), "-123"},
		"too many bytes":            {column(38, 0), parquet.Decimal(0, 38, parquet.ByteArrayType).Type(), parquet.ByteArrayValue(append([]byte{1}, make([]byte, 16)...)), ""},
		"no bytes":                  {column(38, 0), parquet.Decimal(0, 38, parquet.ByteArrayType).Type(), parquet.ByteArrayValue(nil), ""},
		"more digits than the type": {column(2, 0), parquet.Decimal(0, 2, parquet.Int32Type).Type(), parquet.Int32Value(100), ""},
		"a wider column":            {column(12, 5), parquet.Decimal(2, 9, parquet.Int32Type).Type(), parquet.Int32Value(7), "0.07000"},
		"a smaller scale":           {column(10, 1), parquet.Decimal(2, 9, parquet.Int32Type).Type(), parquet.Int32Value(7), ""},
		"fewer whole digits":        {column(9, 3), parquet.Decimal(2, 9, parquet.Int32Type).Type(), parquet.Int32Value(7), ""},
		"a widened integer":         {column(10, 0), parquet.Int32Type, parquet.Int32Value(-7), "-7"},
		"a widened long":            {column(22, 2), parquet.Int64Type, parquet.Int64Value(7), "7.00"},
		"a long in too few digits":  {column(19, 0), parquet.Int64Type, parquet.Int64Value(7), ""},
		"a widened short":           {column(5, 0), parquet.Int(16).Type(), parquet.Int32Value(-7), "-7"},
		"a double":                  {column(10, 2), parquet.DoubleType, parquet.DoubleValue(1.5), ""},
		"text":                      {column(10, 2), parquet.String().Type(), parquet.ByteArrayValue([]byte("1.5")), ""},
	} {
		convert, err := converter(test.column, test.stored)
		var got row.Value
		if err == nil {
			got, err = convert(test.value)
		}
		if test.want == "" && err == nil || test.want != "" && (err != nil || got.String() != test.want) {
			t.Errorf("%s: %v, %v, want %q", name, got, err, test.want)
		}
	}
}

// Delta's column names are not case sensitive.
func TestColumnsMatchInAnyCase(t *testing.T) {
	table := newFixture(t)
	table.commit(protocol(1), metadata("table-1", strings.Replace(orderFields, "order_id", "Order_ID", 1)), write(table, "a.parquet", orders(1, 1)))
	if got := text(mustRead(t, table.source(), nil, position(0))); got != "+1(1, customer-1, 0.25)" {
		t.Fatal(got)
	}
}

// The Parquet library panics on some damaged files: about one in 30000 with
// random bytes changed. The panic must stay inside the read.
func TestPanicsAreErrors(t *testing.T) {
	table := newFixture(t)
	table.create(write(table, "a.parquet", orders(1, 1)))
	src := table.source().(*source)
	snap, err := src.log.at(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := openFile(t.Context(), table.bucket, snap, snap.files["a.parquet"], readBuffer, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.close()
	reader.columns[0].convert = func(parquet.Value) (row.Value, error) { panic("slice bounds out of range") }
	if _, err := reader.next(1); err == nil || !strings.Contains(err.Error(), "damaged: slice bounds") {
		t.Fatal(err)
	}
}

func TestDamagedDataFiles(t *testing.T) {
	var content bytes.Buffer
	if err := parquet.Write(&content, orders(1, 3000)); err != nil {
		t.Fatal(err)
	}
	good := content.Bytes()
	type unsigned struct {
		OrderID uint64 `parquet:"order_id"`
	}
	type text struct {
		OrderID string `parquet:"order_id"`
	}
	type nested struct {
		OrderID struct {
			Inner int64 `parquet:"inner"`
		} `parquet:"order_id"`
	}
	tests := map[string]struct {
		build func(table *fixture) string
		want  string
	}{
		"gone": {func(table *fixture) string {
			action := write(table, "a.parquet", orders(1, 1))
			if err := table.bucket.Delete(t.Context(), "a.parquet"); err != nil {
				t.Fatal(err)
			}
			return action
		}, "VACUUM"},
		"another size": {func(table *fixture) string {
			table.put("a.parquet", good)
			table.sizes["a.parquet"]++
			return table.add("a.parquet", true)
		}, "but the log says"},
		"not parquet": {func(table *fixture) string {
			table.put("a.parquet", []byte("order_id,customer,amount\n"))
			return table.add("a.parquet", true)
		}, "magic footer"},
		"unsigned": {func(table *fixture) string { return write(table, "a.parquet", []unsigned{{1}}) }, "does not fit the table's type int"},
		"text":     {func(table *fixture) string { return write(table, "a.parquet", []text{{"1"}}) }, "does not fit the table's type int"},
		"nested":   {func(table *fixture) string { return write(table, "a.parquet", []nested{{}}) }, "is nested in the file"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			table := newFixture(t)
			table.create(test.build(table))
			_, err := table.source().Read(t.Context(), nil, position(0))
			if err == nil || !strings.Contains(err.Error(), test.want) || !strings.Contains(err.Error(), "data file a.parquet") {
				t.Fatalf("error %v, want %q", err, test.want)
			}
		})
	}
	// Bytes changed at random must never take the process down.
	random := rand.New(rand.NewPCG(7, 7))
	for range 300 {
		table := fixtureAt(t, "mem://"+strings.ReplaceAll(t.Name(), "/", "-")+"/damaged", storage.Open)
		damagedFile := bytes.Clone(good)
		for range 1 + random.IntN(6) {
			damagedFile[random.IntN(len(damagedFile))] ^= byte(1 + random.IntN(255))
		}
		table.put("a.parquet", damagedFile)
		table.create(table.add("a.parquet", true))
		_, _ = table.source().Read(t.Context(), nil, position(0)) // a changed value is not an error
	}
}

func TestRecreatedTableNeedsARefresh(t *testing.T) {
	for _, version := range []int{0, 1, 2} { // the new table is shorter, as long, longer
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			table := newFixture(t)
			table.create(write(table, "a.parquet", orders(1, 2)))
			table.commit(write(table, "b.parquet", orders(3, 2)))
			src := table.source()
			offset := mustLatest(t, src, nil)
			for old := range table.version {
				if err := table.bucket.Delete(t.Context(), commitKey(int64(old))); err != nil {
					t.Fatal(err)
				}
			}
			table.version = 0
			table.commit(protocol(1), metadata("table-2", orderFields))
			for range version {
				table.commit(write(table, "c.parquet", orders(1, 1)))
			}
			for _, reader := range []plan.Source{src, table.source()} {
				if _, err := reader.Latest(t.Context(), offset); err == nil || !strings.Contains(err.Error(), "full refresh") {
					t.Fatalf("error %v", err)
				}
			}
		})
	}
}

// A commit can name a live file again, to update what the log says about
// it. Its rows are in the table once.
func TestAddingALiveFileAgainChangesNothing(t *testing.T) {
	table := newFixture(t)
	table.create(write(table, "a.parquet", orders(1, 1)))
	src := table.source()
	first := mustLatest(t, src, nil)
	table.commit(table.add("a.parquet", true))
	if latest := mustLatest(t, src, first); string(latest) != string(first) {
		t.Fatalf("latest %s, want %s", latest, first)
	}
	if got := text(mustRead(t, src, position(0), position(1))); got != "" {
		t.Fatal(got)
	}
}

// Files that replace none are new rows, whatever dataChange says.
func TestRowsOfAnEmptyTableAreAlwaysNew(t *testing.T) {
	table := newFixture(t)
	table.create()
	write(table, "a.parquet", orders(1, 1))
	table.commit(table.add("a.parquet", false))
	src := table.source()
	if latest := mustLatest(t, src, position(0)); string(latest) != string(position(1)) {
		t.Fatalf("latest %s", latest)
	}
	if got := text(mustRead(t, src, position(0), position(1))); got != "+1(1, customer-1, 0.25)" {
		t.Fatal(got)
	}
}

// A small file is fetched in one request, so no later request would notice
// that the read was cancelled.
func TestCancelStopsBetweenBatches(t *testing.T) {
	table := newFixture(t)
	table.create(write(table, "a.parquet", orders(1, 1500)))
	src := table.source().(*source)
	ctx, cancel := context.WithCancel(nodemem.WithShare(t.Context(), 1))
	defer cancel()
	pieces := 0
	err := src.ReadChunked(ctx, nil, position(0), func(plan.Batch) error {
		pieces++
		cancel()
		return nil
	})
	if pieces != 1 || !errors.Is(err, context.Canceled) {
		t.Fatal(pieces, err)
	}
}

func TestOffsetsAreChecked(t *testing.T) {
	table := newFixture(t)
	table.create(write(table, "a.parquet", orders(1, 1)))
	table.commit(write(table, "b.parquet", orders(2, 1)))
	src := table.source()
	for _, bounds := range [][2]string{{"", "{"}, {"", `{"version":0}`}, {"", `{"table":"table-1","version":-1}`},
		{`{"read":3}`, string(position(1))}, {string(position(1)), string(position(0))}, {"", `{"table":"other","version":1}`},
		{string(position(0)), `{"table":"other","version":1}`}, {"", string(position(9))}} {
		if _, err := src.Read(t.Context(), []byte(bounds[0]), []byte(bounds[1])); err == nil {
			t.Errorf("range %q was read", bounds)
		}
	}
	if batch := mustRead(t, src, position(1), position(1)); len(batch.Rows) != 0 {
		t.Fatal(batch)
	}
	if _, err := New("", "somewhere", nil); err == nil {
		t.Error("a source without a name")
	}
	if _, err := New("orders", " ", nil); err == nil {
		t.Error("a source without a location")
	}
}

// A location is in every error, and errors reach logs and the dashboard. A
// token someone put in the URL must not.
func TestErrorsHideCredentials(t *testing.T) {
	for location, want := range map[string]string{
		"abfss://lake@account.dfs.core.windows.net/orders?sig=secret": "(abfss://lake@account.dfs.core.windows.net/orders)",
		"s3://user:secret@lake/orders#secret":                         "(s3://user:xxxxx@lake/orders)",
		"s3://lake/%zz?sig=secret":                                    "(a URL that cannot be parsed)",
		"./what?/orders":                                              "(./what?/orders)",
	} {
		src, err := New("orders", location, func(context.Context, string) (storage.Bucket, error) { return nil, errors.New("refused") })
		if err != nil {
			t.Fatal(err)
		}
		if _, err = src.Latest(t.Context(), nil); err == nil || strings.Contains(err.Error(), "secret") || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v, want %s", err, want)
		}
		if described := src.(fmt.Stringer).String(); strings.Contains(described, "secret") {
			t.Errorf("the plan shows %s", described)
		}
	}
}

func TestReadsNothingIntoAWrongLocation(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "orders")
	src, err := New("orders", missing, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Latest(t.Context(), nil); err == nil {
		t.Fatal("no error")
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("the folder was created: ", err)
	}
	// The table appears later: the same source finds it.
	table := fixtureAt(t, missing, storage.Open)
	table.create(write(table, "a.parquet", orders(1, 1)))
	if latest := mustLatest(t, src, nil); latest == nil {
		t.Fatal("the table was not found")
	}
}

func TestPiecesAreTheWholeRead(t *testing.T) {
	table := newFixture(t)
	table.create(write(table, "a.parquet", orders(1, 5000)), write(table, "b.parquet", orders(1, 3000)), write(table, "c.parquet", []order{}))
	src := table.source().(*source)
	roomy, tight := t.Context(), nodemem.WithShare(t.Context(), 64<<10)
	if inPieces, err := src.ReadsInPieces(roomy, nil, position(0)); err != nil || inPieces {
		t.Fatal(inPieces, err)
	}
	if inPieces, err := src.ReadsInPieces(tight, nil, position(0)); err != nil || !inPieces {
		t.Fatal(inPieces, err)
	}
	whole := mustRead(t, src, nil, position(0))
	var joined plan.Batch
	pieces := 0
	err := src.ReadChunked(tight, nil, position(0), func(piece plan.Batch) error {
		if !piece.Schema.Equal(whole.Schema) {
			t.Fatal("a piece has another schema")
		}
		pieces++
		joined.Rows = append(joined.Rows, piece.Rows...)
		return nil
	})
	if err != nil || pieces < 5 || !slices.Equal(joined.Rows, whole.Rows) {
		t.Fatalf("%d pieces, %d of %d rows, %v", pieces, len(joined.Rows), len(whole.Rows), err)
	}
	stop := errors.New("stop")
	if err := src.ReadChunked(tight, nil, position(0), func(plan.Batch) error { return stop }); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	// A range that takes rows back is never cut.
	table.commit(remove("a.parquet", true), write(table, "d.parquet", orders(2, 5000)))
	if inPieces, err := src.ReadsInPieces(tight, position(0), position(1)); err != nil || inPieces {
		t.Fatal(inPieces, err)
	}
	pieces = 0
	if err := src.ReadChunked(tight, position(0), position(1), func(piece plan.Batch) error {
		pieces++
		joined = piece
		return nil
	}); err != nil || pieces != 1 || len(joined.Rows) != 2 {
		t.Fatal(pieces, len(joined.Rows), err)
	}
}

func TestSampleIsBounded(t *testing.T) {
	table := newFixture(t)
	// Names that do not compress, so that the file is large.
	lines := orders(1, 60000)
	random := rand.New(rand.NewPCG(3, 3))
	for index := range lines {
		name := fmt.Sprintf("%016x%016x", random.Uint64(), random.Uint64())
		lines[index].Customer = &name
	}
	table.create(write(table, "b.parquet", lines, parquet.MaxRowsPerRowGroup(10000)), write(table, "a.parquet", orders(1, 5)))
	src := table.source().(*source)
	result, err := src.SampleRead(t.Context(), 8, 0)
	if err != nil || len(result.Batch.Rows) != 8 || !result.Truncated || result.Files != 2 {
		t.Fatalf("%+v %v", result, err)
	}
	if fmt.Sprint(result.Spans) != fmt.Sprint([]plan.Span{{Name: "a.parquet", End: 5}, {Name: "b.parquet", Start: 5, End: 8}}) {
		t.Fatal(result.Spans)
	}
	if size := int64(table.sizes["b.parquet"]); result.Bytes > size/4 {
		t.Fatalf("8 rows cost %d of %d bytes", result.Bytes, size)
	}
	again, err := src.SampleRead(t.Context(), 8, 0)
	if err != nil || !slices.Equal(again.Batch.Rows, result.Batch.Rows) {
		t.Fatal("two samples differ", err)
	}
	if all, err := src.SampleRead(t.Context(), 60005, 0); err != nil || all.Truncated || len(all.Batch.Rows) != 60005 {
		t.Fatal(len(all.Batch.Rows), all.Truncated, err)
	}
	// A budget of bytes keeps the rows it paid for.
	paid, err := src.SampleRead(t.Context(), 60005, 1<<20)
	if err != nil || !paid.Truncated || len(paid.Batch.Rows) <= 5 || paid.Bytes > 1<<20 {
		t.Fatalf("%d rows for %d bytes, %v", len(paid.Batch.Rows), paid.Bytes, err)
	}
	if _, err := src.SampleRead(t.Context(), 1, 100); err == nil || !strings.Contains(err.Error(), "budget of 100 bytes") {
		t.Fatal(err)
	}
	if len(src.log.recent) != 0 {
		t.Fatal("a preview changed what the running source remembers")
	}
	// Cancelled in the middle of the large file.
	ctx, cancel := context.WithCancel(t.Context())
	slow, err := New("orders", table.location, func(ctx context.Context, location string) (storage.Bucket, error) {
		bucket, err := storage.Open(ctx, location)
		return &cancelling{Bucket: bucket, after: 4, cancel: cancel}, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := slow.(*source).SampleRead(ctx, 60005, 0); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// cancelling cancels the read once some ranges have been read.
type cancelling struct {
	storage.Bucket
	after  int
	cancel func()
}

func (bucket *cancelling) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if bucket.after--; bucket.after == 0 {
		bucket.cancel()
	}
	return storage.OpenRange(ctx, bucket.Bucket, key, offset, length)
}

func TestInputsNameTheFilesRead(t *testing.T) {
	table := newFixture(t)
	table.create(write(table, "b.parquet", orders(1, 1)), write(table, "a.parquet", orders(2, 1)))
	table.commit(remove("b.parquet", true), write(table, "c.parquet", orders(3, 1)))
	src := table.source().(*source)
	for _, test := range []struct {
		from, upto []byte
		want       string
	}{{nil, position(0), "a.parquet b.parquet"}, {position(0), position(1), "b.parquet c.parquet"}, {nil, position(1), "a.parquet c.parquet"}} {
		files, err := src.Inputs(t.Context(), test.from, test.upto)
		var names []string
		total := int64(0)
		for _, file := range files {
			names, total = append(names, file.Key), total+file.Size
		}
		if err != nil || strings.Join(names, " ") != test.want {
			t.Errorf("inputs %v, want %s, %v", names, test.want, err)
		}
		mustRead(t, src, test.from, test.upto)
		if size, known := src.ReadBytes(test.from, test.upto); !known || size != total {
			t.Errorf("read %d bytes, want %d", size, total)
		}
	}
}

func TestReadsFromS3(t *testing.T) {
	server := s3test.NewServer(t)
	server.CreateBucket("lake")
	table := fixtureAt(t, "s3://lake/sales/orders", server.Opener())
	table.create(write(table, "region=é x/a.parquet", orders(1, 5000)))
	action := strings.Replace(table.add("region=é x/a.parquet", true), "é x", "%C3%A9%20x", 1)
	table.version = 0
	table.create(action)
	src, err := New("orders", table.location, server.Opener())
	if err != nil {
		t.Fatal(err)
	}
	first := mustLatest(t, src, nil)
	if batch := mustRead(t, src, nil, first); len(batch.Rows) != 5000 {
		t.Fatal(len(batch.Rows))
	}
	// Without this every look for new commits would list the whole log.
	if _, ranged := src.(*source).log.bucket.(storage.RangeLister); !ranged {
		t.Fatal("the bucket lost its ranged listing")
	}
	table.commit(remove("region=%C3%A9%20x/a.parquet", true), write(table, "b.parquet", orders(2, 5000)))
	if got := text(mustRead(t, src, first, mustLatest(t, src, first))); got != "+1(5001, NULL, 1250.25) -1(1, customer-1, 0.25)" {
		t.Fatal(got)
	}
}
