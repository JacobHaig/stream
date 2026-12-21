package delta

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/uhstray-io/stream/row"
)

// The checkpoints these tests write, with parquet-go. The Delta copy's
// own checkpoints (internal/parquet) are read in copy_maintenance_test.go,
// and one written by delta-rs in TestReadsADeltaRSCheckpoint.

func pointer[T any](value T) *T { return &value }

// checkpointOf is the checkpoint of a table of orders, with these live
// files. The table must hold them.
func (table *fixture) checkpointOf(tableID string, live ...string) []checkpointAction {
	actions := []checkpointAction{{}, {}}
	actions[0].Protocol = &struct {
		MinReaderVersion *int32   `parquet:"minReaderVersion,optional"`
		ReaderFeatures   []string `parquet:"readerFeatures,optional,list"`
	}{MinReaderVersion: pointer[int32](1)}
	actions[1].MetaData = &struct {
		TableID *string `parquet:"id,optional"`
		Format  *struct {
			Provider *string `parquet:"provider,optional"`
		} `parquet:"format,optional"`
		SchemaString     *string           `parquet:"schemaString,optional"`
		PartitionColumns []string          `parquet:"partitionColumns,optional,list"`
		Configuration    map[string]string `parquet:"configuration,optional"`
	}{
		TableID: pointer(tableID),
		Format: &struct {
			Provider *string `parquet:"provider,optional"`
		}{Provider: pointer("parquet")},
		SchemaString: pointer(`{"type":"struct","fields":[` + orderFields + `]}`),
	}
	for _, key := range live {
		var action checkpointAction
		action.Add = &struct {
			Path            *string           `parquet:"path,optional"`
			PartitionValues map[string]string `parquet:"partitionValues,optional"`
			Size            *int64            `parquet:"size,optional"`
			DeletionVector  *struct {
				StorageType *string `parquet:"storageType,optional"`
			} `parquet:"deletionVector,optional"`
		}{Path: pointer(key), Size: pointer(int64(table.sizes[key])), PartitionValues: map[string]string{}}
		actions = append(actions, action)
	}
	return actions
}

// putCheckpoint writes actions as the checkpoint file key, under the log.
func (table *fixture) putCheckpoint(name string, actions []checkpointAction) {
	table.test.Helper()
	var content bytes.Buffer
	if err := parquet.Write(&content, actions); err != nil {
		table.test.Fatal(err)
	}
	table.put(logPrefix+name, content.Bytes())
}

func (table *fixture) hint(version int) {
	table.put(lastCheckpointKey, fmt.Appendf(nil, `{"version":%d,"size":3}`, version))
}

func (table *fixture) dropCheckpoint(version int) {
	table.test.Helper()
	if err := table.bucket.Delete(table.test.Context(), logPrefix+fmt.Sprintf("%020d.checkpoint.parquet", version)); err != nil {
		table.test.Fatal(err)
	}
}

func (table *fixture) get(key string) []byte {
	table.test.Helper()
	object, err := table.bucket.Open(table.test.Context(), key)
	if err != nil {
		table.test.Fatal(err)
	}
	defer object.Close()
	content, err := io.ReadAll(object)
	if err != nil {
		table.test.Fatal(err)
	}
	return content
}

func (table *fixture) expire(versions ...int) {
	table.test.Helper()
	for _, version := range versions {
		if err := table.bucket.Delete(table.test.Context(), commitKey(int64(version))); err != nil {
			table.test.Fatal(err)
		}
	}
}

// expiredTable is a table of six versions whose entries before version 3
// have expired: a checkpoint at 3 holds b and c, then 4 adds d and 5
// removes b. An older checkpoint of version 1 holds a.
func expiredTable(t *testing.T) *fixture {
	table := newFixture(t)
	table.create(write(table, "a.parquet", orders(1, 2)))                            // 0
	table.commit(write(table, "b.parquet", orders(3, 2)))                            // 1
	table.commit(remove("a.parquet", true), write(table, "c.parquet", orders(5, 1))) // 2
	table.commit(`{"commitInfo":{"operation":"SET TBLPROPERTIES"}}`)                 // 3
	table.commit(write(table, "d.parquet", orders(6, 1)))                            // 4
	table.commit(remove("b.parquet", true))                                          // 5
	table.putCheckpoint(fmt.Sprintf("%020d.checkpoint.parquet", 1), table.checkpointOf("table-1", "a.parquet", "b.parquet"))
	table.putCheckpoint(fmt.Sprintf("%020d.checkpoint.parquet", 3), table.checkpointOf("table-1", "b.parquet", "c.parquet"))
	table.expire(0, 1, 2)
	return table
}

const expiredRows = "+1(5, customer-5, 1.25) +1(6, NULL, 1.5)"

// The table reads from the newest checkpoint and the entries after it,
// whether _last_checkpoint names it, is missing, names an older
// checkpoint, names one that is gone, names a version past the log, or
// cannot be read.
func TestReadsFromTheNewestCheckpoint(t *testing.T) {
	cases := []struct {
		name  string
		setUp func(*fixture)
	}{
		{"the hint names it", func(table *fixture) { table.hint(3) }},
		{"no hint", func(*fixture) {}},
		{"the hint names an older checkpoint", func(table *fixture) { table.hint(1) }},
		{"the hint names a checkpoint that is gone", func(table *fixture) {
			table.hint(2)
		}},
		{"the hint names a deleted checkpoint, and the log was cut past it", func(table *fixture) {
			table.hint(1)
			table.dropCheckpoint(1)
		}},
		{"the hint is past the log", func(table *fixture) { table.hint(40) }},
		{"the hint cannot be read", func(table *fixture) { table.put(lastCheckpointKey, []byte(`{"vers`)) }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			table := expiredTable(t)
			test.setUp(table)
			src := table.source()
			latest := mustLatest(t, src, nil)
			if string(latest) != string(position(5)) {
				t.Fatalf("latest %s", latest)
			}
			if got := text(mustRead(t, src, nil, latest)); got != expiredRows {
				t.Fatal(got)
			}
			// A source that starts again resolves an offset after the
			// checkpoint from it, and reads on.
			if got := text(mustRead(t, table.source(), position(4), latest)); got != "-1(3, NULL, 0.75) -1(4, customer-4, 1.0)" {
				t.Fatal(got)
			}
			schema, err := table.source().Schema(t.Context())
			if err != nil || schema.Len() != 3 {
				t.Fatalf("schema %v, %v", schema, err)
			}
		})
	}
}

// An offset from before the checkpoint: Latest replays what it can to be
// exact, and an offset whose entries have expired asks for a full refresh.
func TestOffsetsAcrossACheckpoint(t *testing.T) {
	table := newFixture(t)
	table.create(write(table, "a.parquet", orders(1, 2)))            // 0
	table.commit(`{"commitInfo":{"operation":"SET TBLPROPERTIES"}}`) // 1
	table.commit(write(table, "b.parquet", orders(3, 1)))            // 2
	table.put("b2.parquet", table.get("b.parquet"))
	table.commit(remove("b.parquet", false), table.add("b2.parquet", false)) // 3: a rewrite
	table.putCheckpoint(fmt.Sprintf("%020d.checkpoint.parquet", 3), table.checkpointOf("table-1", "a.parquet", "b2.parquet"))
	table.hint(3)
	// From version 2, the checkpoint at 3 hides whether 3 changed rows.
	if latest := mustLatest(t, table.source(), position(2)); string(latest) != string(position(2)) {
		t.Fatalf("latest %s: version 3 changes no rows", latest)
	}
	if latest := mustLatest(t, table.source(), position(0)); string(latest) != string(position(3)) {
		t.Fatalf("latest %s: version 2 changed rows", latest)
	}
	// From the beginning, an empty table has nothing to read.
	empty := newFixture(t)
	empty.create(write(empty, "a.parquet", orders(1, 1)))
	empty.commit(remove("a.parquet", true))
	empty.putCheckpoint(fmt.Sprintf("%020d.checkpoint.parquet", 1), empty.checkpointOf("table-1"))
	empty.expire(0)
	if latest := mustLatest(t, empty.source(), nil); latest != nil {
		t.Fatalf("latest %s of an empty table", latest)
	}
	table.expire(0, 1)
	_, err := table.source().Latest(t.Context(), position(1))
	if err == nil || !strings.Contains(err.Error(), "full refresh") || !strings.Contains(err.Error(), "version 0 is missing") {
		t.Fatalf("an offset whose entries have expired: %v", err)
	}
	if got := text(mustRead(t, table.source(), nil, position(3))); got != "+1(1, customer-1, 0.25) +1(2, customer-2, 0.5) +1(3, NULL, 0.75)" {
		t.Fatal(got)
	}
}

// A running source that remembers a version whose next entries have since
// expired goes on from the newest checkpoint.
func TestARememberedVersionPastItsLogGoesOnFromACheckpoint(t *testing.T) {
	table := newFixture(t)
	table.create(write(table, "a.parquet", orders(1, 1))) // 0
	src := table.source()
	first := mustLatest(t, src, nil)
	if got := text(mustRead(t, src, nil, first)); got != "+1(1, customer-1, 0.25)" {
		t.Fatal(got)
	}
	table.commit(write(table, "b.parquet", orders(2, 1))) // 1
	table.commit(write(table, "c.parquet", orders(3, 1))) // 2
	table.putCheckpoint(fmt.Sprintf("%020d.checkpoint.parquet", 2), table.checkpointOf("table-1", "a.parquet", "b.parquet", "c.parquet"))
	table.hint(2)
	table.expire(1)
	schema, err := src.Schema(t.Context())
	if err != nil || schema.Len() != 3 {
		t.Fatalf("schema %v, %v", schema, err)
	}
	if _, err := src.Read(t.Context(), first, position(2)); err == nil || !strings.Contains(err.Error(), "full refresh") {
		t.Fatalf("a range over expired entries: %v", err)
	}
}

// A multi-part checkpoint is read when every part is there; one that a
// writer left incomplete is passed over for an older checkpoint.
func TestMultiPartCheckpoints(t *testing.T) {
	table := expiredTable(t)
	actions := table.checkpointOf("table-1", "b.parquet", "c.parquet")
	table.putCheckpoint(fmt.Sprintf("%020d.checkpoint.%010d.%010d.parquet", 4, 1, 2), actions[:3])
	table.putCheckpoint(fmt.Sprintf("%020d.checkpoint.%010d.%010d.parquet", 4, 2, 2),
		append(actions[3:], table.checkpointOf("table-1", "d.parquet")[2]))
	// Version 3 is gone: only the multi-part checkpoint at 4 leads to 5.
	table.expire(3)
	table.hint(4)
	if got := text(mustRead(t, table.source(), nil, position(5))); got != expiredRows {
		t.Fatal(got)
	}
	incomplete := expiredTable(t)
	incomplete.putCheckpoint(fmt.Sprintf("%020d.checkpoint.%010d.%010d.parquet", 4, 1, 2), actions[:3])
	incomplete.hint(4)
	if got := text(mustRead(t, incomplete.source(), nil, position(5))); got != expiredRows {
		t.Fatal(got)
	}
	incomplete.dropCheckpoint(3)
	_, err := incomplete.source().Read(t.Context(), nil, position(5))
	if err == nil || !strings.Contains(err.Error(), "version 2 is missing") {
		t.Fatalf("an incomplete checkpoint and a gap: %v", err)
	}
}

// V2 checkpoints are not read. One named by a UUID is passed over, and
// when the log cannot be read without it, the error names it; a classic
// one with sidecar files is refused.
func TestV2CheckpointsAreRefused(t *testing.T) {
	table := expiredTable(t)
	table.putCheckpoint(fmt.Sprintf("%020d.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.parquet", 4),
		table.checkpointOf("table-1", "b.parquet", "c.parquet", "d.parquet"))
	if got := text(mustRead(t, table.source(), nil, position(5))); got != expiredRows {
		t.Fatal(got)
	}
	table.dropCheckpoint(3)
	_, err := table.source().Read(t.Context(), nil, position(5))
	if err == nil || !strings.Contains(err.Error(), "V2 checkpoint of version 4") {
		t.Fatalf("a V2 checkpoint: %v", err)
	}

	sidecars := expiredTable(t)
	actions := sidecars.checkpointOf("table-1")
	actions = append(actions, checkpointAction{Sidecar: &struct {
		Path *string `parquet:"path,optional"`
	}{Path: pointer("016ae953-37a9-438e-8683-9a9a4a79a395.parquet")}})
	sidecars.putCheckpoint(fmt.Sprintf("%020d.checkpoint.parquet", 3), actions)
	_, err = sidecars.source().Read(t.Context(), nil, position(5))
	if err == nil || !strings.Contains(err.Error(), "sidecar") {
		t.Fatalf("a classic checkpoint with sidecars: %v", err)
	}
}

// A checkpoint is input like the log: what the log would be refused for,
// the checkpoint is too.
func TestCheckpointRefusals(t *testing.T) {
	cases := []struct {
		name   string
		change func([]checkpointAction) []checkpointAction
		want   string
	}{
		{"a deletion vector", func(actions []checkpointAction) []checkpointAction {
			actions[2].Add.DeletionVector = &struct {
				StorageType *string `parquet:"storageType,optional"`
			}{StorageType: pointer("u")}
			return actions
		}, "deletion vectors"},
		{"a reader feature", func(actions []checkpointAction) []checkpointAction {
			actions[0].Protocol.MinReaderVersion = pointer[int32](3)
			actions[0].Protocol.ReaderFeatures = []string{"deletionVectors"}
			return actions
		}, `reader feature "deletionVectors"`},
		{"no metaData", func(actions []checkpointAction) []checkpointAction { return append(actions[:1], actions[2:]...) }, "no metaData"},
		{"two protocols", func(actions []checkpointAction) []checkpointAction { return append(actions, actions[0]) }, "two protocol"},
		{"a file outside the table", func(actions []checkpointAction) []checkpointAction {
			actions[2].Add.Path = pointer("../other/b.parquet")
			return actions
		}, "b.parquet"},
		{"no size", func(actions []checkpointAction) []checkpointAction {
			actions[2].Add.Size = nil
			return actions
		}, "size"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			table := expiredTable(t)
			table.putCheckpoint(fmt.Sprintf("%020d.checkpoint.parquet", 3),
				test.change(table.checkpointOf("table-1", "b.parquet", "c.parquet")))
			_, err := table.source().Read(t.Context(), nil, position(5))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want an error with %q", err, test.want)
			}
		})
	}
	damaged := expiredTable(t)
	damaged.put(logPrefix+fmt.Sprintf("%020d.checkpoint.parquet", 3), []byte("PAR1 not a checkpoint PAR1"))
	if _, err := damaged.source().Read(t.Context(), nil, position(5)); err == nil || !strings.Contains(err.Error(), "checkpoint") {
		t.Fatalf("a damaged checkpoint: %v", err)
	}
}

func TestParseCheckpointKey(t *testing.T) {
	cases := map[string]checkpointName{
		"00000000000000000010.checkpoint.parquet":                                   {version: 10},
		"00000000000000000010.checkpoint.0000000002.0000000003.parquet":             {version: 10, part: 2, parts: 3},
		"00000000000000000010.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json": {version: 10, isV2: true},
	}
	for name, want := range cases {
		if got, isCheckpoint := parseCheckpointKey(logPrefix + name); !isCheckpoint || got != want {
			t.Errorf("%s: %+v, %t", name, got, isCheckpoint)
		}
	}
	for _, name := range []string{"00000000000000000010.json", "00000000000000000010.crc", "_last_checkpoint",
		"00000000000000000010.checkpoint.0000000004.0000000003.parquet", "0010.checkpoint.parquet", "00000000000000000010.checkpoint.txt"} {
		if got, isCheckpoint := parseCheckpointKey(logPrefix + name); isCheckpoint {
			t.Errorf("%s is read as a checkpoint: %+v", name, got)
		}
	}
}

// delta-rs wrote, checkpointed and cleaned up the table in
// testdata/delta-rs-checkpoint (testdata/make_delta_rs.py), so its log
// starts at the checkpoint of version 3, and the checkpoint holds Arrow's
// lists and maps, NULL partition values and tombstones. This reader reads
// the rows delta-rs and DuckDB read, from the start and from an offset.
func TestReadsADeltaRSCheckpoint(t *testing.T) {
	location, err := filepath.Abs(filepath.Join("testdata", "delta-rs-checkpoint"))
	if err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(filepath.Join("testdata", "delta-rs-checkpoint.json"))
	if err != nil {
		t.Fatal(err)
	}
	var expected struct {
		Rows []struct {
			OrderID int64 `json:"id"`
			Name    *string
			Amount  float64
			Region  *string
		}
	}
	if err := json.Unmarshal(content, &expected); err != nil {
		t.Fatal(err)
	}
	nullable := func(value *string) row.Value {
		if value == nil {
			return row.Null()
		}
		return row.String(*value)
	}
	want := map[row.Row]int64{}
	for _, line := range expected.Rows {
		want[row.Make(row.Int(line.OrderID), nullable(line.Name), row.Float(line.Amount), nullable(line.Region))]++
	}
	src, err := New("delta-rs", location, nil)
	if err != nil {
		t.Fatal(err)
	}
	latest := mustLatest(t, src, nil)
	var offset struct{ Table string }
	if err := json.Unmarshal(latest, &offset); err != nil {
		t.Fatal(err)
	}
	if got := contents(mustRead(t, src, nil, latest)); len(want) != 12 || !maps.Equal(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
	// Version 5 deletes the row with id 1; version 4 adds three rows.
	offsetAt := func(version int) []byte { return fmt.Appendf(nil, `{"table":%q,"version":%d}`, offset.Table, version) }
	restarted, err := New("delta-rs", location, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := text(mustRead(t, restarted, offsetAt(4), latest)); !strings.HasPrefix(got, "-1(1, name-1, 0.25") {
		t.Fatal(got)
	}
	if got := contents(mustRead(t, restarted, offsetAt(3), offsetAt(4))); len(got) != 3 {
		t.Fatalf("version 4 adds %v", got)
	}
}
