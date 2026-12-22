package delta_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	parquetgo "github.com/parquet-go/parquet-go"

	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/deltacopy"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/delta"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// The maintenance of the Delta copy: checkpoints, the expiry of the log
// and the clean-up of data files (internal/deltacopy, maintenance.go).
// These tests read the copy the way DuckDB and delta-rs do, from the
// newest checkpoint and from the one _last_checkpoint names, with
// parquet-go reading the checkpoint and the data files, and check that
// this package's own Delta reader reads the same rows from flat and nested
// copies. With STREAM_DELTA_CRASH_IMAGES or
// STREAM_DELTA_NESTED_IMAGES set they also write each flat or nested copy
// they check, for the outside readers of scripts/test-delta-readers.sh.

// Run the same maintenance crash matrix with flat and nested data files.
type maintenanceFixture struct {
	schema *row.Schema
	line   func(int64, string) row.Row
	read   func(*testing.T, []byte) []row.Row
	images string
}

var maintenanceSchema = row.MustSchema(row.Column{Name: "id", Kind: row.KindInt}, row.Column{Name: "name", Kind: row.KindString})

var flatFixture = maintenanceFixture{
	schema: maintenanceSchema,
	line:   func(key int64, name string) row.Row { return row.Make(row.Int(key), row.String(name)) },
	read:   readFlatLines,
	images: "STREAM_DELTA_CRASH_IMAGES",
}

func readFlatLines(t *testing.T, data []byte) []row.Row {
	t.Helper()
	type dataRow struct {
		Key  *int64  `parquet:"id,optional"`
		Name *string `parquet:"name,optional"`
	}
	lines, err := parquetgo.Read[dataRow](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]row.Row, len(lines))
	for index, line := range lines {
		rows[index] = row.Make(row.Int(*line.Key), row.String(*line.Name))
	}
	return rows
}

// Each epoch updates one of ten rows.
func (fixture maintenanceFixture) changes(epoch uint64) zset.Batch[row.Row] {
	key := int64(epoch % 10)
	line := func(version uint64) row.Row { return fixture.line(key, fmt.Sprintf("name-%d", version)) }
	var changes zset.Batch[row.Row]
	if epoch > 10 {
		changes = append(changes, zset.Change[row.Row]{Row: line(epoch - 10), Weight: -1})
	}
	return append(changes, zset.Change[row.Row]{Row: line(epoch), Weight: 1})
}

// movingClock is the copy's clock, moved by the test.
type movingClock struct {
	guard  sync.Mutex
	moment time.Time
}

func (clock *movingClock) now() time.Time {
	clock.guard.Lock()
	defer clock.guard.Unlock()
	return clock.moment
}

func (clock *movingClock) advance(period time.Duration) {
	clock.guard.Lock()
	defer clock.guard.Unlock()
	clock.moment = clock.moment.Add(period)
}

// The checkpoint as parquet-go reads it: the fields a reader needs.
type checkpointRow struct {
	Txn *struct {
		AppID   *string `parquet:"appId,optional"`
		Version *int64  `parquet:"version,optional"`
	} `parquet:"txn,optional"`
	Add *struct {
		Path            *string           `parquet:"path,optional"`
		PartitionValues map[string]string `parquet:"partitionValues,optional"`
		Size            *int64            `parquet:"size,optional"`
		Stats           *string           `parquet:"stats,optional"`
	} `parquet:"add,optional"`
	Remove *struct {
		Path              *string `parquet:"path,optional"`
		DeletionTimestamp *int64  `parquet:"deletionTimestamp,optional"`
	} `parquet:"remove,optional"`
	MetaData *struct {
		TableID          *string           `parquet:"id,optional"`
		SchemaString     *string           `parquet:"schemaString,optional"`
		PartitionColumns []string          `parquet:"partitionColumns,optional,list"`
		Configuration    map[string]string `parquet:"configuration,optional"`
		Format           *struct {
			Provider *string `parquet:"provider,optional"`
		} `parquet:"format,optional"`
	} `parquet:"metaData,optional"`
	Protocol *struct {
		MinReaderVersion *int32 `parquet:"minReaderVersion,optional"`
		MinWriterVersion *int32 `parquet:"minWriterVersion,optional"`
	} `parquet:"protocol,optional"`
}

// deltaView is the copy as a Delta reader opens it.
type deltaView struct {
	version int64
	files   []string // the live data files
	rows    map[row.Row]int64
	epoch   int64 // the txn version of the copy's appId
}

func readObjectBytes(t *testing.T, bucket storage.Bucket, key string) []byte {
	t.Helper()
	reader, err := bucket.Open(t.Context(), key)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return data
}

// openDelta opens the copy at location the way a Delta reader does. It
// starts from the checkpoint _last_checkpoint names, which must exist,
// and also from the newest checkpoint in the listing, and fails unless
// both give the same table. With no checkpoint it starts at version 0.
// It fails on a gap in the log after the checkpoint, a live file that is
// missing, and a checkpoint without protocol or metaData.
func (fixture maintenanceFixture) openDelta(t *testing.T, location string) deltaView {
	t.Helper()
	bucket, err := storage.Open(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	commits := map[int64]bool{}
	var checkpoints []int64
	hint := int64(-1)
	for info, err := range bucket.List(t.Context(), "_delta_log/") {
		if err != nil {
			t.Fatal(err)
		}
		name := strings.TrimPrefix(info.Key, "_delta_log/")
		switch {
		case name == "_last_checkpoint":
			var named struct{ Version int64 }
			if err := json.Unmarshal(readObjectBytes(t, bucket, info.Key), &named); err != nil {
				t.Fatalf("_last_checkpoint: %v", err)
			}
			hint = named.Version
		case strings.HasSuffix(name, ".checkpoint.parquet"):
			version, err := strconv.ParseInt(strings.TrimSuffix(name, ".checkpoint.parquet"), 10, 64)
			if err != nil {
				t.Fatalf("checkpoint name %s", name)
			}
			checkpoints = append(checkpoints, version)
		case strings.HasSuffix(name, ".json"):
			version, err := strconv.ParseInt(strings.TrimSuffix(name, ".json"), 10, 64)
			if err != nil {
				t.Fatalf("log entry name %s", name)
			}
			commits[version] = true
		default:
			t.Fatalf("the log holds %s", info.Key)
		}
	}
	if len(commits) == 0 {
		t.Fatal("the copy has no log entry")
	}
	latest := slices.Max(slices.Collect(maps.Keys(commits)))
	starts := []int64{-1}
	if len(checkpoints) > 0 {
		starts = []int64{slices.Max(checkpoints)}
	}
	if hint >= 0 {
		if !slices.Contains(checkpoints, hint) {
			t.Fatalf("_last_checkpoint names version %d, and there is no checkpoint of it (checkpoints %v)", hint, checkpoints)
		}
		starts = append(starts, hint)
	}
	var views []deltaView
	for _, start := range starts {
		live := map[string]bool{}
		txn := int64(-1)
		hasProtocol, hasMetaData := false, false
		if start >= 0 {
			data := readObjectBytes(t, bucket, fmt.Sprintf("_delta_log/%020d.checkpoint.parquet", start))
			records, err := parquetgo.Read[checkpointRow](bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("checkpoint %d: %v", start, err)
			}
			for _, record := range records {
				switch {
				case record.Add != nil:
					if record.Add.Path == nil || record.Add.Size == nil {
						t.Fatalf("checkpoint %d: an add without a path or size", start)
					}
					live[*record.Add.Path] = true
				case record.Txn != nil:
					if *record.Txn.AppID == "stream:shop/orders" {
						txn = *record.Txn.Version
					}
				case record.Protocol != nil:
					hasProtocol = *record.Protocol.MinReaderVersion == 1 && *record.Protocol.MinWriterVersion == 2
				case record.MetaData != nil:
					hasMetaData = record.MetaData.SchemaString != nil && *record.MetaData.Format.Provider == "parquet"
				}
			}
			if !hasProtocol || !hasMetaData {
				t.Fatalf("checkpoint %d has no protocol or metaData", start)
			}
		}
		for version := start + 1; version <= latest; version++ {
			if !commits[version] {
				t.Fatalf("the log has a gap at version %d (from checkpoint %d to %d)", version, start, latest)
			}
			for line := range strings.Lines(string(readObjectBytes(t, bucket, fmt.Sprintf("_delta_log/%020d.json", version)))) {
				var action struct {
					Add    *struct{ Path string } `json:"add"`
					Remove *struct{ Path string } `json:"remove"`
					Txn    *struct {
						AppID   string `json:"appId"`
						Version int64  `json:"version"`
					} `json:"txn"`
					Protocol *json.RawMessage `json:"protocol"`
					MetaData *json.RawMessage `json:"metaData"`
				}
				if err := json.Unmarshal([]byte(line), &action); err != nil {
					t.Fatalf("version %d: %v", version, err)
				}
				switch {
				case action.Add != nil:
					live[action.Add.Path] = true
				case action.Remove != nil:
					delete(live, action.Remove.Path)
				case action.Txn != nil:
					txn = action.Txn.Version
				case action.Protocol != nil:
					hasProtocol = true
				case action.MetaData != nil:
					hasMetaData = true
				}
			}
		}
		if !hasProtocol || !hasMetaData {
			t.Fatalf("from version %d the log has no protocol or metaData", start)
		}
		view := deltaView{version: latest, files: slices.Sorted(maps.Keys(live)), rows: map[row.Row]int64{}, epoch: txn}
		for _, path := range view.files {
			data := readObjectBytes(t, bucket, path)
			for _, line := range fixture.read(t, data) {
				view.rows[line]++
			}
		}
		views = append(views, view)
	}
	for _, view := range views[1:] {
		if !slices.Equal(view.files, views[0].files) {
			t.Fatalf("from _last_checkpoint the copy has files\n%v\nand from the newest checkpoint\n%v", view.files, views[0].files)
		}
	}
	if got := copyContents(t, location); !maps.Equal(got, views[0].rows) {
		t.Fatalf("this package's Delta reader reads the copy as\n%v\nand a reader from the checkpoint as\n%v", got, views[0].rows)
	}
	return views[0]
}

// tableAt reads the rows of the table at an epoch.
func tableAt(t *testing.T, location string, writerID table.WriterID, epoch uint64) zset.Batch[row.Row] {
	t.Helper()
	snapshot, err := table.Read(t.Context(), location, table.AtEpoch(writerID, epoch))
	if err != nil {
		t.Fatal(err)
	}
	return snapshot.Rows
}

// copyKeys lists every object of the copy.
func copyKeys(t *testing.T, location string) []string {
	t.Helper()
	bucket, err := storage.Open(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for info, err := range bucket.List(t.Context(), "") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	return keys
}

// commitCopy runs the copy's commit of an epoch as the engine does: in a
// sync group, whose writes are ordered, then flushed.
func (fixture maintenanceFixture) commitCopy(t *testing.T, sink *deltacopy.Sink, epoch uint64) error {
	t.Helper()
	group := storage.NewSyncGroup()
	ctx := group.Ordered(t.Context())
	if err := sink.Commit(ctx, epoch, dataflow.RowBatch{Schema: fixture.schema, Rows: fixture.changes(epoch)}); err != nil {
		return err
	}
	return group.Flush(t.Context())
}

// The commit that writes a checkpoint, cuts the log and deletes old data
// files survives a crash at each of its writes and deletes, as a kill, a
// power loss and a power loss with a torn write. Before the restart,
// DuckDB, delta-rs and this test read the copy as the table at the epoch
// before or at the epoch of the commit; after it, at the epoch of the
// commit. A copy recovered from any crash then ends, three commits later,
// with exactly the objects of a copy that never crashed: the restart
// leaves nothing behind that the maintenance does not delete.
func TestTheDeltaCopyMaintenanceSurvivesACrashAtEveryStep(t *testing.T) {
	t.Run("flat", flatFixture.crashMaintenance)
	t.Run("nested", nestedFixture.crashMaintenance)
}

func (fixture maintenanceFixture) crashMaintenance(t *testing.T) {
	writerID := table.WriterID{Pipeline: "shop", Table: "orders"}
	location := filepath.Join(t.TempDir(), "table")
	writer, err := table.OpenWriter(t.Context(), location, writerID)
	if err != nil {
		t.Fatal(err)
	}
	const tested, last = 10, 13
	for epoch := uint64(1); epoch <= last; epoch++ {
		if _, _, err := writer.CommitRows(t.Context(), epoch, fixture.schema, fixture.changes(epoch)); err != nil {
			t.Fatal(err)
		}
	}
	store := crashfs.New()
	clock := &movingClock{moment: time.Now()}
	config := deltacopy.Config{Table: location, Writer: writerID, Location: store.URL("copy"), FileRows: 2, Clock: clock.now,
		Maintenance: deltacopy.Maintenance{CheckpointInterval: 3, FileRetention: time.Hour, LogRetention: time.Hour}}
	sink := deltacopy.New(config)
	for epoch := uint64(1); epoch < tested; epoch++ {
		if epoch == 8 {
			// Every data file removed so far, and every log entry, is now
			// past its retention.
			clock.advance(2 * time.Hour)
		}
		if err := fixture.commitCopy(t, sink, epoch); err != nil {
			t.Fatal(err)
		}
	}
	mark := store.Mark()
	if err := fixture.commitCopy(t, sink, tested); err != nil {
		t.Fatal(err)
	}
	end := store.Len()
	trace := store.Trace(mark, end)
	t.Logf("the maintenance commit wrote:\n%s", trace)
	for _, step := range []string{"checkpoint.parquet", "_last_checkpoint", "snapshot-", "delete"} {
		if !strings.Contains(trace, step) {
			t.Fatalf("the commit has no %q step; the test does not test it", step)
		}
	}
	for epoch := uint64(tested + 1); epoch <= last; epoch++ {
		if err := fixture.commitCopy(t, sink, epoch); err != nil {
			t.Fatal(err)
		}
	}
	clean := copyKeys(t, config.Location)
	before, after := tableAt(t, location, writerID, tested-1), tableAt(t, location, writerID, tested)
	want := zset.ToMap(after)
	images := os.Getenv(fixture.images)

	variants := []struct {
		model crashfs.Model
		tear  bool
	}{{crashfs.Kill, false}, {crashfs.PowerLoss, false}, {crashfs.PowerLoss, true}}
	for at := mark; at <= end; at++ {
		for _, variant := range variants {
			name := fmt.Sprintf("maintenance_at_%d_%s", at-mark, variant.model)
			if variant.tear {
				name += "_torn"
			}
			t.Run(name, func(t *testing.T) {
				crashed := store.Image(at, variant.model, variant.tear)
				copied := crashed.URL("copy")
				view := fixture.openDelta(t, copied)
				if got := view.rows; !maps.Equal(got, zset.ToMap(before)) && !maps.Equal(got, want) {
					t.Fatalf("the copy after the crash holds %v", got)
				}
				if images != "" {
					saveImage(t, filepath.Join(images, name+"_crashed"), copied, fixture.schema, before, after)
				}
				restarted := config
				restarted.Location = copied
				for range 2 { // the run after the restart, and one after that
					if err := fixture.commitCopy(t, deltacopy.New(restarted), tested); err != nil {
						t.Fatalf("the run after the restart: %v", err)
					}
				}
				view = fixture.openDelta(t, copied)
				if !maps.Equal(view.rows, want) || view.version != 9 || view.epoch != tested {
					t.Fatalf("the copy after the recovery: version %d, epoch %d, rows %v", view.version, view.epoch, view.rows)
				}
				if images != "" {
					saveImage(t, filepath.Join(images, name+"_recovered"), copied, fixture.schema, after)
				}
				sink := deltacopy.New(restarted)
				for epoch := uint64(tested + 1); epoch <= last; epoch++ {
					if err := fixture.commitCopy(t, sink, epoch); err != nil {
						t.Fatal(err)
					}
				}
				if got := copyKeys(t, copied); !slices.Equal(got, clean) {
					t.Fatalf("three commits after the recovery the copy holds\n%s\nand a copy that never crashed\n%s",
						strings.Join(got, "\n"), strings.Join(clean, "\n"))
				}
				if view := fixture.openDelta(t, copied); !maps.Equal(view.rows, zset.ToMap(tableAt(t, location, writerID, last))) {
					t.Fatalf("the copy at epoch %d holds %v", last, view.rows)
				}
			})
		}
	}
}

// Over many commits with checkpoints, a full refresh and the clean-up,
// the copy reads as the table after every commit, and its folder stays
// bounded: the objects and bytes of the second half of the run are no
// more than those of the first. The clock moves 20 minutes a commit,
// against a file retention of an hour and a log retention of two.
func TestTheDeltaCopyStaysBoundedOverManyCommits(t *testing.T) {
	fixture := flatFixture
	writerID := table.WriterID{Pipeline: "shop", Table: "orders"}
	location := filepath.Join(t.TempDir(), "table")
	writer, err := table.OpenWriter(t.Context(), location, writerID)
	if err != nil {
		t.Fatal(err)
	}
	clock := &movingClock{moment: time.Now()}
	// Row groups of three actions: a checkpoint of this copy has several,
	// so DuckDB, delta-rs and this package read checkpoints in row groups.
	config := deltacopy.Config{Table: location, Writer: writerID, Location: filepath.Join(t.TempDir(), "copy"), FileRows: 2, Clock: clock.now,
		Maintenance: deltacopy.Maintenance{FileRetention: time.Hour, LogRetention: 2 * time.Hour, CheckpointGroupRows: 3}}
	sink := deltacopy.New(config)
	const commits, refreshAt = 160, 70
	images := os.Getenv(fixture.images)
	type footprint struct{ objects, bytes int64 }
	var sizes []footprint
	// A pipeline that follows the copy with this package's Delta reader:
	// it reads what each few commits changed, and starts again now and
	// then, from its offset, as a pipeline does after a restart.
	follower := newCopyFollower(t, config.Location)
	for epoch := uint64(1); epoch <= commits; epoch++ {
		clock.advance(20 * time.Minute)
		if _, _, err := writer.CommitRows(t.Context(), epoch, fixture.schema, fixture.changes(epoch)); err != nil {
			t.Fatal(err)
		}
		if epoch == refreshAt {
			if err := sink.Reset(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if err := fixture.commitCopy(t, sink, epoch); err != nil {
			t.Fatal(err)
		}
		bucket, err := storage.Open(t.Context(), config.Location)
		if err != nil {
			t.Fatal(err)
		}
		var size footprint
		for info, err := range bucket.List(t.Context(), "") {
			if err != nil {
				t.Fatal(err)
			}
			size.objects++
			size.bytes += info.Size
		}
		sizes = append(sizes, size)
		if epoch%3 == 0 {
			if epoch%9 == 0 {
				follower.restart()
			}
			if got, want := follower.follow(), zset.ToMap(tableAt(t, location, writerID, epoch)); !maps.Equal(got, want) {
				t.Fatalf("after epoch %d a pipeline that follows the copy holds %v, want %v", epoch, got, want)
			}
		}
		if epoch%10 == 5 || epoch == commits {
			view := fixture.openDelta(t, config.Location)
			if want := zset.ToMap(tableAt(t, location, writerID, epoch)); !maps.Equal(view.rows, want) {
				t.Fatalf("after epoch %d the copy holds %v, want %v", epoch, view.rows, want)
			}
			if images != "" && (epoch == 55 || epoch == 105 || epoch == commits) {
				saveImage(t, filepath.Join(images, fmt.Sprintf("long_run_epoch_%d", epoch)), config.Location, fixture.schema,
					tableAt(t, location, writerID, epoch))
			}
		}
	}
	peak := func(from, until int) footprint {
		var out footprint
		for _, size := range sizes[from:until] {
			out.objects, out.bytes = max(out.objects, size.objects), max(out.bytes, size.bytes)
		}
		return out
	}
	early, late := peak(20, 90), peak(90, commits)
	t.Logf("peak objects and bytes: epochs 21-90 %+v, epochs 91-%d %+v", early, commits, late)
	if late.objects > early.objects || late.bytes > early.bytes {
		t.Fatalf("the copy grows: epochs 21-90 peak at %+v, epochs 91-%d at %+v", early, commits, late)
	}
	bucket, err := storage.Open(t.Context(), config.Location)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bucket.Stat(t.Context(), "_delta_log/00000000000000000000.json"); !errors.Is(err, storage.ErrNotExist) {
		t.Fatalf("version 0 is still in the log: %v", err)
	}
	var hint struct{ Version, Size int64 }
	if err := json.Unmarshal(readObjectBytes(t, bucket, "_delta_log/_last_checkpoint"), &hint); err != nil {
		t.Fatal(err)
	}
	data := readObjectBytes(t, bucket, fmt.Sprintf("_delta_log/%020d.checkpoint.parquet", hint.Version))
	file, err := parquetgo.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if groups, want := len(file.RowGroups()), int((hint.Size+2)/3); groups != want || groups < 2 || file.NumRows() != hint.Size {
		t.Fatalf("checkpoint %d: %d rows in %d row groups, want %d rows in %d", hint.Version, file.NumRows(), groups, hint.Size, want)
	}
}

// copyFollower reads a copy as a pipeline does: from its last offset to
// the newest, adding up the changes.
type copyFollower struct {
	test     *testing.T
	location string
	source   plan.Source
	offset   []byte
	rows     map[row.Row]int64
}

func newCopyFollower(t *testing.T, location string) *copyFollower {
	follower := &copyFollower{test: t, location: location, rows: map[row.Row]int64{}}
	follower.restart()
	return follower
}

// restart forgets everything but the offset.
func (follower *copyFollower) restart() {
	src, err := delta.New("copy", follower.location, nil)
	if err != nil {
		follower.test.Fatal(err)
	}
	follower.source = src
}

func (follower *copyFollower) follow() map[row.Row]int64 {
	test := follower.test
	test.Helper()
	latest, err := follower.source.Latest(test.Context(), follower.offset)
	if err != nil {
		test.Fatal(err)
	}
	batch, err := follower.source.Read(test.Context(), follower.offset, latest)
	if err != nil {
		test.Fatal(err)
	}
	for _, change := range batch.Rows {
		follower.rows[change.Row] += change.Weight
	}
	maps.DeleteFunc(follower.rows, func(_ row.Row, weight int64) bool { return weight == 0 })
	follower.offset = latest
	return follower.rows
}
