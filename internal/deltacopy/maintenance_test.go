package deltacopy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// The round trip of checkpoints through parquet-go and through the
// outside readers, and the crashes at each step of the maintenance, are
// tested in source/delta (copy_maintenance_test.go). These tests hold the
// rules: when a checkpoint is written, what it holds, and what the
// clean-up deletes and keeps.

// testClock is a clock a test moves.
type testClock struct {
	guard  sync.Mutex
	moment time.Time
}

func newClock() *testClock { return &testClock{moment: time.Now()} }

func (clock *testClock) now() time.Time {
	clock.guard.Lock()
	defer clock.guard.Unlock()
	return clock.moment
}

func (clock *testClock) advance(period time.Duration) {
	clock.guard.Lock()
	defer clock.guard.Unlock()
	clock.moment = clock.moment.Add(period)
}

// keys lists the objects of the copy.
func (pair *copied) keys() []string {
	pair.test.Helper()
	bucket, err := storage.Open(pair.test.Context(), pair.config.Location)
	if err != nil {
		pair.test.Fatal(err)
	}
	var out []string
	for info, err := range bucket.List(pair.test.Context(), "") {
		if err != nil {
			pair.test.Fatal(err)
		}
		out = append(out, info.Key)
	}
	return out
}

// snapshotContent is a whole snapshot file.
type snapshotContent struct {
	snapshotHeader
	Adds    []addAction
	Removes []removeAction
}

// readSnapshot reads the whole snapshot of version, with every tombstone.
func readSnapshot(ctx context.Context, bucket storage.Bucket, version int64) (snapshotContent, error) {
	snapshot, err := openSnapshot(ctx, bucket, version, math.MinInt64)
	if err != nil {
		return snapshotContent{}, err
	}
	defer snapshot.Close()
	out := snapshotContent{snapshotHeader: snapshot.header}
	for {
		file, more, err := snapshot.next()
		if err != nil || !more {
			return out, err
		}
		if !file.remove {
			add := addAction{Path: string(file.path), PartitionValues: file.partitionValues, Size: file.size,
				ModificationTime: file.modificationTime, DataChange: file.dataChange}
			if file.hasStats {
				add.Stats = ptr(string(file.stats))
			}
			out.Adds = append(out.Adds, add)
		} else {
			remove := removeAction{Path: string(file.path), PartitionValues: file.partitionValues, DataChange: file.dataChange}
			if file.hasDeletion {
				remove.DeletionTimestamp = ptr(file.deletionTimestamp)
			}
			if file.hasExtended {
				remove.ExtendedFileMetadata = ptr(file.extended)
			}
			if file.hasSize {
				remove.Size = ptr(file.size)
			}
			out.Removes = append(out.Removes, remove)
		}
	}
}

// snapshotAt reads the snapshot file of version.
func (pair *copied) snapshotAt(version int64) snapshotContent {
	pair.test.Helper()
	bucket, err := storage.Open(pair.test.Context(), pair.config.Location)
	if err != nil {
		pair.test.Fatal(err)
	}
	snapshot, err := readSnapshot(pair.test.Context(), bucket, version)
	if err != nil {
		pair.test.Fatal(err)
	}
	return snapshot
}

// update commits an epoch that changes the name of one row of ten, so
// that each commit removes one file and adds another.
func (pair *copied) update(epoch uint64) {
	pair.test.Helper()
	key := int64(epoch % 10)
	var changes []zset.Change[row.Row]
	if epoch > 10 {
		changes = append(changes, zset.Change[row.Row]{Row: line(key, nameAt(epoch-10)), Weight: -1})
	}
	changes = append(changes, zset.Change[row.Row]{Row: line(key, nameAt(epoch)), Weight: 1})
	pair.commit(epoch, changes...)
}

func nameAt(epoch uint64) string { return fmt.Sprintf("name-%d", epoch) }

// tryCommit is commit that returns the copy's error.
func (pair *copied) tryCommit(epoch uint64, changes ...zset.Change[row.Row]) error {
	pair.test.Helper()
	if _, _, err := pair.writer.CommitRows(pair.test.Context(), epoch, testSchema, changes); err != nil {
		pair.test.Fatal(err)
	}
	return pair.sink.Commit(pair.test.Context(), epoch, dataflow.RowBatch{Schema: testSchema, Rows: changes})
}

func addPaths(snapshot snapshotContent) []string {
	var out []string
	for _, add := range snapshot.Adds {
		out = append(out, add.Path)
	}
	return out
}

func checkpointVersions(keys []string) []int64 {
	var out []int64
	for _, key := range keys {
		if version, isCheckpoint := parseCheckpointKey(key); isCheckpoint {
			out = append(out, version)
		}
	}
	return out
}

// A checkpoint is written every interval versions. It holds the live
// files of its version, the protocol, the metaData and the txn, and
// _last_checkpoint names the newest one.
func TestACheckpointEveryInterval(t *testing.T) {
	pair := newCopied(t, Config{FileRows: 2, Maintenance: Maintenance{CheckpointInterval: 5}})
	for epoch := uint64(1); epoch <= 23; epoch++ {
		pair.update(epoch)
	}
	keys := pair.keys()
	if got := checkpointVersions(keys); !slices.Equal(got, []int64{5, 10, 15, 20}) {
		t.Fatalf("checkpoints at %v, want [5 10 15 20]", got)
	}
	var snapshots []int64
	for _, key := range keys {
		if version, isSnapshot := parseSnapshotKey(key); isSnapshot {
			snapshots = append(snapshots, version)
		}
	}
	if !slices.Equal(snapshots, []int64{15, 20}) {
		t.Errorf("snapshots at %v, want [15 20]: the newest and the one it was built from", snapshots)
	}
	entries := pair.log()
	if len(entries) != 23 {
		t.Fatalf("%d log entries, want 23: nothing is old enough to expire", len(entries))
	}
	snapshot := pair.snapshotAt(20)
	if got, want := addPaths(snapshot), live(entries[:21]); !slices.Equal(got, want) {
		t.Errorf("the checkpoint of version 20 holds\n%v\nwant the live files\n%v", got, want)
	}
	if snapshot.Protocol == nil || snapshot.MetaData == nil || snapshot.MetaData.TableID != tableID(testWriter) {
		t.Errorf("the checkpoint has no protocol or metaData: %+v", snapshot)
	}
	if len(snapshot.Txns) != 1 || snapshot.Txns[0].Version != 21 || snapshot.Txns[0].AppID != appID(testWriter) {
		t.Errorf("txns %+v, want epoch 21", snapshot.Txns)
	}
	var removed int
	for _, entry := range entries[:21] {
		removed += len(entry.removes)
	}
	if len(snapshot.Removes) != removed {
		t.Errorf("%d tombstones, want the %d files removed: none is older than the retention", len(snapshot.Removes), removed)
	}
	bucket, err := storage.Open(t.Context(), pair.config.Location)
	if err != nil {
		t.Fatal(err)
	}
	hint, err := readObject(t.Context(), bucket, lastCheckpointKey)
	if err != nil {
		t.Fatal(err)
	}
	var named struct{ Version, Size, NumOfAddFiles int64 }
	if err := json.Unmarshal(hint, &named); err != nil || named.Version != 20 || named.NumOfAddFiles != int64(len(snapshot.Adds)) ||
		named.Size != int64(2+len(snapshot.Txns)+len(snapshot.Adds)+len(snapshot.Removes)) {
		t.Errorf("_last_checkpoint %s: %v", hint, err)
	}
	parquetFile, err := readObject(t.Context(), bucket, checkpointKey(20))
	if err != nil || !bytes.HasPrefix(parquetFile, []byte("PAR1")) || !bytes.HasSuffix(parquetFile, []byte("PAR1")) {
		t.Fatalf("the checkpoint file is not Parquet: %v", err)
	}
	// A sink that starts again reads _last_checkpoint and writes the next
	// checkpoint at 25, not before.
	pair.sink = New(pair.config)
	pair.update(24)
	pair.update(25)
	if got := checkpointVersions(pair.keys()); !slices.Equal(got, []int64{5, 10, 15, 20}) {
		t.Fatalf("checkpoints at %v after version 24", got)
	}
	pair.update(26)
	if got := checkpointVersions(pair.keys()); !slices.Equal(got, []int64{5, 10, 15, 20, 25}) {
		t.Fatalf("checkpoints at %v after version 25", got)
	}
}

// The checkpoint bytes are the same on every run of the same log: a
// replay that finds one written keeps it, and the bytes do not depend on
// the order of maps.
func TestTheCheckpointIsTheSameEveryRun(t *testing.T) {
	header := snapshotHeader{Format: snapshotFormat, Version: 3,
		Protocol: &protocolAction{MinReaderVersion: 1, MinWriterVersion: 2},
		MetaData: &metaDataAction{TableID: "id", SchemaString: "{}", Configuration: map[string]string{"b": "2", "a": "1", "c": "3"}}}
	changed := map[string]*fileAction{}
	for index := range 9 {
		path := fmt.Sprintf("part-%d.parquet", index)
		if index%3 == 0 {
			changed[path] = removeFile(&removeAction{Path: path, Size: ptr(int64(index))})
		} else {
			changed[path] = addFile(&addAction{Path: path, PartitionValues: map[string]string{"y": "2", "x": "1"}, Size: 10})
		}
	}
	var saved bytes.Buffer
	if err := writeSnapshot(&saved, header, nil, changed, slices.Sorted(maps.Keys(changed)), 0); err != nil {
		t.Fatal(err)
	}
	bucket := storage.NewMem()
	if err := bucket.Put(t.Context(), snapshotKey(3), &saved); err != nil {
		t.Fatal(err)
	}
	var first []byte
	for run := range 5 {
		snapshot, err := openSnapshot(t.Context(), bucket, 3, 0)
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		stats, err := encodeCheckpoint(&out, snapshot, 2) // five row groups
		snapshot.Close()
		if err != nil {
			t.Fatal(err)
		}
		if stats.actions != 11 || stats.adds != 6 || stats.bytes != int64(out.Len()) {
			t.Fatalf("run %d counted %+v", run, stats)
		}
		if first == nil {
			first = out.Bytes()
		} else if !bytes.Equal(first, out.Bytes()) {
			t.Fatal("two runs wrote two different checkpoints")
		}
	}
}

func ptr[Value any](value Value) *Value { return &value }

// The clean-up deletes the data files that commits removed longer than
// the file retention ago, and keeps every file of the latest version and
// every file a commit inside the retention removed. Then, once the log
// entries are older than the log retention, it cuts the log at a
// checkpoint, and the log still opens there.
func TestTheCleanUpKeepsWhatAKeptVersionReads(t *testing.T) {
	clock := newClock()
	pair := newCopied(t, Config{FileRows: 2, Clock: clock.now,
		Maintenance: Maintenance{CheckpointInterval: 5, FileRetention: 2 * time.Hour, LogRetention: 3 * time.Hour}})
	for epoch := uint64(1); epoch <= 12; epoch++ {
		pair.update(epoch)
	}
	before := pair.keys()
	clock.advance(2*time.Hour + time.Minute)
	for epoch := uint64(13); epoch <= 16; epoch++ {
		pair.update(epoch)
	}
	// Version 15 (epoch 16) ran the maintenance: every file removed
	// before the clock moved is past the retention.
	entries := pair.log()
	present := map[string]bool{}
	for _, key := range pair.keys() {
		present[key] = true
	}
	for _, path := range live(entries) {
		if !present[path] {
			t.Errorf("the live file %s is gone", path)
		}
	}
	removedLate := map[string]bool{}
	for _, entry := range entries[12:] {
		for _, path := range entry.removes {
			removedLate[path] = true
			if !present[path] {
				t.Errorf("%s, removed after the clock moved, is gone: a reader of the version before still reads it", path)
			}
		}
	}
	liveNow := map[string]bool{}
	for _, path := range live(entries) {
		liveNow[path] = true
	}
	var deleted int
	for _, key := range before {
		if !isDataFile(key) {
			continue
		}
		if present[key] != (liveNow[key] || removedLate[key]) {
			t.Errorf("%s: present %v, live %v, removed late %v", key, present[key], liveNow[key], removedLate[key])
		}
		if !present[key] {
			deleted++
		}
	}
	if deleted == 0 {
		t.Fatal("the clean-up deleted no data file")
	}
	if len(entries) != 16 {
		t.Fatalf("%d log entries, want all 16: none is older than the log retention", len(entries))
	}

	// Past the log retention, the next maintenance cuts the log at the
	// newest checkpoint an earlier commit wrote: 15.
	clock.advance(3 * time.Hour)
	for epoch := uint64(17); epoch <= 21; epoch++ {
		pair.update(epoch)
	}
	keys := pair.keys()
	if got := checkpointVersions(keys); !slices.Equal(got, []int64{15, 20}) {
		t.Fatalf("checkpoints at %v, want [15 20]", got)
	}
	var versions []int64
	for _, key := range keys {
		if version, isCommit := parseLogKey(key); isCommit {
			versions = append(versions, version)
		}
	}
	if len(versions) == 0 || versions[0] != 15 || versions[len(versions)-1] != 20 || len(versions) != 6 {
		t.Fatalf("the log holds versions %v, want 15 to 20", versions)
	}
	// The log, opened at the checkpoint, has the files of the latest
	// state, and each of them is there.
	bucket, err := storage.Open(t.Context(), pair.config.Location)
	if err != nil {
		t.Fatal(err)
	}
	// Build the snapshot of version 20 again, from the checkpoint's
	// snapshot at 15 and the entries after it.
	if _, err := buildSnapshot(t.Context(), bucket, []int64{15}, 20, math.MinInt64); err != nil {
		t.Fatal(err)
	}
	replay, err := readSnapshot(t.Context(), bucket, 20)
	if err != nil {
		t.Fatal(err)
	}
	status, err := Latest(t.Context(), pair.config.Location)
	if err != nil || status.DeltaVersion != 20 || status.Epoch != 21 {
		t.Fatalf("Latest: %+v, %v", status, err)
	}
	current, err := readState(t.Context(), bucket)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := addPaths(replay), pathsOf(current.files); !slices.Equal(got, want) {
		t.Fatalf("the log from the checkpoint holds\n%v\nwant\n%v", got, want)
	}
	present = map[string]bool{}
	for _, key := range keys {
		present[key] = true
	}
	for _, path := range pathsOf(current.files) {
		if !present[path] {
			t.Errorf("the live file %s is gone", path)
		}
	}
}

// A data file no commit names, older than the retention, is deleted; a
// new one is kept, because a commit may be about to name it.
func TestAFileNoCommitNamesIsDeletedOnlyWhenOld(t *testing.T) {
	clock := newClock()
	pair := newCopied(t, Config{FileRows: 2, Clock: clock.now,
		Maintenance: Maintenance{CheckpointInterval: 2, FileRetention: time.Hour, LogRetention: time.Hour}})
	bucket, err := storage.Open(t.Context(), pair.config.Location)
	if err != nil {
		t.Fatal(err)
	}
	pair.update(1)
	orphan := "part-00009-00000000000000000099-feed.parquet"
	if err := bucket.Put(t.Context(), orphan, strings.NewReader("left by a crash")); err != nil {
		t.Fatal(err)
	}
	pair.update(2)
	pair.update(3) // version 2: a maintenance, with the orphan new
	if !slices.Contains(pair.keys(), orphan) {
		t.Fatal("a new file no commit names was deleted")
	}
	clock.advance(time.Hour + time.Minute)
	pair.update(4)
	pair.update(5) // version 4: a maintenance, with the orphan old
	if slices.Contains(pair.keys(), orphan) {
		t.Fatal("an old file no commit names was kept")
	}
}

// A snapshot of another format is refused, with an error that says what
// to do, never misread.
func TestASnapshotOfAnotherFormatIsRefused(t *testing.T) {
	pair := newCopied(t, Config{Maintenance: Maintenance{CheckpointInterval: 2}})
	bucket, err := storage.Open(t.Context(), pair.config.Location)
	if err != nil {
		t.Fatal(err)
	}
	pair.update(1)
	if err := bucket.Put(t.Context(), snapshotKey(0), strings.NewReader(`{"format":99,"version":0}`)); err != nil {
		t.Fatal(err)
	}
	pair.update(2)
	err = pair.tryCommit(3, zset.Change[row.Row]{Row: line(3, nameAt(3)), Weight: 1})
	if err == nil || !strings.Contains(err.Error(), "format 99") || !strings.Contains(err.Error(), "delete the copy") {
		t.Fatalf("got %v", err)
	}
}

func TestMaintenanceOf(t *testing.T) {
	got, err := MaintenanceOf(map[string]string{
		CheckpointIntervalProperty: " 25 ",
		FileRetentionProperty:      "interval 2 days",
		LogRetentionProperty:       "720h",
	})
	if err != nil || got != (Maintenance{CheckpointInterval: 25, FileRetention: 48 * time.Hour, LogRetention: 720 * time.Hour}) {
		t.Fatalf("got %+v, %v", got, err)
	}
	if got, err := MaintenanceOf(nil); err != nil || got.withDefaults() != (Maintenance{10, 7 * 24 * time.Hour, 30 * 24 * time.Hour, 1 << 14}) {
		t.Fatalf("defaults %+v, %v", got.withDefaults(), err)
	}
	for _, test := range []struct{ name, value, problem string }{
		{CheckpointIntervalProperty, "0", "1 or more"},
		{CheckpointIntervalProperty, "ten", "whole number"},
		{FileRetentionProperty, "interval 30 minutes", "below the shortest"},
		{FileRetentionProperty, "interval 1 fortnight", "unit"},
		{LogRetentionProperty, "soon", "interval 7 days"},
		{LogRetentionProperty, "interval 1 week", ""},
		{LogRetentionProperty, "INTERVAL 1 HOUR", ""},
	} {
		_, err := MaintenanceOf(map[string]string{test.name: test.value})
		switch {
		case test.problem == "" && err != nil:
			t.Errorf("%s = %q: %v", test.name, test.value, err)
		case test.problem != "" && (err == nil || !strings.Contains(err.Error(), test.problem)):
			t.Errorf("%s = %q: got %v, want an error with %q", test.name, test.value, err, test.problem)
		}
	}
}
