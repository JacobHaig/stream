package deltacopy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// snapshotOf writes a snapshot of version with files and returns the
// bucket that holds it.
func snapshotOf(t *testing.T, version int64, files ...*fileAction) storage.Bucket {
	t.Helper()
	changed := map[string]*fileAction{}
	for _, file := range files {
		changed[string(file.path)] = file
	}
	var saved bytes.Buffer
	header := snapshotHeader{Format: snapshotFormat, Version: version, Protocol: &protocolAction{MinReaderVersion: 1, MinWriterVersion: 2}}
	if err := writeSnapshot(&saved, header, nil, changed, slices.Sorted(maps.Keys(changed)), math.MinInt64); err != nil {
		t.Fatal(err)
	}
	bucket := storage.NewMem()
	if err := bucket.Put(t.Context(), snapshotKey(version), &saved); err != nil {
		t.Fatal(err)
	}
	return bucket
}

// Every field of a file comes back as it was written, paths and stats
// that JSON escapes too, and the files come back sorted.
func TestASnapshotReadsBackWhatItHolds(t *testing.T) {
	stats := `{"numRecords":3,"note":"a \"quoted\" \\ value"}`
	files := []*fileAction{
		addFile(&addAction{Path: "part-b é \u2028.parquet", Size: 10, ModificationTime: -5, DataChange: true, Stats: &stats}),
		addFile(&addAction{Path: "part-a.parquet", PartitionValues: map[string]string{"day": "2026-12-22", "a\"b": ""}, Size: 0}),
		removeFile(&removeAction{Path: "part-c.parquet", DeletionTimestamp: ptr(int64(math.MaxInt64)), DataChange: true,
			ExtendedFileMetadata: ptr(false), Size: ptr(int64(math.MinInt64))}),
		removeFile(&removeAction{Path: "part-d.parquet"}),
	}
	bucket := snapshotOf(t, 7, files...)
	snapshot, err := openSnapshot(t.Context(), bucket, 7, math.MinInt64)
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	if snapshot.header.Protocol == nil || snapshot.header.Version != 7 {
		t.Fatalf("header %+v", snapshot.header)
	}
	want := []*fileAction{files[1], files[0], files[2], files[3]}
	for index := 0; ; index++ {
		file, more, err := snapshot.next()
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			if index != len(want) {
				t.Fatalf("%d files, want %d", index, len(want))
			}
			break
		}
		got := *file
		got.path, got.stats = slices.Clone(got.path), slices.Clone(got.stats)
		expected := *want[index]
		if len(expected.stats) == 0 {
			expected.stats = nil
		}
		if len(got.stats) == 0 {
			got.stats = nil
		}
		if !reflect.DeepEqual(got, expected) {
			t.Errorf("file %d:\n got %+v\nwant %+v", index, got, expected)
		}
	}
}

// A snapshot that is cut short, counts other files than it holds, is out
// of order, has a field this package does not write, or is of another
// format, is refused: the clean-up deletes what a snapshot does not name.
func TestADamagedSnapshotIsRefused(t *testing.T) {
	good := `{"format":2,"version":3,"protocol":null,"metaData":null,"txns":null}` + "\n" +
		`{"add":{"path":"part-1.parquet","size":1,"modificationTime":1,"dataChange":false}}` + "\n" +
		`{"remove":{"path":"part-2.parquet","deletionTimestamp":5,"dataChange":true}}` + "\n" +
		`{"end":2}` + "\n"
	lines := strings.SplitAfter(good, "\n")
	for _, test := range []struct{ name, content, problem string }{
		{"no end line", strings.Join(lines[:3], ""), "ends before its end line"},
		{"cut in a line", good[:len(good)-30], "ends before its end line"},
		{"wrong count", strings.Replace(good, `{"end":2}`, `{"end":3}`, 1), "counts 3"},
		{"out of order", strings.Replace(good, "part-2", "part-0", 1), "out of order"},
		{"twice", strings.Replace(good, "part-2", "part-1", 1), "out of order"},
		{"unknown field", strings.Replace(good, `"size":1,`, `"size":1,"tags":{},`, 1), `field "tags"`},
		{"no path", strings.Replace(good, `"path":"part-1.parquet",`, ``, 1), "no path"},
		{"other line", strings.Replace(good, `{"end":2}`, `{"cdc":{}}`, 1), "not an add"},
		{"a number that is not whole", strings.Replace(good, `"size":1`, `"size":1.5`, 1), "not a whole number"},
		{"format 1", `{"format":1,"version":3,"adds":[]}`, "format 1, and this stream reads format 2"},
		{"not a snapshot", `[]`, "not a snapshot"},
		{"another version", strings.Replace(good, `"version":3`, `"version":4`, 1), "holds version 4"},
	} {
		t.Run(test.name, func(t *testing.T) {
			bucket := storage.NewMem()
			if err := bucket.Put(t.Context(), snapshotKey(3), strings.NewReader(test.content)); err != nil {
				t.Fatal(err)
			}
			err := readAll(t, bucket)
			if err == nil || !strings.Contains(err.Error(), test.problem) {
				t.Fatalf("got %v, want an error with %q", err, test.problem)
			}
		})
	}
	bucket := storage.NewMem()
	if err := bucket.Put(t.Context(), snapshotKey(3), strings.NewReader(good)); err != nil {
		t.Fatal(err)
	}
	if err := readAll(t, bucket); err != nil {
		t.Fatal(err)
	}
}

func readAll(t *testing.T, bucket storage.Bucket) error {
	snapshot, err := openSnapshot(t.Context(), bucket, 3, 0)
	if err != nil {
		return err
	}
	defer snapshot.Close()
	for {
		_, more, err := snapshot.next()
		if err != nil || !more {
			return err
		}
	}
}

// A new snapshot is the old one with the changes of the log entries after
// it in place, by path, less the tombstones that expired.
func TestASnapshotMergesTheEntriesAfterIt(t *testing.T) {
	old := func(path string) *fileAction { return addFile(&addAction{Path: path, Size: 1, ModificationTime: 1}) }
	bucket := snapshotOf(t, 0, old("part-1.parquet"), old("part-3.parquet"), old("part-5.parquet"),
		removeFile(&removeAction{Path: "part-7.parquet", DeletionTimestamp: ptr(int64(10))}),
		removeFile(&removeAction{Path: "part-8.parquet", DeletionTimestamp: ptr(int64(100))}))
	entry := strings.Join([]string{
		`{"txn":{"appId":"stream:a/b","version":4}}`,
		`{"remove":{"path":"part-3.parquet","deletionTimestamp":200,"dataChange":true}}`,
		`{"add":{"path":"part-0.parquet","size":2,"modificationTime":2,"dataChange":true}}`,
		`{"add":{"path":"part-4.parquet","size":2,"modificationTime":2,"dataChange":true}}`,
		`{"add":{"path":"part-9.parquet","size":2,"modificationTime":2,"dataChange":true}}`,
		`{"commitInfo":{"timestamp":2,"stream":{"files":[` + strings.Repeat(`{"path":"part-x.parquet"},`, 30000) + `{}]}}}`,
	}, "\n")
	if err := bucket.Put(t.Context(), logKey(1), strings.NewReader(entry)); err != nil {
		t.Fatal(err)
	}
	base, err := buildSnapshot(t.Context(), bucket, []int64{0}, 1, 50)
	if err != nil || base != 0 {
		t.Fatalf("base %d, %v", base, err)
	}
	got, err := readSnapshot(t.Context(), bucket, 1)
	if err != nil {
		t.Fatal(err)
	}
	if adds := addPaths(got); !slices.Equal(adds, []string{"part-0.parquet", "part-1.parquet", "part-4.parquet", "part-5.parquet", "part-9.parquet"}) {
		t.Errorf("adds %v", adds)
	}
	var removes []string
	for _, remove := range got.Removes {
		removes = append(removes, remove.Path)
	}
	if !slices.Equal(removes, []string{"part-3.parquet", "part-8.parquet"}) {
		t.Errorf("removes %v: part-7 expired at 50", removes)
	}
	if got.Protocol == nil || len(got.Txns) != 1 || got.Txns[0].Version != 4 {
		t.Errorf("header %+v", got.snapshotHeader)
	}
}

// The clean-up compares the listing with the snapshot as both are read,
// and deletes as it lists: every unnamed old file goes, and every named
// one stays.
func TestTheCleanUpDeletesAsItLists(t *testing.T) {
	var files []*fileAction
	bucket := storage.NewMem()
	var orphans, named []string
	for index := range 3007 {
		key := fmt.Sprintf("part-%06d.parquet", index)
		switch index % 3 {
		case 0:
			files = append(files, addFile(&addAction{Path: key, Size: 1}))
			named = append(named, key)
		case 1:
			files = append(files, removeFile(&removeAction{Path: key, DeletionTimestamp: ptr(int64(math.MaxInt64))}))
			named = append(named, key)
		default:
			orphans = append(orphans, key)
		}
	}
	snapshot := snapshotOf(t, 4, files...)
	data, err := readObject(t.Context(), snapshot, snapshotKey(4))
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range append([]string{snapshotKey(4), "part-dir/part-1.parquet"}, append(orphans, named...)...) {
		content := []byte(nil)
		if key == snapshotKey(4) {
			content = data
		}
		if err := bucket.Put(t.Context(), key, bytes.NewReader(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := deleteDataFiles(t.Context(), bucket, 4, time.Now().Add(time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	var left []string
	for info, err := range bucket.List(t.Context(), "part-") {
		if err != nil {
			t.Fatal(err)
		}
		left = append(left, info.Key)
	}
	want := slices.Sorted(slices.Values(append(named, "part-dir/part-1.parquet")))
	if !slices.Equal(left, want) {
		t.Fatalf("%d files left, want the %d named ones", len(left), len(want))
	}
}

// A write that fails stores nothing; a put that fails stops the writer.
func TestAStreamedPutIsWholeOrAbsent(t *testing.T) {
	bucket := storage.NewMem()
	broken := errors.New("broken")
	_, err := putStream(t.Context(), bucket.Put, "object", func(out io.Writer) error {
		if _, err := out.Write(bytes.Repeat([]byte("x"), 1<<20)); err != nil {
			return err
		}
		return broken
	})
	if !errors.Is(err, broken) {
		t.Fatalf("got %v", err)
	}
	if _, err := bucket.Stat(t.Context(), "object"); !errors.Is(err, storage.ErrNotExist) {
		t.Fatalf("a failed write stored the object: %v", err)
	}
	if err := bucket.Put(t.Context(), "taken", strings.NewReader("first")); err != nil {
		t.Fatal(err)
	}
	finished, err := putStream(t.Context(), bucket.PutIfAbsent, "taken", func(out io.Writer) error {
		_, err := out.Write([]byte("second"))
		return err
	})
	if !errors.Is(err, storage.ErrExists) {
		t.Fatalf("got %v, %v", finished, err)
	}
	refused := errors.New("refused")
	finished, err = putStream(t.Context(), func(context.Context, string, io.Reader) error { return refused }, "never", func(out io.Writer) error {
		for {
			if _, err := out.Write(make([]byte, 1<<16)); err != nil {
				return err
			}
		}
	})
	if finished || !errors.Is(err, refused) {
		t.Fatalf("got %v, %v", finished, err)
	}
}

// A maintenance whose replay of the log does not hold a live file the
// copy holds deletes nothing, and says so.
func TestTheCleanUpNeedsEveryLiveFileInTheReplay(t *testing.T) {
	ctx := t.Context()
	bucket := storage.NewMem()
	moment := time.Now().Add(3 * time.Hour)
	sink := New(Config{Location: "mem://check", Writer: testWriter, Clock: func() time.Time { return moment },
		Maintenance: Maintenance{FileRetention: time.Hour}})
	state := copyState{found: true, writer: testWriter, epoch: 1, schema: "s",
		files: []liveFile{{Path: "part-1.parquet", Size: 1}, {Path: "part-2.parquet", Size: 1}}}
	entry := commitEntry(sink.config, copyState{}, state, commitChanges{metadata: true, schemaText: "{}", adds: state.files})
	for key, content := range map[string][]byte{logKey(0): entry, "part-1.parquet": nil, "part-2.parquet": nil, "part-9.parquet": nil} {
		if err := bucket.Put(ctx, key, bytes.NewReader(content)); err != nil {
			t.Fatal(err)
		}
	}
	held := state
	held.files = append(slices.Clone(state.files), liveFile{Path: "part-3.parquet", Size: 1})
	err := sink.maintain(ctx, bucket, held, -1)
	if err == nil || !strings.Contains(err.Error(), "does not hold the 3 live files") {
		t.Fatalf("got %v", err)
	}
	if _, err := bucket.Stat(ctx, "part-9.parquet"); err != nil {
		t.Fatalf("a file was deleted: %v", err)
	}
	if err := sink.maintain(ctx, bucket, state, -1); err != nil {
		t.Fatal(err)
	}
	if _, err := bucket.Stat(ctx, "part-9.parquet"); !errors.Is(err, storage.ErrNotExist) {
		t.Fatalf("the unnamed old file is still there: %v", err)
	}
}
