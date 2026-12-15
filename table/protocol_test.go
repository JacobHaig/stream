package table_test

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// latestCommit returns the newest commit in the log of the table at loc.
func latestCommit(t *testing.T, loc string) table.Commit {
	t.Helper()
	commits, err := table.Log(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	if len(commits) == 0 {
		t.Fatalf("the table at %s has no commits", loc)
	}
	return commits[len(commits)-1]
}

// appendRawCommit writes commit straight into the log of the table at loc,
// the way another build of stream would, without the checks this package
// makes on its way out.
func appendRawCommit(t *testing.T, loc string, commit table.Commit) {
	t.Helper()
	bucket, err := storage.Open(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(commit)
	if err != nil {
		t.Fatal(err)
	}
	key := fmt.Sprintf("_log/%020d.json", commit.Version)
	if err := bucket.PutIfAbsent(t.Context(), key, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
}

// nextCommit returns a commit that would follow the latest one of the
// table at loc and change nothing about it, for a test to give a protocol
// of its own and append with appendRawCommit.
func nextCommit(t *testing.T, loc string) table.Commit {
	t.Helper()
	last := latestCommit(t, loc)
	rows := int64(0)
	if last.Rows != nil {
		rows = *last.Rows
	}
	return table.Commit{
		Version:          last.Version + 1,
		TableID:          last.TableID,
		MinReaderVersion: table.SupportedReaderVersion,
		MinWriterVersion: table.SupportedWriterVersion,
		Timestamp:        time.Now().UTC(),
		Txn:              "protocoltest",
		Adds:             []table.AddFile{},
		Removes:          []string{},
		Rows:             &rows,
		SchemaVersion:    last.SchemaVersion,
	}
}

// Every commit records the protocol of this build, whatever wrote it: a
// typed or a dynamic commit, an empty one, and every kind of maintenance.
// A table this build writes is never mistaken for an older one.
func TestEveryCommitRecordsTheProtocol(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), nil)
		if err := table.Compact(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		mustCommit(t, writer, 4, zset.Batch[rec]{{Row: manyRows(0, 1)[0].Row, Weight: -1}})
		mustCommit(t, writer, 5, manyRows(10, 2))
		if _, err := table.Optimize(t.Context(), loc, table.TargetFileSize(1<<20)); err != nil {
			t.Fatal(err)
		}
		if _, err := table.Checkpoint(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		dynamic := loc + "-dynamic"
		commitRows(t, mustOpen(t, dynamic, writerA), 1, row.MustSchema(col("k", row.KindInt)),
			zset.Batch[row.Row]{{Row: row.Make(row.Int(1)), Weight: 1}})

		operations := map[string]bool{}
		for _, at := range []string{loc, dynamic} {
			commits, err := table.Log(t.Context(), at)
			if err != nil {
				t.Fatal(err)
			}
			for _, commit := range commits {
				operations[cmp.Or(commit.Operation, table.OperationWrite)] = true
				if commit.MinReaderVersion != table.SupportedReaderVersion || commit.MinWriterVersion != table.SupportedWriterVersion {
					t.Fatalf("%s version %d (%s) records protocol reader %d writer %d; want %d and %d",
						at, commit.Version, commit.Operation, commit.MinReaderVersion, commit.MinWriterVersion,
						table.SupportedReaderVersion, table.SupportedWriterVersion)
				}
			}
		}
		for _, operation := range []string{table.OperationWrite, table.OperationOptimize, table.OperationCheckpoint, table.OperationCompact} {
			if !operations[operation] {
				t.Fatalf("no commit of operation %q was checked: %v", operation, operations)
			}
		}
	})
}

// A table that asks for a newer reader than this build is refused, and the
// error says so rather than handing out rows read the wrong way.
func TestReadingRefusesATableThatNeedsANewerReader(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2))
		ahead := nextCommit(t, loc)
		ahead.MinReaderVersion = table.SupportedReaderVersion + 1
		appendRawCommit(t, loc, ahead)

		_, err := table.SnapshotBatch[rec](t.Context(), loc)
		if !errors.Is(err, table.ErrUnsupportedProtocol) {
			t.Fatalf("reading a table that needs reader %d gave %v; want ErrUnsupportedProtocol",
				ahead.MinReaderVersion, err)
		}
		for _, want := range []string{
			fmt.Sprintf("version %d", ahead.Version),
			fmt.Sprintf("protocol version %d", ahead.MinReaderVersion),
			fmt.Sprintf("reads version %d", table.SupportedReaderVersion),
		} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("the error %q does not say %q", err, want)
			}
		}
		// Every way in refuses, not just the snapshot.
		if _, err := table.Log(t.Context(), loc); !errors.Is(err, table.ErrUnsupportedProtocol) {
			t.Fatalf("Log gave %v; want ErrUnsupportedProtocol", err)
		}
		if _, err := table.Checkpoint(t.Context(), loc); !errors.Is(err, table.ErrUnsupportedProtocol) {
			t.Fatalf("Checkpoint gave %v; want ErrUnsupportedProtocol", err)
		}
		writer := mustOpen(t, loc, writerA)
		if _, _, err := writer.Commit(t.Context(), 9, changes(manyRows(50, 1))); !errors.Is(err, table.ErrUnsupportedProtocol) {
			t.Fatalf("committing gave %v; want ErrUnsupportedProtocol", err)
		}
	})
}

// A table that asks for a newer writer still reads, and refuses the write.
func TestWritingRefusesATableThatNeedsANewerWriter(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2))
		want := snapshotMap(t, loc)
		ahead := nextCommit(t, loc)
		ahead.MinWriterVersion = table.SupportedWriterVersion + 1
		appendRawCommit(t, loc, ahead)

		if got := snapshotMap(t, loc); !maps.Equal(got, want) {
			t.Fatalf("a table that only needs a newer writer should still read:\n got %v\nwant %v", got, want)
		}
		writer := mustOpen(t, loc, writerA)
		_, _, err := writer.Commit(t.Context(), 9, changes(manyRows(50, 1)))
		if !errors.Is(err, table.ErrUnsupportedProtocol) {
			t.Fatalf("committing to a table that needs writer %d gave %v; want ErrUnsupportedProtocol",
				ahead.MinWriterVersion, err)
		}
		if !strings.Contains(err.Error(), fmt.Sprintf("writes version %d", table.SupportedWriterVersion)) {
			t.Fatalf("the error %q does not say which writer version this build is", err)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, want) {
			t.Fatalf("the refused commit changed the table:\n got %v\nwant %v", got, want)
		}
	})
}

// writeOldTable writes by hand a table the way a build before protocol
// version 4 left it: a log entry that records the protocol version
// recorded (0 for none, as before the protocol existed) and a data file in
// JSON Lines, which this build no longer reads.
func writeOldTable(t *testing.T, loc string, recorded int) {
	t.Helper()
	bucket, err := storage.Open(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	lines := `{"w":1,"r":{"k":1,"v":"one"}}` + "\n" + `{"w":2,"r":{"k":2,"v":"two"}}` + "\n"
	path := "data/00000000000000000001-old.jsonl"
	if err := bucket.Put(t.Context(), path, strings.NewReader(lines)); err != nil {
		t.Fatal(err)
	}
	rows := int64(3)
	appendRawCommit(t, loc, table.Commit{
		Version:          1,
		TableID:          "oldtable",
		MinReaderVersion: recorded,
		MinWriterVersion: recorded,
		Timestamp:        time.Now().UTC(),
		Writer:           &writerA,
		Epoch:            1,
		Txn:              "old",
		Adds:             []table.AddFile{{Path: path, Rows: 2, Bytes: int64(len(lines))}},
		Removes:          []string{},
		DataChange:       true,
		RowsAdded:        rows,
		Rows:             &rows,
		Operation:        table.OperationWrite,
	})
}

// A table an older build wrote may hold JSON Lines data files, which this
// build no longer reads. Every way into it refuses with ErrOldFormat and
// says that a full refresh is needed; none hands out rows read the wrong
// way. Drop, which a full refresh runs, still works, and the table is
// written afresh after it.
func TestATableInAnOlderFormatIsRefused(t *testing.T) {
	for _, recorded := range []int{0, 2, table.SupportedReaderVersion - 1} {
		t.Run(fmt.Sprintf("protocol_%d", recorded), func(t *testing.T) {
			eachLocation(t, func(t *testing.T, loc string) {
				writeOldTable(t, loc, recorded)
				ctx := t.Context()
				refused := func(what string, err error) {
					t.Helper()
					if !errors.Is(err, table.ErrOldFormat) {
						t.Fatalf("%s on a table of protocol %d gave %v; want ErrOldFormat", what, recorded, err)
					}
					if !strings.Contains(err.Error(), "full refresh") {
						t.Fatalf("%s: the error %q does not say a full refresh is needed", what, err)
					}
				}
				rows, err := table.SnapshotBatch[rec](ctx, loc)
				refused("SnapshotBatch", err)
				if len(rows) != 0 {
					t.Fatalf("SnapshotBatch handed out %v from a refused table", rows)
				}
				_, _, err = table.RowSnapshot(ctx, loc)
				refused("RowSnapshot", err)
				_, _, _, _, err = table.RowPreview(ctx, loc, 10)
				refused("RowPreview", err)
				_, err = table.Log(ctx, loc)
				refused("Log", err)
				for _, err := range table.Changes[rec](ctx, loc, 0) {
					refused("Changes", err)
				}
				refused("Compact", table.Compact(ctx, loc))
				_, err = table.Optimize(ctx, loc)
				refused("Optimize", err)
				_, err = table.Checkpoint(ctx, loc)
				refused("Checkpoint", err)
				writer := mustOpen(t, loc, writerA)
				_, _, err = writer.LastEpoch(ctx)
				refused("LastEpoch", err)
				_, _, err = writer.Commit(ctx, 2, changes(manyRows(10, 1)))
				refused("Commit", err)

				// A full refresh drops the table and writes it again.
				if err := table.Drop(ctx, loc); err != nil {
					t.Fatal(err)
				}
				mustCommit(t, mustOpen(t, loc, writerA), 1, manyRows(0, 2))
				if got, want := snapshotMap(t, loc), zset.ToMap(manyRows(0, 2)); !maps.Equal(got, want) {
					t.Fatalf("after the drop the table holds %v; want %v", got, want)
				}
			})
		})
	}
}
