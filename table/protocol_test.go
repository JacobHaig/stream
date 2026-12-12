package table_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/crashfs"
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
		Version:       last.Version + 1,
		TableID:       last.TableID,
		Timestamp:     time.Now().UTC(),
		Txn:           "protocoltest",
		Adds:          []table.AddFile{},
		Removes:       []string{},
		Rows:          &rows,
		SchemaVersion: last.SchemaVersion,
	}
}

// dropProtocol rewrites every log entry of the table at loc without its
// protocol fields, leaving everything else as it was: the log a build from
// before the protocol existed would have written.
func dropProtocol(t *testing.T, loc string) {
	t.Helper()
	ctx := t.Context()
	bucket, err := storage.Open(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for info, err := range bucket.List(ctx, "_log/") {
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(info.Key, ".json") {
			keys = append(keys, info.Key)
		}
	}
	for _, key := range keys {
		file, err := bucket.Open(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		var entry map[string]any
		err = json.NewDecoder(file).Decode(&entry)
		file.Close()
		if err != nil {
			t.Fatal(err)
		}
		delete(entry, "minReaderVersion")
		delete(entry, "minWriterVersion")
		data, err := json.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		if err := bucket.Put(ctx, key, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
}

// A table that uses no registered feature records no protocol at all, so
// its log entries are the ones this format always had.
func TestATableWithNoGatedFeatureRecordsNoProtocol(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2))
		commits, err := table.Log(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		for _, commit := range commits {
			if commit.MinReaderVersion != 0 || commit.MinWriterVersion != 0 {
				t.Fatalf("version %d records protocol reader %d writer %d; a plain typed commit should record none",
					commit.Version, commit.MinReaderVersion, commit.MinWriterVersion)
			}
		}
	})
}

// Writing a checkpoint that keeps retractions raises the table's protocol,
// and a checkpoint of a table with none leaves it alone.
func TestACheckpointThatKeepsRetractionsRaisesTheProtocol(t *testing.T) {
	t.Run("with retractions", func(t *testing.T) {
		eachLocation(t, func(t *testing.T, loc string) {
			writer := commitEach(t, loc, manyRows(0, 2), manyRows(2, 2))
			mustCommit(t, writer, 3, zset.Batch[rec]{{Row: manyRows(0, 1)[0].Row, Weight: -1}})
			if got := latestCommit(t, loc); got.MinReaderVersion != 0 {
				t.Fatalf("before the checkpoint version %d already records reader %d", got.Version, got.MinReaderVersion)
			}
			if _, err := table.Checkpoint(t.Context(), loc); err != nil {
				t.Fatal(err)
			}
			checkpoint := latestCommit(t, loc)
			if !checkpoint.Retractions {
				t.Fatalf("the checkpoint %+v does not record its retractions", checkpoint)
			}
			if checkpoint.MinReaderVersion < 2 || checkpoint.MinWriterVersion < 2 {
				t.Fatalf("the checkpoint records protocol reader %d writer %d; keeping retractions needs at least 2 of each",
					checkpoint.MinReaderVersion, checkpoint.MinWriterVersion)
			}
			// The raise sticks: the next commit carries it forward.
			nextWriter := mustOpen(t, loc, writerA)
			mustCommit(t, nextWriter, 4, manyRows(10, 2))
			after := latestCommit(t, loc)
			if after.MinReaderVersion != checkpoint.MinReaderVersion || after.MinWriterVersion != checkpoint.MinWriterVersion {
				t.Fatalf("the commit after the checkpoint records reader %d writer %d; want the checkpoint's %d and %d",
					after.MinReaderVersion, after.MinWriterVersion, checkpoint.MinReaderVersion, checkpoint.MinWriterVersion)
			}
		})
	})
	t.Run("without retractions", func(t *testing.T) {
		eachLocation(t, func(t *testing.T, loc string) {
			commitEach(t, loc, manyRows(0, 2), manyRows(2, 2))
			if _, err := table.Checkpoint(t.Context(), loc); err != nil {
				t.Fatal(err)
			}
			checkpoint := latestCommit(t, loc)
			if checkpoint.Retractions {
				t.Fatalf("the checkpoint %+v records retractions it does not have", checkpoint)
			}
			if checkpoint.MinReaderVersion != 0 || checkpoint.MinWriterVersion != 0 {
				t.Fatalf("a checkpoint with nothing to retract records protocol reader %d writer %d; it should raise nothing",
					checkpoint.MinReaderVersion, checkpoint.MinWriterVersion)
			}
		})
	})
}

// A dynamic table's commits raise the protocol: its rows are stored
// against a schema, and its data files are in the columnar block format
// that older builds cannot decode.
func TestDynamicCommitsRaiseTheProtocol(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		schema := row.MustSchema(col("k", row.KindInt))
		writer := mustOpen(t, loc, writerA)
		commitRows(t, writer, 1, schema, zset.Batch[row.Row]{
			{Row: row.Make(row.Int(1)), Weight: 1},
			{Row: row.Make(row.Int(2)), Weight: 1},
		})
		commit := latestCommit(t, loc)
		if commit.MinReaderVersion < 3 || commit.MinWriterVersion < 3 {
			t.Fatalf("a dynamic commit records protocol reader %d writer %d; block format data files need at least 3 of each",
				commit.MinReaderVersion, commit.MinWriterVersion)
		}
		// It is still readable here, which is what the number claims.
		if _, _, err := table.RowSnapshot(t.Context(), loc); err != nil {
			t.Fatal(err)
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

// A table written before the protocol existed records none, and loads
// exactly as it did: the version it needs is only ever recorded going
// forward, never guessed from what the table already holds.
func TestATableWrittenBeforeTheProtocolStillLoads(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := commitEach(t, loc, manyRows(0, 2), manyRows(2, 2))
		mustCommit(t, writer, 3, zset.Batch[rec]{{Row: manyRows(0, 1)[0].Row, Weight: -1}})
		if _, err := table.Checkpoint(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		want := snapshotMap(t, loc)
		wantFeed := feed(t, loc)
		dropProtocol(t, loc)

		if got := latestCommit(t, loc); got.MinReaderVersion != 0 || got.MinWriterVersion != 0 {
			t.Fatalf("the rewritten log still records a protocol: %+v", got)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, want) {
			t.Fatalf("a table with no protocol recorded reads differently:\n got %v\nwant %v", got, want)
		}
		if got := feed(t, loc); len(got) != len(wantFeed) {
			t.Fatalf("the change feed is %d commits, want %d", len(got), len(wantFeed))
		}
		// A writer carries on with it, and records nothing it does not use.
		next := mustOpen(t, loc, writerA)
		mustCommit(t, next, 4, manyRows(10, 2))
		if got := latestCommit(t, loc); got.MinReaderVersion != 0 {
			t.Fatalf("a plain commit on an old table records reader %d; want none", got.MinReaderVersion)
		}
	})
}

// Raising the protocol is one log entry claimed with PutIfAbsent, so a
// crash anywhere in the raising commit leaves the table either as it was
// or fully raised, and never loses the raise afterwards.
func TestRaisingTheProtocolIsCrashSafe(t *testing.T) {
	recorder := crashfs.New()
	loc := recorder.URL("tbl")
	writer := mustOpen(t, loc, writerA)
	for epoch := range uint64(4) {
		mustCommit(t, writer, epoch+1, manyRows(int(epoch)*2, 2))
	}
	// Take a row back, so the live files hold a retraction and the
	// checkpoint below has to raise the reader version to keep it.
	mustCommit(t, writer, 5, zset.Batch[rec]{{Row: manyRows(0, 1)[0].Row, Weight: -1}})
	want := snapshotMap(t, loc)
	before := latestCommit(t, loc)

	mark := recorder.Mark()
	if _, err := table.Checkpoint(t.Context(), loc); err != nil {
		t.Fatal(err)
	}
	end := recorder.Len()
	if end == mark {
		t.Fatal("the checkpoint wrote nothing; the matrix would prove nothing")
	}
	raised := latestCommit(t, loc)
	if raised.MinReaderVersion <= before.MinReaderVersion {
		t.Fatalf("the checkpoint recorded reader %d, no higher than the %d before it", raised.MinReaderVersion, before.MinReaderVersion)
	}
	t.Logf("the raising checkpoint wrote %d objects:\n%s", end-mark, recorder.Trace(mark, end))

	variants := []struct {
		model crashfs.Model
		tear  bool
	}{{crashfs.Kill, false}, {crashfs.PowerLoss, false}, {crashfs.PowerLoss, true}}
	for at := mark; at <= end; at++ {
		for _, variant := range variants {
			name := fmt.Sprintf("at_%d_%s", at-mark, variant.model)
			if variant.tear {
				name += "_torn"
			}
			t.Run(name, func(t *testing.T) {
				checkCrashedRaise(t, recorder.Image(at, variant.model, variant.tear).URL("tbl"), want, before, raised)
			})
		}
	}
}

// checkCrashedRaise checks one store a crash during the raising commit
// could have left behind. before and raised are the latest commit of the
// table before the checkpoint and after it.
func checkCrashedRaise(t *testing.T, loc string, want map[rec]int64, before, raised table.Commit) {
	t.Helper()
	// 1. The table reads, and holds what it held before the checkpoint.
	if got := snapshotMap(t, loc); !maps.Equal(got, want) {
		t.Fatalf("after the crash the contents are wrong:\n got %v\nwant %v", got, want)
	}
	// 2. The protocol is whole: a log entry is an ordered write, so the
	// raise either landed or did not, never half of it.
	last := latestCommit(t, loc)
	switch last.Version {
	case before.Version:
		if last.MinReaderVersion != before.MinReaderVersion || last.MinWriterVersion != before.MinWriterVersion {
			t.Fatalf("the commit before the checkpoint came back as reader %d writer %d; want %d and %d",
				last.MinReaderVersion, last.MinWriterVersion, before.MinReaderVersion, before.MinWriterVersion)
		}
	case raised.Version:
		if last.MinReaderVersion != raised.MinReaderVersion || last.MinWriterVersion != raised.MinWriterVersion {
			t.Fatalf("the raising checkpoint came back as reader %d writer %d; want %d and %d",
				last.MinReaderVersion, last.MinWriterVersion, raised.MinReaderVersion, raised.MinWriterVersion)
		}
		if !last.Checkpoint || !last.Retractions {
			t.Fatalf("the raising checkpoint came back as %+v", last)
		}
	default:
		t.Fatalf("the latest version after the crash is %d; want %d or %d", last.Version, before.Version, raised.Version)
	}
	// 3. A writer carries on, and never records less than the log already
	// holds: a crash cannot make the next commit lower the bar.
	writer := mustOpen(t, loc, writerA)
	mustCommit(t, writer, 6, manyRows(100, 2))
	next := latestCommit(t, loc)
	if next.MinReaderVersion < last.MinReaderVersion || next.MinWriterVersion < last.MinWriterVersion {
		t.Fatalf("the commit after the crash lowered the protocol to reader %d writer %d, from %d and %d",
			next.MinReaderVersion, next.MinWriterVersion, last.MinReaderVersion, last.MinWriterVersion)
	}
	after := maps.Clone(want)
	for stored, weight := range zset.ToMap(manyRows(100, 2)) {
		after[stored] += weight
	}
	if got := snapshotMap(t, loc); !maps.Equal(got, after) {
		t.Fatalf("the commit after the crash gave:\n got %v\nwant %v", got, after)
	}
	// 4. Checkpointing again finishes the job, and the raise is there.
	if _, err := table.Checkpoint(t.Context(), loc); err != nil {
		t.Fatalf("checkpoint again after the crash: %v", err)
	}
	done := latestCommit(t, loc)
	if done.MinReaderVersion < raised.MinReaderVersion || done.MinWriterVersion < raised.MinWriterVersion {
		t.Fatalf("the checkpoint after the crash records reader %d writer %d; want at least %d and %d",
			done.MinReaderVersion, done.MinWriterVersion, raised.MinReaderVersion, raised.MinWriterVersion)
	}
	if got := snapshotMap(t, loc); !maps.Equal(got, after) {
		t.Fatalf("the checkpoint after the crash changed the contents:\n got %v\nwant %v", got, after)
	}
}
