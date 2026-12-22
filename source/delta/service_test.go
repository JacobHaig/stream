//go:build integration

package delta_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/deltacopy"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/adls"
	"github.com/uhstray-io/stream/storage/s3"
	"github.com/uhstray-io/stream/table"
)

func TestServiceDeltaMinIO(t *testing.T) {
	endpoint := os.Getenv("STREAM_S3_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("scripts/test-services.sh sets STREAM_S3_TEST_ENDPOINT")
	}
	name := os.Getenv("STREAM_S3_TEST_BUCKET")
	if name == "" {
		name = "stream-test"
	}
	location := fmt.Sprintf("s3://%s/delta-%d", name, time.Now().UnixNano())
	ctx := storage.WithOpener(t.Context(), s3.Opener(s3.Config{Endpoint: endpoint, PathStyle: true}))
	folder := os.Getenv("STREAM_DELTA_MINIO_CASE")
	serviceCopy(t, ctx, location, 1000, folder)
	if folder != "" {
		if err := os.WriteFile(filepath.Join(folder, "url"), []byte(location), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestServiceDeltaAzurite(t *testing.T) {
	ctx, root := adls.AzuriteContainer(t)
	serviceCopy(t, ctx, root+"nested", 5000, "")
}

// Drive two sinks from one local table, restarting them at each checkpoint.
// The copy clock advances past both retentions without changing service time.
func serviceCopy(t *testing.T, ctx context.Context, location string, pageSize int, folder string) {
	writerID := table.WriterID{Pipeline: "shop", Table: "orders"}
	source := filepath.Join(t.TempDir(), "table")
	writer, err := table.OpenWriter(ctx, source, writerID)
	if err != nil {
		t.Fatal(err)
	}
	bucket, err := storage.Open(ctx, location)
	if err != nil {
		t.Fatal(err)
	}
	clock := &movingClock{moment: time.Now()}
	remote := deltacopy.Config{Table: source, Writer: writerID, Location: location, Clock: clock.now, FileRows: 2,
		Maintenance: deltacopy.Maintenance{CheckpointInterval: 10, FileRetention: time.Hour, LogRetention: 2 * time.Hour}}
	local := remote
	local.Location = deltacopy.Beside(source)
	sinks := []*deltacopy.Sink{deltacopy.New(local), deltacopy.New(remote)}
	var firstFile string
	const commits = 56
	for epoch := uint64(1); epoch <= commits; epoch++ {
		clock.advance(20 * time.Minute)
		changes := nestedFixture.changes(epoch)
		if _, _, err := writer.CommitRows(ctx, epoch, nestedFixture.schema, changes); err != nil {
			t.Fatal(err)
		}
		if epoch == 51 {
			// Put the next checkpoint and the tail of the log on a later page.
			fillLogPage(t, ctx, bucket, pageSize)
		}
		commit := func(sink *deltacopy.Sink) {
			t.Helper()
			group := storage.NewSyncGroup()
			if err := sink.Commit(group.Ordered(ctx), epoch, dataflow.RowBatch{Schema: nestedFixture.schema, Rows: changes}); err != nil {
				t.Fatalf("epoch %d: %v", epoch, err)
			}
			if err := group.Flush(ctx); err != nil {
				t.Fatal(err)
			}
		}
		for _, sink := range sinks {
			commit(sink)
		}
		if epoch == 1 {
			for info, err := range bucket.List(ctx, "part-") {
				if err != nil {
					t.Fatal(err)
				}
				firstFile = info.Key
				break
			}
			if firstFile == "" {
				t.Fatal("no data file after first commit")
			}
		}
		if epoch%10 == 1 || epoch == commits {
			sinks = []*deltacopy.Sink{deltacopy.New(local), deltacopy.New(remote)}
			commit(sinks[1]) // replay the same epoch from storage
			want := copyContents(t, local.Location)
			if got := copyContentsFrom(t, ctx, location); !maps.Equal(got, want) || len(want) != int(min(epoch, 10)) {
				t.Fatalf("epoch %d: remote %v, local %v", epoch, got, want)
			}
		}
	}
	if folder != "" {
		saveExpected(t, folder, nestedFixture.schema, tableAt(t, source, writerID, commits))
	}
	// With five checkpoints, version 40 is the settled cut. Version 50
	// must be usable with five more JSON commits and no earlier history.
	var keys []string
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			t.Fatal(err)
		}
		if len(keys) > 0 && info.Key <= keys[len(keys)-1] {
			t.Fatalf("listing out of order: %q after %q", info.Key, keys[len(keys)-1])
		}
		keys = append(keys, info.Key)
	}
	for _, key := range []string{
		firstFile,
		"_delta_log/00000000000000000039.json",
		"_delta_log/00000000000000000030.checkpoint.parquet",
		"_stream/snapshot-00000000000000000030.json",
	} {
		if _, err := bucket.Stat(ctx, key); !errors.Is(err, storage.ErrNotExist) || slices.Contains(keys, key) {
			t.Fatalf("expired %s still visible, stat: %v", key, err)
		}
	}
	for version := 40; version <= 55; version++ {
		key := fmt.Sprintf("_delta_log/%020d.json", version)
		if !slices.Contains(keys, key) {
			t.Fatalf("missing %s", key)
		}
	}
	for _, key := range []string{"_delta_log/00000000000000000050.json", "_delta_log/00000000000000000050.checkpoint.parquet"} {
		original := readObjectBytes(t, bucket, key)
		if err := bucket.PutIfAbsent(ctx, key, strings.NewReader("conflict")); !errors.Is(err, storage.ErrExists) {
			t.Fatalf("claim %s: %v", key, err)
		}
		if !bytes.Equal(original, readObjectBytes(t, bucket, key)) {
			t.Fatalf("%s changed on conflict", key)
		}
	}
}

// These ignored keys sort immediately before checkpoint 50. A reader or
// writer that stops after the first page will miss real commits.
func fillLogPage(t *testing.T, ctx context.Context, bucket storage.Bucket, count int) {
	var group sync.WaitGroup
	const workers = 8
	for worker := range workers {
		group.Go(func() {
			for index := worker; index < count; index += workers {
				key := fmt.Sprintf("_delta_log/00000000000000000050.%05d.tmp", index)
				if err := bucket.Put(ctx, key, strings.NewReader("")); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	group.Wait()
}
