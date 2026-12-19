package observe_test

import (
	"context"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/storage"
)

// writePipelineLog writes the old shop runs as the event log of another
// pipeline. The reader names each event after the log it came from.
func writePipelineLog(t *testing.T, checkpoints, pipeline string) {
	t.Helper()
	folder := filepath.Join(checkpoints, pipeline, "events")
	if err := os.MkdirAll(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	for index, lines := range oldRuns {
		name := fmt.Sprintf("20261201T085959.000000000Z-%08d.jsonl", index+1)
		if err := os.WriteFile(filepath.Join(folder, name), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// Follow reads the log of a pipeline it was woken for, and leaves the
// others alone: the engine wakes it after every write, so a log nobody
// woke has nothing new. Reading every log on every poll made a service
// with many quiet pipelines list each of their logs every second.
func TestFollowReadsOnlyWokenLogs(t *testing.T) {
	checkpoints := t.TempDir()
	recorder := observe.NewRecorder(observe.Logger(quietLog()))
	source := observe.NewLogSource(recorder, checkpoints, observe.PollInterval(time.Millisecond))
	for _, pipeline := range []string{"busy", "quiet"} {
		if err := source.Add(t.Context(), pipeline); err != nil {
			t.Fatal(err)
		}
	}
	follow := make(chan struct{})
	go func() {
		defer close(follow)
		source.Follow(t.Context())
	}()
	writePipelineLog(t, checkpoints, "busy")
	writePipelineLog(t, checkpoints, "quiet")
	source.Wake("busy")

	deadline := time.Now().Add(10 * time.Second)
	for len(recorder.History("busy")) < len(oldHistory) {
		if time.Now().After(deadline) {
			t.Fatalf("the woken log was not read: %d updates", len(recorder.History("busy")))
		}
		time.Sleep(time.Millisecond)
	}
	// Many polls go by: none of them reads the log that was not woken.
	time.Sleep(50 * time.Millisecond)
	if got := len(recorder.History("quiet")); got != 0 {
		t.Fatalf("a log nobody woke was read: %d updates", got)
	}
	source.Wake("quiet")
	for len(recorder.History("quiet")) < len(oldHistory) {
		if time.Now().After(deadline) {
			t.Fatalf("the log was not read once woken: %d updates", len(recorder.History("quiet")))
		}
		time.Sleep(time.Millisecond)
	}
}

// SyncPipeline reads the named logs alone, and Sync reads them all.
func TestSyncPipelineReadsOnlyThatLog(t *testing.T) {
	checkpoints := t.TempDir()
	recorder := observe.NewRecorder(observe.Logger(quietLog()))
	source := observe.NewLogSource(recorder, checkpoints)
	for _, pipeline := range []string{"first", "second"} {
		if err := source.Add(t.Context(), pipeline); err != nil {
			t.Fatal(err)
		}
		writePipelineLog(t, checkpoints, pipeline)
	}
	if err := source.SyncPipeline(t.Context(), "first", "unknown"); err != nil {
		t.Fatal(err)
	}
	if first, second := len(recorder.History("first")), len(recorder.History("second")); first != len(oldHistory) || second != 0 {
		t.Fatalf("after reading first: first %d, second %d updates; want %d and 0", first, second, len(oldHistory))
	}
	if err := source.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if second := len(recorder.History("second")); second != len(oldHistory) {
		t.Fatalf("after Sync: second has %d updates, want %d", second, len(oldHistory))
	}
}

// blockingBucket holds every listing until release is closed.
type blockingBucket struct {
	storage.Bucket
	entered chan struct{}
	release chan struct{}
}

func (bucket *blockingBucket) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	select {
	case bucket.entered <- struct{}{}:
	default:
	}
	<-bucket.release
	return bucket.Bucket.List(ctx, prefix)
}

// A slow read of one log does not hold up the read of another. Pipelines
// whose updates end together each read their own log after the update,
// and one lock for every log made a thousand of them wait in line.
func TestSlowLogDoesNotDelayAnother(t *testing.T) {
	checkpoints := t.TempDir()
	recorder := observe.NewRecorder(observe.Logger(quietLog()))
	source := observe.NewLogSource(recorder, checkpoints)
	slow := &blockingBucket{entered: make(chan struct{}, 1), release: make(chan struct{})}
	defer close(slow.release)
	blocking := storage.WithOpener(t.Context(), func(ctx context.Context, url string) (storage.Bucket, error) {
		bucket, err := storage.OpenDefault(ctx, url)
		slow.Bucket = bucket
		return slow, err
	})
	if err := source.Add(blocking, "slow"); err != nil {
		t.Fatal(err)
	}
	if err := source.Add(t.Context(), "fast"); err != nil {
		t.Fatal(err)
	}
	writePipelineLog(t, checkpoints, "fast")
	go source.SyncPipeline(t.Context(), "slow")
	<-slow.entered
	done := make(chan error, 1)
	go func() { done <- source.SyncPipeline(t.Context(), "fast") }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("reading one log waited for a slow read of another")
	}
	if got := len(recorder.History("fast")); got != len(oldHistory) {
		t.Errorf("fast has %d updates, want %d", got, len(oldHistory))
	}
}
