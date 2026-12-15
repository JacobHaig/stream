package observe

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/storage"
)

// This file measures what it costs to build the run model from the event
// log at start, and holds the bounds that keep the cost from growing with
// the age of the lake.
//
// The shape of the log matters more than its size in bytes. The engine
// flushes after every committed epoch, and an object store cannot append,
// so a run of N epochs leaves N event files. Replaying it therefore costs
// N object reads, not one. That is why the recorder records how far the
// stored history has read the log: a restart reads the tail, not the
// whole lake.

// quietLogger keeps the warnings of a replay out of the test output.
func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// writeSyntheticLog writes the event log of one run of epochs epochs, in
// the layout the engine writes: one file per committed epoch, named
// <run>-<seq>.jsonl under events/. It returns the bytes it wrote.
func writeSyntheticLog(tb testing.TB, checkpointsURL, pipeline string, epochs int) int64 {
	tb.Helper()
	ctx := context.Background()
	root, err := storage.Open(ctx, checkpointsURL)
	if err != nil {
		tb.Fatal(err)
	}
	bucket, err := storage.Sub(root, pipeline)
	if err != nil {
		tb.Fatal(err)
	}
	base := time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
	run := base.Format("20060102T150405.000000000Z")
	seq := 0
	var written int64
	put := func(events []engine.Event) {
		seq++
		var buffer bytes.Buffer
		encoder := json.NewEncoder(&buffer)
		for _, event := range events {
			if err := encoder.Encode(event); err != nil {
				tb.Fatal(err)
			}
		}
		written += int64(buffer.Len())
		key := fmt.Sprintf("events/%s-%08d.jsonl", run, seq)
		if err := bucket.Put(ctx, key, &buffer); err != nil {
			tb.Fatal(err)
		}
	}
	put([]engine.Event{{Time: base, Pipeline: pipeline, Type: engine.EventRunStarted,
		Cause: CauseManual, Reason: "the service started", Message: "update"}})
	for epoch := 1; epoch <= epochs; epoch++ {
		at := base.Add(time.Duration(epoch) * time.Second)
		put([]engine.Event{
			{Time: at, Pipeline: pipeline, Type: engine.EventEpochPlanned, Epoch: uint64(epoch),
				Sources: []engine.SourceEvent{{Name: "raw", From: []byte(`{"files":[{"key":"a"}]}`), To: []byte(`{"files":[{"key":"a"},{"key":"b"}]}`)}}},
			{Time: at.Add(time.Millisecond), Pipeline: pipeline, Type: engine.EventEpochStarted, Epoch: uint64(epoch), Attempt: 1},
			committedEvent(pipeline, uint64(epoch), at.Add(300*time.Millisecond)),
		})
	}
	put([]engine.Event{{Time: base.Add(time.Duration(epochs+1) * time.Second), Pipeline: pipeline,
		Type: engine.EventRunCompleted, DurationMS: int64(epochs) * 1000}})
	return written
}

// committedEvent is an epoch_committed event of the size a small pipeline
// writes: a handful of nodes, the five stages, two tables with an
// expectation each, one source and the per-epoch process metrics.
func committedEvent(pipeline string, epoch uint64, at time.Time) engine.Event {
	nodes := make([]engine.NodeEvent, 0, 6)
	for id := range 6 {
		nodes = append(nodes, engine.NodeEvent{ID: id, Label: fmt.Sprintf("node %d", id), Rows: 100, RowsIn: 100,
			DurationUS: 120, DurationNS: 120000, StateBytes: 4096, StateRows: 500, StateRowsUpdated: 20})
	}
	stages := make([]engine.StageEvent, 0, 6)
	for _, name := range []string{"plan", "offset_log", "read", "compute", "write", "checkpoint"} {
		stages = append(stages, engine.StageEvent{Name: name, DurationMS: 2, DurationUS: 2000})
	}
	return engine.Event{Time: at, Pipeline: pipeline, Type: engine.EventEpochCommitted, Epoch: epoch, DurationMS: 300,
		Nodes: nodes, Stages: stages,
		Sources: []engine.SourceEvent{{Name: "raw", From: []byte(`{"files":[{"key":"a"}]}`),
			To: []byte(`{"files":[{"key":"a"},{"key":"b"}]}`), Rows: 100, Bytes: 8192, ReadNS: 400000}},
		Tables: []engine.TableEvent{
			{Name: "bronze", Rows: 100, Added: 100, Version: int64(epoch), Committed: true, DurationMS: 1, BytesWritten: 9000,
				BytesData: 8000, BytesLog: 1000, FilesAdded: 1, RowsTotal: int64(epoch) * 100,
				Expectations: []engine.ExpectationEvent{{Name: "has_id", Policy: "drop", Passed: 99, Failed: 1, Dropped: 1}}},
			{Name: "gold", Rows: 50, Added: 30, Removed: 20, Version: int64(epoch), Committed: true, DurationMS: 1, BytesWritten: 4000,
				BytesData: 3500, BytesLog: 500, FilesAdded: 1, RowsTotal: int64(epoch) * 30},
		},
		Metrics: &engine.EpochMetrics{HeapBytes: 50 << 20, MappedBytes: 120 << 20, AllocBytes: 2 << 20,
			AllocObjects: 20000, GCCycles: 1, GCPauseNS: 90000, CPUSeconds: 0.2, Goroutines: 12,
			InputRows: 100, EpochNS: 200_000_000, ProcessedRowsPerSec: 500},
	}
}

// replayAll builds a fresh model from the whole log and returns how long
// it took and how many events it read.
func replayAll(tb testing.TB, checkpointsURL, pipeline string) (time.Duration, int) {
	tb.Helper()
	recorder := NewRecorder(Persist(checkpointsURL), WithLogger(quietLogger()))
	recorder.Register(&PipelineInfo{Name: pipeline, Tables: []*TableInfo{
		{Name: "bronze", Kind: KindStreamingTable, Layer: "bronze"},
		{Name: "gold", Kind: KindMaterializedView, Layer: "silver"},
	}}, "manual")
	source := NewLogSource(recorder, checkpointsURL)
	ctx := context.Background()
	if err := source.Add(ctx, pipeline); err != nil {
		tb.Fatal(err)
	}
	start := time.Now()
	if err := source.Sync(ctx); err != nil {
		tb.Fatal(err)
	}
	took := time.Since(start)
	read := 0
	for _, update := range recorder.History(pipeline) {
		read += len(update.Epochs) + update.EpochsElided
	}
	return took, read
}

// TestReplayCostIsBounded holds the two properties that keep the start of
// a workspace from growing with the age of the lake: the model a replay
// builds is a bounded size whatever the log holds, and a restart that has
// the stored history reads only what the history does not already hold.
func TestReplayCostIsBounded(t *testing.T) {
	const epochs = 400
	dir := t.TempDir()
	writeSyntheticLog(t, dir, "shop", epochs)

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	recorder := NewRecorder(Persist(dir), WithLogger(quietLogger()))
	source := NewLogSource(recorder, dir)
	ctx := t.Context()
	if err := source.Add(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	if err := source.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)

	history := recorder.History("shop")
	if len(history) != 1 {
		t.Fatalf("replay built %d updates, want 1", len(history))
	}
	update := history[0]
	if update.LastEpoch != epochs {
		t.Errorf("last epoch = %d, want %d", update.LastEpoch, epochs)
	}
	if update.State != UpdateCompleted {
		t.Errorf("state = %s, want completed", update.State)
	}
	// The model folds the epochs between the first and the last fifty, so
	// an update that drained a long backlog costs the same per epoch as a
	// short one.
	if kept := len(update.Epochs); kept > 2*keepEpochs {
		t.Errorf("the update kept %d epochs in detail, want at most %d", kept, 2*keepEpochs)
	}
	// 4 MiB for 400 epochs leaves room for the model and the decoder's
	// buffers and still fails if the replay starts keeping every epoch.
	if grown := int64(after.HeapAlloc) - int64(before.HeapAlloc); grown > 4<<20 {
		t.Errorf("replaying %d epochs grew the live heap by %d bytes, want at most %d", epochs, grown, 4<<20)
	}

	// A second recorder that loads the stored history must start where
	// that history stopped, not at the beginning of the log.
	second := NewRecorder(Persist(dir), WithLogger(quietLogger()))
	if err := second.Load(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	resume := second.Resume("shop")
	if resume.Mode != ResumeFromPosition {
		t.Fatalf("resume mode = %q, want %q", resume.Mode, ResumeFromPosition)
	}
	reader, err := engine.OpenEventReader(ctx, dir, "shop", quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	reader.Seek(resume.Position)
	replayed := 0
	if err := reader.Read(ctx, func(engine.Event, engine.EventPosition) { replayed++ }); err != nil {
		t.Fatal(err)
	}
	if replayed != 0 {
		t.Errorf("a restart on a quiet lake read %d events, want none", replayed)
	}
	if got := len(second.History("shop")); got != 1 {
		t.Errorf("the restart holds %d updates, want 1", got)
	}
}

// BenchmarkReplay reports what building the model from a cold log costs,
// per epoch. The log holds one file per committed epoch, as the engine
// writes it, so the number includes the object reads, which dominate.
func BenchmarkReplay(b *testing.B) {
	for _, epochs := range []int{1000, 10000} {
		b.Run(fmt.Sprintf("epochs=%d", epochs), func(b *testing.B) {
			dir := b.TempDir()
			bytesWritten := writeSyntheticLog(b, dir, "shop", epochs)
			b.ReportMetric(float64(bytesWritten)/float64(epochs), "log-bytes/epoch")
			b.ResetTimer()
			for range b.N {
				took, read := replayAll(b, dir, "shop")
				b.ReportMetric(float64(took.Nanoseconds())/float64(epochs), "replay-ns/epoch")
				if read == 0 {
					b.Fatal("the replay read no epochs")
				}
			}
		})
	}
}
