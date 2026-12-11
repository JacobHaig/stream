package observe

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/storage"
)

// LogSource feeds a Recorder from the durable event logs under a
// checkpoint location, <checkpoints>/<pipeline>/events/.
//
// It is the one way the run model is built. The engine writes the log and
// knows nothing about who reads it; the source reads it and the recorder
// turns it into updates. A process that runs the pipelines and a
// workspace that only watches them therefore show the same history,
// because they read the same bytes, and a restart picks up what the
// stored history does not already hold.
//
// The cost is a little lag: an event is in the model once the engine has
// flushed it, which it does after each committed epoch, on the first
// skipped epoch of a quiet stretch, and at the end of a run. Wake, which
// the engine's flush hook calls, makes the source read at once rather
// than wait for its poll.
type LogSource struct {
	recorder    *Recorder
	checkpoints string
	poll        time.Duration
	log         *slog.Logger
	metrics     *Metrics
	wake        chan struct{}

	reading sync.Mutex
	readers map[string]*engine.EventReader
	names   []string
	// dropped is the unreadable-line count already counted per pipeline,
	// so that the metric counts each line once.
	dropped map[string]int64
}

// LogSourceOption configures a LogSource.
type LogSourceOption func(*LogSource)

// PollInterval sets how often the source reads the logs when nothing
// wakes it. The default is one second.
func PollInterval(interval time.Duration) LogSourceOption {
	return func(source *LogSource) { source.poll = max(interval, time.Millisecond) }
}

// SourceMetrics makes the source count the event-log lines it could not
// read in the metric families of m.
func SourceMetrics(metrics *Metrics) LogSourceOption {
	return func(source *LogSource) { source.metrics = metrics }
}

// NewLogSource returns a source that feeds rec from the event logs under
// checkpointsURL. It reads the location the way rec writes its history:
// with the same opener and the same logger.
func NewLogSource(rec *Recorder, checkpointsURL string, opts ...LogSourceOption) *LogSource {
	source := &LogSource{recorder: rec, checkpoints: checkpointsURL, poll: time.Second, log: rec.log,
		metrics: rec.metrics, wake: make(chan struct{}, 1),
		readers: map[string]*engine.EventReader{}, dropped: map[string]int64{}}
	for _, opt := range opts {
		opt(source)
	}
	return source
}

// Add opens the event log of a pipeline and puts the reader where the
// recorder's stored history ends.
func (source *LogSource) Add(ctx context.Context, pipeline string) error {
	ctx = source.withOpener(ctx)
	reader, err := engine.OpenEventReader(ctx, source.checkpoints, pipeline, source.log)
	if err != nil {
		return err
	}
	switch resume := source.recorder.Resume(pipeline); resume.Mode {
	case ResumeFromPosition:
		reader.Seek(resume.Position)
	case ResumeFromEnd:
		if err := reader.SeekToEnd(ctx); err != nil {
			return err
		}
		source.log.Info("observe: the stored history of this pipeline does not say how far it read the event log; following the log from here on",
			"pipeline", pipeline)
	}
	source.reading.Lock()
	defer source.reading.Unlock()
	if _, ok := source.readers[pipeline]; !ok {
		source.names = append(source.names, pipeline)
	}
	source.readers[pipeline] = reader
	return nil
}

// Sync reads everything the logs hold now into the recorder. A caller
// that has just made the engine write (an update that returned, a
// shutdown) calls it to put the model in step with the log before it
// looks at the model.
func (source *LogSource) Sync(ctx context.Context) error {
	source.reading.Lock()
	defer source.reading.Unlock()
	ctx = source.withOpener(ctx)
	var errs []error
	for _, name := range source.names {
		reader := source.readers[name]
		err := reader.Read(ctx, func(event engine.Event, position engine.EventPosition) {
			// The log of a pipeline holds that pipeline's events; an old
			// file that does not name it would otherwise open a pipeline
			// with an empty name.
			event.Pipeline = name
			source.recorder.HandleAt(event, position)
		})
		if err != nil {
			errs = append(errs, err)
		}
		source.countDropped(name, reader)
	}
	return errors.Join(errs...)
}

// Wake makes the following loop read the logs now instead of at its next
// poll. It never blocks, so the engine's flush hook can call it.
func (source *LogSource) Wake() {
	select {
	case source.wake <- struct{}{}:
	default:
	}
}

// Follow reads the logs until ctx is done, on every Wake and at least
// once per poll interval. The caller does the last read itself, after the
// engine has stopped, so that nothing the engine flushed on its way out
// is missed.
func (source *LogSource) Follow(ctx context.Context) {
	ticker := time.NewTicker(source.poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-source.wake:
		case <-ticker.C:
		}
		if err := source.Sync(ctx); err != nil && ctx.Err() == nil {
			source.log.Warn("observe: read the event log", "error", err)
		}
	}
}

// countDropped reports the lines a reader could not decode.
func (source *LogSource) countDropped(pipeline string, reader *engine.EventReader) {
	total := reader.Dropped()
	seen := source.dropped[pipeline]
	if total == seen {
		return
	}
	source.dropped[pipeline] = total
	if source.metrics != nil {
		source.metrics.EventLogDropped.With(pipeline).Add(float64(total - seen))
	}
}

// Dropped counts the event-log lines the source could not decode, over
// every pipeline it reads.
func (source *LogSource) Dropped() int64 {
	source.reading.Lock()
	defer source.reading.Unlock()
	var total int64
	for _, reader := range source.readers {
		total += reader.Dropped()
	}
	return total
}

func (source *LogSource) withOpener(ctx context.Context) context.Context {
	if source.recorder.opener == nil {
		return ctx
	}
	return storage.WithOpener(ctx, source.recorder.opener)
}
