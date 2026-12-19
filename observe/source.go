package observe

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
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
// the engine's flush hook calls with the pipeline that flushed, makes the
// source read that pipeline's log at once.
//
// Follow reads only the logs it was woken for. Every write to an event
// log is followed by the flush hook, so a log nobody woke has nothing new,
// and a service with many quiet pipelines reads none of them. Reading
// every log on each poll cost a listing of each pipeline's log every
// second, which grew with the number of pipelines whatever their triggers.
type LogSource struct {
	recorder    *Recorder
	checkpoints string
	poll        time.Duration
	log         *slog.Logger
	metrics     *Metrics
	wake        chan struct{}

	// woken holds the pipelines whose logs Follow must read next.
	marking sync.Mutex
	woken   map[string]bool

	// registry guards readers and names. Each log has its own lock, so
	// that pipelines whose updates end together read their own logs at the
	// same time rather than one after another.
	registry sync.Mutex
	readers  map[string]*followedLog
	names    []string
	// dropped is the unreadable-line count already counted per pipeline,
	// so that the metric counts each line once.
	counting sync.Mutex
	dropped  map[string]int64
}

// followedLog is the reader of one pipeline's log. An EventReader is not
// safe for concurrent use, so one read of it runs at a time.
type followedLog struct {
	reading sync.Mutex
	reader  *engine.EventReader
}

// LogSourceOption configures a LogSource.
type LogSourceOption func(*LogSource)

// PollInterval sets how often Follow tries again to read a log whose read
// failed. The default is one second.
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
		metrics: rec.metrics, wake: make(chan struct{}, 1), woken: map[string]bool{},
		readers: map[string]*followedLog{}, dropped: map[string]int64{}}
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
	source.registry.Lock()
	defer source.registry.Unlock()
	if _, ok := source.readers[pipeline]; !ok {
		source.names = append(source.names, pipeline)
	}
	source.readers[pipeline] = &followedLog{reader: reader}
	return nil
}

// Sync reads everything the logs hold now into the recorder. A caller
// that has just made the engine write (a shutdown, a start) calls it to
// put the model in step with the log before it looks at the model.
func (source *LogSource) Sync(ctx context.Context) error {
	source.registry.Lock()
	names := slices.Clone(source.names)
	source.registry.Unlock()
	return source.SyncPipeline(ctx, names...)
}

// SyncPipeline reads what the logs of the named pipelines hold now into
// the recorder. A caller whose update of one pipeline just returned calls
// it for that pipeline alone. A name the source does not follow is
// skipped.
func (source *LogSource) SyncPipeline(ctx context.Context, names ...string) error {
	var errs []error
	for _, err := range source.read(ctx, names) {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// read reads the logs of the named pipelines and returns the error of each
// whose read failed.
func (source *LogSource) read(ctx context.Context, names []string) (failed map[string]error) {
	ctx = source.withOpener(ctx)
	for _, name := range names {
		source.registry.Lock()
		followed := source.readers[name]
		source.registry.Unlock()
		if followed == nil {
			continue
		}
		followed.reading.Lock()
		err := followed.reader.Read(ctx, func(event engine.Event, position engine.EventPosition) {
			// The log of a pipeline holds that pipeline's events; an old
			// file that does not name it would otherwise open a pipeline
			// with an empty name.
			event.Pipeline = name
			source.recorder.HandleAt(event, position)
		})
		total := followed.reader.Dropped()
		followed.reading.Unlock()
		if err != nil {
			if failed == nil {
				failed = map[string]error{}
			}
			failed[name] = err
		}
		source.countDropped(name, total)
	}
	return failed
}

// Wake makes Follow read the log of a pipeline now. It never blocks, so
// the engine's flush hook can call it.
func (source *LogSource) Wake(pipeline string) {
	source.marking.Lock()
	source.woken[pipeline] = true
	source.marking.Unlock()
	select {
	case source.wake <- struct{}{}:
	default:
	}
}

// Follow reads the log of each pipeline it is woken for until ctx is
// done. A log whose read failed is read again at the next poll. The
// caller does the last read itself, after the engine has stopped, so that
// nothing the engine flushed on its way out is missed.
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
		source.marking.Lock()
		woken := source.woken
		if len(woken) == 0 {
			source.marking.Unlock()
			continue
		}
		source.woken = map[string]bool{}
		source.marking.Unlock()
		failed := source.read(ctx, slices.Collect(maps.Keys(woken)))
		if len(failed) == 0 {
			continue
		}
		source.marking.Lock()
		for name := range failed {
			source.woken[name] = true
		}
		source.marking.Unlock()
		if ctx.Err() == nil {
			for name, err := range failed {
				source.log.Warn("observe: read the event log", "pipeline", name, "failed", len(failed), "error", err)
				break // one line per poll, however many failed
			}
		}
	}
}

// countDropped reports the lines a reader could not decode.
// total is what the pipeline's reader has dropped so far.
func (source *LogSource) countDropped(pipeline string, total int64) {
	source.counting.Lock()
	defer source.counting.Unlock()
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
	source.registry.Lock()
	followed := slices.Collect(maps.Values(source.readers))
	source.registry.Unlock()
	var total int64
	for _, one := range followed {
		one.reading.Lock()
		total += one.reader.Dropped()
		one.reading.Unlock()
	}
	return total
}

func (source *LogSource) withOpener(ctx context.Context) context.Context {
	if source.recorder.opener == nil {
		return ctx
	}
	return storage.WithOpener(ctx, source.recorder.opener)
}
