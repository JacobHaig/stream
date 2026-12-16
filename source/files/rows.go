package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/readsize"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// Format is a file format for dynamic rows (Rows).
type Format struct {
	// Name is "json" or "csv". A "csv" file's first line is its header.
	Name string
	// Open returns a reader of rows that starts from the schema given with
	// format.WithSchema and evolves it per format.WithEvolution. It may be
	// called from several goroutines at once: the files of an epoch are
	// decoded in parallel.
	Open func(r io.Reader, opts ...format.RowsOption) *format.RowReader

	// ownsNoBytes is set for the formats of this package, whose rows do
	// not refer to the bytes they were read from: the file buffer can be
	// used again for the next file.
	ownsNoBytes bool
	// lineRecords is set for a format whose reader keeps no state from
	// one line to the next but the schema, with errors numbered by line:
	// a large file can be decoded in parts that start at line starts.
	lineRecords bool
}

// The dynamic row formats.
var (
	// JSON is JSON Lines, read with format.JSONRows.
	JSON = Format{Name: "json", Open: format.JSONRows, ownsNoBytes: true, lineRecords: true}
	// CSV is CSV with a header line, read with format.CSVRows.
	CSV = Format{Name: "csv", Open: format.CSVRows, ownsNoBytes: true}
)

// Evolve sets the schema evolution mode of Rows (default
// row.AddNewColumns): what happens when a file has a field the schema lacks,
// or a value that does not fit its column. See row.Evolution. The mode
// applies after the initial schema is known (see Rows).
func Evolve(mode row.Evolution) Option { return func(c *config) { c.mode = mode } }

// Evolution returns the schema evolution mode the source reads with. It
// implements plan.EvolvingSource, which a data contract reads to reject a
// mode that would hide a new field from it.
func (source *RowsSource) Evolution() row.Evolution { return source.cfg.mode }

// CaseInsensitive makes Rows match field names to columns
// case-insensitively, as Spark does.
func CaseInsensitive() Option { return func(c *config) { c.fold = true } }

// WithSchema sets the schema Rows starts from. Then there is no inference
// from a sample.
func WithSchema(s *row.Schema) Option { return func(c *config) { c.schema = s } }

// SampleFiles sets how many files (the first ones, in key order) Rows reads
// to infer the initial schema (default 10).
func SampleFiles(n int) Option { return func(c *config) { c.sample = max(n, 1) } }

// ReaderOptions passes extra options to the format reader, such as
// format.CSVAllStrings or format.CSVDelimiter.
func ReaderOptions(opts ...format.RowsOption) Option {
	return func(c *config) { c.readerOpts = append(c.readerOpts, opts...) }
}

// Rows returns a source of dynamic rows (row.Row) read from the files under
// url, in the style of Auto Loader with schema inference and evolution. It
// implements plan.Source. The file rules (immutable files, ignored keys,
// MaxFilesPerEpoch, MaxBytesPerEpoch, Glob, the bad-record policy) are those
// of Source, except that Rows limits each epoch by default to 1000 files and
// DefaultMaxBytesPerEpoch bytes, so a large backlog is read in several
// epochs.
//
// # Schema
//
// On first start the initial schema is inferred from the first SampleFiles
// files with row.AddNewColumns (unless WithSchema gives it). From then on,
// each epoch reads its new files in key order and evolves the schema per the
// Evolve mode: AddNewColumns appends new fields as columns and widens types
// (Null to any kind, Int to Float); Rescue puts new fields and conflicting
// values in the _rescued_data column; FailOnNewColumns fails the epoch on a
// new field; None drops new fields. Columns are only appended, so rows read
// earlier stay valid.
//
// Every value of a batch has exactly the kind of its column: Int values in a
// Float column are converted to Float, so 5 and 5.0 are the same row.
//
// # Determinism
//
// The offset holds the files read so far (key, size, ETag), the schema in
// force when the epoch started ("base") and the schema after it ("schema").
// Latest decodes the new files to compute that schema, and Read decodes them
// again from the pinned base schema, so a replay after a crash gives the
// same rows and the same schema; Read fails if it does not. A decode error
// is therefore reported by Latest (and again by Read on a replay).
// SchemaChanges reports what an epoch changed.
//
// # Parallel decoding
//
// The files of an epoch are decoded at the same time, up to GOMAXPROCS at
// once, and the results are taken in key order (see decodeOrdered). A file
// decoded from a schema that an earlier file of the epoch then changed is
// decoded again, so the rows, the schema, the errors and the skipped
// records are exactly those of decoding the files one after another. When
// an epoch has fewer files than GOMAXPROCS, a large JSON Lines file is
// decoded in the same way in parts that start at line starts. When
// a limit leaves files for a later epoch, the next epoch is decoded ahead
// while the engine runs the current one.
func Rows(name, url string, f Format, opts ...Option) *RowsSource {
	cfg := config{sample: 10, maxFiles: 1000, maxBytes: DefaultMaxBytesPerEpoch}
	for _, o := range opts {
		o(&cfg)
	}
	return &RowsSource{name: name, url: url, format: f, cfg: cfg}
}

// RowsSource is the source returned by Rows.
type RowsSource struct {
	name   string
	url    string
	format Format
	cfg    config

	idle  idleCache
	skips skipTally
	read  readsize.Last
	set   readSet

	mu      sync.Mutex
	b       storage.Bucket
	initial *row.Schema // the inferred initial schema, once known
	pinned  *row.Schema // the schema at the last offset seen
	cache   *epochCache // the rows decoded by the last Latest
	next    *prefetched // the next epoch, being decoded ahead
}

type epochCache struct {
	from, to []byte
	rows     zset.Batch[row.Row]
}

var _ SkipReporter = (*RowsSource)(nil)

// Name implements plan.Source.
func (s *RowsSource) Name() string { return s.name }

// UseCheckpointArea implements the engine's optional interface for a
// source that keeps state of its own: the source puts its read set in
// bucket, a directory of its own under the pipeline's checkpoints. A
// source without one keeps no read set (see readset.go).
func (src *RowsSource) UseCheckpointArea(bucket storage.Bucket) { src.set.use(bucket) }

// Skipped implements SkipReporter: the records SkipBadRecords dropped. The
// files read to infer the initial schema are not counted; their records are
// counted when an epoch reads them.
func (src *RowsSource) Skipped() SkipStats { return src.skips.stats() }

// AppendOnly reports true: file rows are only added.
func (s *RowsSource) AppendOnly() bool { return true }

// Kind returns "files", the kind of this source.
func (s *RowsSource) Kind() string { return "files" }

// Path returns the URL the source reads, with the Glob pattern, if any,
// joined to its path.
func (s *RowsSource) Path() string { return SourcePath(s.url, s.cfg.glob) }

// Backlog returns how many matching files are not yet read past the offset
// from, how many bytes they hold, and when the oldest of them was last
// written: the landing time a freshness backlog age counts from. It lists
// the folder once and reads no file.
//
// oldest is the zero time when no file waits, and also when the store does
// not give modification times. The count tells those apart.
func (reader *RowsSource) Backlog(ctx context.Context, from []byte) (files int, bytes int64, oldest time.Time, err error) {
	found, err := reader.waiting(ctx, from)
	if err != nil {
		return 0, 0, time.Time{}, err
	}
	return found.files, found.bytes, found.oldest, nil
}

// waiting lists the folder once and reports what is not yet read.
func (reader *RowsSource) waiting(ctx context.Context, from []byte) (waiting, error) {
	bucket, err := reader.bucket(ctx)
	if err != nil {
		return waiting{}, err
	}
	start, err := decodeRowsOffset(from)
	if err != nil {
		return waiting{}, reader.errorf("%w", err)
	}
	// A file read in chunks is work the folder's revision cannot see: the
	// folder has not changed, and there is still a chunk to read.
	var revision string
	if start.Partial == nil {
		var same bool
		if revision, same = reader.idle.unchanged(ctx, bucket, from); same {
			return waiting{}, nil
		}
	}
	files, bytes, oldest, held, err := backlog(ctx, bucket, reader.cfg, start.readState, &reader.set, reader.errorf)
	if err != nil {
		return waiting{}, err
	}
	reader.idle.listed(revision, from, files == 0 && !held)
	return waiting{files: files, bytes: bytes, oldest: oldest}, nil
}

func (s *RowsSource) errorf(format string, args ...any) error {
	return fmt.Errorf("files source %s (%s): "+format, append([]any{s.name, s.url}, args...)...)
}

func (s *RowsSource) bucket(ctx context.Context) (storage.Bucket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.b == nil {
		b, err := s.cfg.openBucket(ctx, s.url)
		if err != nil {
			return nil, s.errorf("%w", err)
		}
		s.b = b
	}
	return s.b, nil
}

// Schema implements plan.Source: the schema at the last offset this source
// planned or read, or else the initial schema (inferred from a sample).
func (s *RowsSource) Schema(ctx context.Context) (*row.Schema, error) {
	s.mu.Lock()
	p := s.pinned
	s.mu.Unlock()
	if p != nil {
		return p, nil
	}
	return s.initialSchema(ctx)
}

// SchemaAt returns the schema in force at offset at; for nil, the initial
// schema.
func (s *RowsSource) SchemaAt(ctx context.Context, at []byte) (*row.Schema, error) {
	if len(at) == 0 {
		return s.initialSchema(ctx)
	}
	pinned, err := decodeRowsOffset(at)
	if err != nil {
		return nil, s.errorf("%w", err)
	}
	return pinned.Schema, nil
}

// SchemaChanges returns the schema changes of the epoch (from, to]:
// row.Diff of the schema at from (none at the beginning) and the schema at
// to. It reads only the offsets. table.RowsSource has the same method.
func (s *RowsSource) SchemaChanges(_ context.Context, from, to []byte) ([]row.Change, error) {
	start, err := decodeRowsOffset(from)
	if err != nil {
		return nil, s.errorf("%w", err)
	}
	end, err := decodeRowsOffset(to)
	if err != nil {
		return nil, s.errorf("%w", err)
	}
	return row.Diff(start.Schema, end.Schema), nil
}

// initialSchema infers the schema the first epoch starts from, once.
func (s *RowsSource) initialSchema(ctx context.Context) (*row.Schema, error) {
	if s.cfg.schema != nil {
		return s.cfg.schema, nil
	}
	s.mu.Lock()
	done := s.initial
	s.mu.Unlock()
	if done != nil {
		return done, nil
	}
	b, err := s.bucket(ctx)
	if err != nil {
		return nil, err
	}
	sampleCfg := s.cfg
	sampleCfg.maxFiles, sampleCfg.maxBytes = s.cfg.sample, s.cfg.maxBytes
	files, _, err := listNew(ctx, b, sampleCfg, readState{}, &s.set, s.errorf)
	if err != nil {
		return nil, err
	}
	schema, err := s.decodeFiles(ctx, b, row.MustSchema(), row.AddNewColumns, files, s.cfg.onSkip, func([]row.Row) {}, true)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	// Nothing to sample yet (an empty folder, or one whose files are all
	// still settling) pins nothing: the sample is what keeps the initial
	// column order stable, and an empty one would throw that away.
	if s.initial == nil && len(files) > 0 {
		s.initial = schema
	}
	if s.initial != nil {
		schema = s.initial
	}
	s.mu.Unlock()
	return schema, nil
}

// Latest implements plan.Source. It decodes the new files to compute the
// schema at the new offset.
func (s *RowsSource) Latest(ctx context.Context, from []byte) ([]byte, error) {
	return s.latest(ctx, from, s.cfg)
}

// latest is Latest under the per-epoch limits of limited, which is the
// source's own configuration unless a budget throttles the pipeline (see
// LatestWithin).
func (src *RowsSource) latest(ctx context.Context, from []byte, limited config) ([]byte, error) {
	start, err := decodeRowsOffset(from)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	base := start.Schema
	if len(from) == 0 {
		if base, err = src.initialSchema(ctx); err != nil {
			return nil, err
		}
	}
	b, err := src.bucket(ctx)
	if err != nil {
		return nil, err
	}
	// A file read in chunks is work the folder's revision cannot see: the
	// folder has not changed, and there is still a chunk to read.
	var rev string
	if start.Partial == nil {
		var same bool
		if rev, same = src.idle.unchanged(ctx, b, from); same {
			return from, nil
		}
	}
	added, more, scan, err := listNewMore(ctx, b, limited, start.readState, &src.set, src.errorf)
	if err != nil {
		return nil, err
	}
	plan := planEpoch(src.cfg, src.format.Name, start.readState, added)
	src.idle.listed(rev, from, len(added) == 0 && !scan.held && !plan.chunked())
	if !plan.chunked() && len(plan.files) == 0 {
		return from, nil
	}
	skips := skipCounter{onSkip: src.cfg.onSkip}
	skips.reportRecordsTo(ctx, src.cfg, &src.skips, src.name)
	var rows zset.Batch[row.Row]
	var end *row.Schema
	var after readState
	var passed []readSetEntry
	if plan.chunked() {
		rows, end, after, passed, err = src.nextChunkEpoch(ctx, b, scan, plan, base, &skips)
		more = false // a chunk is one epoch's work; there is nothing to read ahead
	} else {
		rows, end, err = src.nextEpoch(ctx, from, base, plan.files, &skips)
		if err == nil {
			after, passed = scan.next(plan.files)
		}
	}
	if err == nil {
		err = skips.err
	}
	if err != nil {
		return nil, err
	}
	if err := src.checkSchemaPolicy(len(from) == 0, base, end); err != nil {
		return nil, err
	}
	if after.Segments, err = src.set.extend(ctx, after.Segments, passed); err != nil {
		return nil, src.errorf("%w", err)
	}
	to, err := encodeRowsOffset(rowsOffset{readState: after, Base: base, Schema: end})
	if err != nil {
		return nil, err
	}
	// The epoch is named by the offset it ends at, so decoding it again
	// (Read without the cache, or a replay after a crash) does not count
	// its records twice.
	src.skips.record(to, skips.dropped, skips.last)
	src.mu.Lock()
	src.cache = &epochCache{from: slices.Clone(from), to: to, rows: rows}
	src.pinned = end
	src.mu.Unlock()
	if more {
		src.prefetch(ctx, b, to, after, end, limited)
	}
	return to, nil
}

// nextChunkEpoch reads the next chunk of a file too large to read whole,
// decodes it from schema base, and returns its rows, the schema after it
// and the read state the epoch ends at.
// A chunk that fails is read again, up to the configured number of
// retries, before the ingestion gives up on it. What happens then is the
// ingestion mode's answer: Strict fails the epoch, so nothing of it is
// committed, while Permissive leaves out as much as the skip mode says and
// carries on with the next chunk.
func (src *RowsSource) nextChunkEpoch(ctx context.Context, bucket storage.Bucket, scan *walk, plan epochPlan,
	base *row.Schema, skips *skipCounter) (zset.Batch[row.Row], *row.Schema, readState, []readSetEntry, error) {
	failed := func(err error) (zset.Batch[row.Row], *row.Schema, readState, []readSetEntry, error) {
		return nil, nil, readState{}, nil, err
	}
	var body []byte
	var rest *partialRead
	err := readUnit(ctx, src.cfg, &src.skips, func() (err error) {
		body, rest, err = plan.readChunk(ctx, bucket, src.cfg, src.format.Name, src.errorf)
		return err
	})
	if err != nil {
		// The chunk's bytes could not be read, so where it ends is not
		// known and the chunk after it cannot be found. Leaving this one
		// out therefore means leaving out the rest of the file.
		if !src.cfg.skipsUnit(err) {
			return failed(err)
		}
		if report := skipRestOfFile(ctx, src.cfg, &src.skips, src.name, plan.partial, err); report != nil {
			return failed(report)
		}
		after, passed := plan.advanceDropping(scan, nil, true)
		return nil, base, after, passed, nil
	}
	rng := fileRange{file: plan.partial.File, start: plan.partial.Done,
		end: plan.partial.Done + int64(len(body)), lines: plan.partial.Lines}
	var rows zset.Batch[row.Row]
	var end *row.Schema
	err = readUnit(ctx, src.cfg, &src.skips, func() (err error) {
		rows, end, err = src.decodeChunk(ctx, bucket, base, rng, body, skips.add)
		return err
	})
	if err == nil {
		err = skips.err
	}
	if err != nil {
		if !src.cfg.skipsUnit(err) {
			return failed(err)
		}
		report, dropped := error(nil), false
		if src.cfg.skipMode == SkipFile {
			report, rest, dropped = skipRestOfFile(ctx, src.cfg, &src.skips, src.name, plan.partial, err), nil, true
		} else {
			report = skipSegment(ctx, src.cfg, &src.skips, src.name, rng, err)
		}
		if report != nil {
			return failed(report)
		}
		after, passed := plan.advanceDropping(scan, rest, dropped)
		return nil, base, after, passed, nil
	}
	after, passed := plan.advance(scan, rest)
	return rows, end, after, passed, nil
}

// decodeChunk decodes one chunk of a file too large to read whole, from
// schema base, and returns its rows and the schema after it. body is the
// chunk's bytes when the caller has them already, nil to read them.
//
// The chunks of a file are decoded one after another, each from the schema
// the one before it ended with, exactly as the files of an epoch are. So
// the rows of the chunks are the rows of the whole file, in the same order.
func (src *RowsSource) decodeChunk(ctx context.Context, bucket storage.Bucket, base *row.Schema, rng fileRange,
	body []byte, onSkip func(*BadRecordError)) (zset.Batch[row.Row], *row.Schema, error) {
	data, shift, err := chunkData(ctx, bucket, src.cfg, rng, src.format.Name, body, src.errorf)
	if err != nil {
		return nil, nil, err
	}
	skipped := func(bad *BadRecordError) {
		shiftLines(bad, int(shift))
		if onSkip != nil {
			onSkip(bad)
		}
	}
	rows, end, err := src.decodeData(rng.file.Key, data, base, src.cfg.mode, skipped)
	if err != nil {
		shiftLines(err, int(shift))
		return nil, nil, src.badRecord(err)
	}
	out := make(zset.Batch[row.Row], 0, len(rows))
	for _, decoded := range rows {
		out = append(out, zset.Change[row.Row]{Row: decoded, Weight: 1})
	}
	return normalize(out, end), end, nil
}

// A backlog is read in several epochs. While the engine runs one epoch,
// the source already decodes the files of the next one (the "prefetch"),
// so that the next Latest only checks that the listing still gives the
// same files and takes the result. The result is that of decoding them in
// Latest; when anything differs, Latest decodes the files itself.
type prefetched struct {
	from    []byte        // the offset the next epoch starts at
	base    *row.Schema   // the schema it starts from
	done    chan struct{} // closed when the fields below are set
	files   []fileEntry
	rows    zset.Batch[row.Row]
	end     *row.Schema
	skipped []*BadRecordError
	err     error
}

// prefetch starts decoding the epoch after the offset to, whose files are
// read, with schema base. It runs until done or until ctx ends.
func (s *RowsSource) prefetch(ctx context.Context, b storage.Bucket, to []byte, read readState, base *row.Schema, limited config) {
	p := &prefetched{from: to, base: base, done: make(chan struct{})}
	s.mu.Lock()
	s.next = p
	s.mu.Unlock()
	go func() {
		defer close(p.done)
		files, _, err := listNew(ctx, b, limited, read, &s.set, s.errorf)
		if err != nil || len(files) == 0 {
			p.err = errors.Join(err, errNoPrefetch)
			return
		}
		p.files = files
		p.rows, p.end, p.err = s.decodeEpoch(ctx, b, base, files, func(bad *BadRecordError) { p.skipped = append(p.skipped, bad) })
	}()
}

var errNoPrefetch = errors.New("nothing prefetched")

// nextEpoch returns the rows and the final schema of the epoch that starts
// at from with schema base and reads files: the prefetched result when it
// is for exactly these files and this schema, else a decode of the files.
// The skipped records go to skips either way.
func (src *RowsSource) nextEpoch(ctx context.Context, from []byte, base *row.Schema, files []fileEntry, skips *skipCounter) (zset.Batch[row.Row], *row.Schema, error) {
	src.mu.Lock()
	p := src.next
	src.next = nil
	src.mu.Unlock()
	if p != nil && bytes.Equal(p.from, from) {
		select {
		case <-p.done:
			if p.err == nil && slices.Equal(p.files, files) && sameSchema(p.base, base) {
				for _, bad := range p.skipped {
					skips.add(bad)
				}
				return p.rows, p.end, nil
			}
		case <-ctx.Done():
			return nil, nil, context.Cause(ctx)
		}
	}
	b, err := src.bucket(ctx)
	if err != nil {
		return nil, nil, err
	}
	return src.decodeEpoch(ctx, b, base, files, skips.add)
}

// Read implements plan.Source: the rows of the files in to that are not in
// from, read from the schema pinned in to, with the schema at to.
func (s *RowsSource) Read(ctx context.Context, from, to []byte) (dataflow.RowBatch, error) {
	start, err := decodeRowsOffset(from)
	if err != nil {
		return dataflow.RowBatch{}, s.errorf("%w", err)
	}
	end, err := decodeRowsOffset(to)
	if err != nil {
		return dataflow.RowBatch{}, s.errorf("%w", err)
	}
	files, named, err := epochFiles(start.readState, end.readState, s.errorf)
	if err != nil {
		return dataflow.RowBatch{}, err
	}
	if !named {
		bucket, err := s.bucket(ctx)
		if err != nil {
			return dataflow.RowBatch{}, err
		}
		if files, err = replayFiles(ctx, bucket, s.cfg, &s.set, start.readState, end.readState, s.errorf); err != nil {
			return dataflow.RowBatch{}, err
		}
	}
	rng, chunked, err := epochRange(start.readState, end.readState, s.errorf)
	if err != nil {
		return dataflow.RowBatch{}, err
	}
	files = withoutKey(withoutRange(files, rng, chunked), end.Dropped)
	s.read.Record(from, to, sizeOf(files)+rangeSize(rng, chunked))
	if !chunked && len(files) == 0 {
		return dataflow.RowBatch{Schema: start.Schema}, nil
	}
	if len(from) > 0 && start.Schema.Fingerprint() != end.Base.Fingerprint() {
		return dataflow.RowBatch{}, s.errorf("read range: the schema at the from offset is not the base schema of the to offset")
	}
	s.mu.Lock()
	c := s.cache
	if c != nil && bytes.Equal(c.from, from) && bytes.Equal(c.to, to) {
		s.cache = nil
	} else {
		c = nil
	}
	s.mu.Unlock()
	rows := zset.Batch[row.Row](nil)
	if c != nil {
		rows = c.rows
	} else {
		b, err := s.bucket(ctx)
		if err != nil {
			return dataflow.RowBatch{}, err
		}
		var evolved *row.Schema
		skips := skipCounter{onSkip: s.cfg.onSkip}
		skips.reportRecordsTo(ctx, s.cfg, &s.skips, s.name)
		if chunked {
			err = readUnit(ctx, s.cfg, &s.skips, func() (err error) {
				rows, evolved, err = s.decodeChunk(ctx, b, end.Base, rng, nil, skips.add)
				return err
			})
			if err != nil && s.cfg.skipsUnit(err) {
				// The epoch left this chunk out when it was planned, and
				// its offset pinned the schema it started from. Reading
				// the epoch again leaves the same chunk out.
				if report := skipSegment(ctx, s.cfg, &s.skips, s.name, rng, err); report != nil {
					return dataflow.RowBatch{}, report
				}
				rows, evolved, err = nil, end.Base, nil
			}
		} else {
			rows, evolved, err = s.decodeEpoch(ctx, b, end.Base, files, skips.add)
		}
		if err == nil {
			err = skips.err
		}
		if err != nil {
			return dataflow.RowBatch{}, err
		}
		if evolved.Fingerprint() != end.Schema.Fingerprint() {
			return dataflow.RowBatch{}, s.errorf("replay of the epoch gave schema %v, but the offset pinned %v", evolved, end.Schema)
		}
		// Same epoch, same offset: this replaces the count Latest
		// recorded for it instead of adding to it.
		s.skips.record(to, skips.dropped, skips.last)
	}
	s.mu.Lock()
	s.pinned = end.Schema
	s.mu.Unlock()
	return dataflow.RowBatch{Schema: end.Schema, Rows: rows}, nil
}

// decodeEpoch reads files in order, evolving the schema from base, and
// returns their rows (every value converted to its column's final kind) and
// the final schema.
func (s *RowsSource) decodeEpoch(ctx context.Context, b storage.Bucket, base *row.Schema, files []fileEntry, onSkip func(*BadRecordError)) (zset.Batch[row.Row], *row.Schema, error) {
	var parts [][]row.Row
	total := 0
	schema, err := s.decodeFiles(ctx, b, base, s.cfg.mode, files, onSkip, func(rows []row.Row) {
		parts = append(parts, rows)
		total += len(rows)
	}, false)
	if err != nil {
		return nil, nil, err
	}
	out := make(zset.Batch[row.Row], 0, total)
	for _, rows := range parts {
		for _, r := range rows {
			out = append(out, zset.Change[row.Row]{Row: r, Weight: 1})
		}
	}
	return normalize(out, schema), schema, nil
}

// decodeFiles decodes files in key order from schema start in the given
// mode, passes the rows of each file (or part of a file) to keep, in
// order, and returns the final schema. The files are decoded in parallel
// (see decodeOrdered), whole or in parts (see units); the rows, the schema,
// the errors and the calls of the onSkip callback are those of decoding
// the files one after another.
func (s *RowsSource) decodeFiles(ctx context.Context, b storage.Bucket, start *row.Schema, mode row.Evolution, files []fileEntry, onSkip func(*BadRecordError), keep func([]row.Row), prefixOnly bool) (*row.Schema, error) {
	type unitRows struct {
		rows    []row.Row
		skipped []*BadRecordError
		// dropped is set for a file a permissive ingestion left out whole.
		dropped error
	}
	// Inferring the initial schema reads the sample with the same
	// settings, but what it leaves out is not what the ingestion leaves
	// out: an epoch that reads these files counts and reports their
	// skipped input itself. So the sample keeps its own tally and reaches
	// no quarantine.
	sampleCfg, tally := s.cfg, &s.skips
	if prefixOnly {
		sampleCfg.quarantine, tally = nil, &skipTally{}
	}
	units := s.units(files, prefixOnly)
	shared := make([]sharedFile, len(files)) // the content of the files decoded in parts
	workers := decodeWorkers(len(units))
	cfg := orderedConfig{workers: workers, window: 4 * workers, budget: s.cfg.maxBytes,
		cost: func(i int) int64 { return units[i].size }, firstAlone: start.Len() == 0}
	return decodeOrdered(ctx, len(units), cfg, start, sameSchema,
		func(ctx context.Context, i int, from *row.Schema) unitResult[*row.Schema, unitRows] {
			u := units[i]
			var out unitRows
			skipped := func(bad *BadRecordError) { out.skipped = append(out.skipped, bad) }
			var end *row.Schema
			err := readUnit(ctx, sampleCfg, tally, func() (err error) {
				out.rows, out.skipped = nil, nil
				if u.parts == 1 {
					out.rows, end, err = s.decodeFile(ctx, b, files[u.file], from, mode, skipped, prefixOnly)
				} else {
					out.rows, end, err = s.decodePart(ctx, b, files[u.file], &shared[u.file], u.part, u.parts, from, mode, skipped)
				}
				return err
			})
			if err != nil && s.cfg.skipsUnit(err) {
				// A file read in one piece is one segment, so SkipSegment
				// and SkipFile both leave out the file (see units).
				return unitResult[*row.Schema, unitRows]{out: unitRows{dropped: err}, end: from}
			}
			return unitResult[*row.Schema, unitRows]{out: out, end: end, err: err}
		},
		func(i int, out unitRows) error {
			if out.dropped != nil {
				return skipWholeFile(ctx, sampleCfg, tally, s.name, files[units[i].file], out.dropped)
			}
			if onSkip != nil {
				for _, bad := range out.skipped {
					onSkip(bad)
				}
			}
			keep(out.rows)
			return nil
		})
}

// decodeUnit is what one call of decodeOrdered decodes: a whole file
// (parts == 1), or part `part` of `parts` of a file.
type decodeUnit struct {
	file, part, parts int
	size              int64 // the bytes of the unit, about
}

// minPartBytes is the smallest part a file is split into.
const minPartBytes = 256 << 10

// units returns the units in which decodeFiles decodes files, in order. A
// file is one unit, unless the epoch has fewer files than goroutines and
// the format reads lines on their own (JSON Lines): then a file of at least
// two parts is split into parts of about the same size, so that one large
// file still uses every core. A part is the lines that start in its share
// of the bytes, and it is decoded from the schema the part before it ended
// with, so the parts give what the whole file gives.
func (s *RowsSource) units(files []fileEntry, prefixOnly bool) []decodeUnit {
	units := make([]decodeUnit, 0, len(files))
	procs := runtime.GOMAXPROCS(0)
	// A permissive ingestion that leaves out a whole file needs the file
	// to be one unit, so that leaving the unit out leaves out the file and
	// not a part of it.
	// Splitting a file into parts reads the whole file, so a read that may
	// only take a prefix of it (schema inference over a file larger than
	// the node) takes each file as one unit.
	split := s.format.lineRecords && len(files) < procs && !s.cfg.skipsUnits() && !prefixOnly
	var total int64
	for _, f := range files {
		total += f.Size
	}
	part := max(minPartBytes, total/int64(2*procs))
	for i, f := range files {
		parts := 1
		if split {
			parts = int(max(f.Size/part, 1))
		}
		for p := range parts {
			units = append(units, decodeUnit{file: i, part: p, parts: parts, size: f.Size / int64(parts)})
		}
	}
	return units
}

// sameSchema reports whether a and b are the same schema for a reader:
// the same columns and the same next column ID.
func sameSchema(a, b *row.Schema) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Fingerprint() == b.Fingerprint() && a.NextID() == b.NextID()
}

// decodeFile reads one file from schema in the given mode and returns its
// rows and the evolved schema, applying the bad-record policy. Skipped
// records are passed to skipped (and not to the onSkip option).
func (s *RowsSource) decodeFile(ctx context.Context, b storage.Bucket, f fileEntry, schema *row.Schema, mode row.Evolution, skipped func(*BadRecordError), prefixOnly bool) ([]row.Row, *row.Schema, error) {
	if prefixOnly && s.cfg.splits(f.Size, s.format.Name) {
		// Inferring a schema from a file larger than the node may hold
		// would defeat the memory bound before a single chunk had been
		// planned. The first chunk of the file is what the inference
		// sees; a guess made from the first files does not need more.
		data, _, err := nextChunk(ctx, b, s.cfg, partialRead{File: f}, quotedFields(s.format.Name), s.errorf)
		if err != nil {
			return nil, nil, err
		}
		rows, end, err := s.decodeData(f.Key, data, schema, mode, skipped)
		return rows, end, s.badRecord(err)
	}
	var buf *[]byte
	if s.format.ownsNoBytes {
		buf = fileBuffers.get(f.Size)
		defer fileBuffers.put(buf)
	}
	data, err := fetch(ctx, b, f, s.errorf, derefBuf(buf))
	if err != nil {
		return nil, nil, err
	}
	rows, end, err := s.decodeData(f.Key, data, schema, mode, skipped)
	return rows, end, s.badRecord(err)
}

// decodePart decodes part `part` of `parts` of file f as decodeFile
// decodes a whole file. The part is the lines that start in its share of
// the bytes; sf holds the file content, read once for all the parts. Line
// numbers in errors and skipped records count from the start of the file.
func (s *RowsSource) decodePart(ctx context.Context, b storage.Bucket, f fileEntry, sf *sharedFile, part, parts int, schema *row.Schema, mode row.Evolution, skipped func(*BadRecordError)) ([]row.Row, *row.Schema, error) {
	sf.once.Do(func() { sf.data, sf.err = fetch(ctx, b, f, s.errorf, nil) })
	if sf.err != nil {
		return nil, nil, sf.err
	}
	data := sf.data
	lo, hi := lineStart(data, len(data)*part/parts), lineStart(data, len(data)*(part+1)/parts)
	before := -1 // lines before the part, counted when an error needs them
	shift := func(err error) {
		if before < 0 {
			before = bytes.Count(data[:lo], []byte{'\n'})
		}
		shiftLines(err, before)
	}
	rows, end, err := s.decodeData(f.Key, data[lo:hi], schema, mode, func(bad *BadRecordError) {
		shift(bad)
		skipped(bad)
	})
	if err != nil {
		shift(err)
	}
	return rows, end, s.badRecord(err)
}

// sharedFile is the content of a file decoded in parts.
type sharedFile struct {
	once sync.Once
	data []byte
	err  error
}

// lineStart returns the first position at or after x where a line starts
// (len(data) if none does).
func lineStart(data []byte, x int) int {
	if x <= 0 {
		return 0
	}
	if x >= len(data) {
		return len(data)
	}
	i := bytes.IndexByte(data[x-1:], '\n')
	if i < 0 {
		return len(data)
	}
	return x + i
}

// shiftLines adds n to the line numbers of err: those of a
// *BadRecordError and of the *format.DecodeError in it.
func shiftLines(err error, n int) {
	var bad *BadRecordError
	if errors.As(err, &bad) && bad.Line > 0 {
		bad.Line += n
	}
	var de *format.DecodeError
	if errors.As(err, &de) && de.Line > 0 {
		de.Line += n
	}
}

// badRecord names the source in a *BadRecordError; other errors are
// returned as they are.
func (s *RowsSource) badRecord(err error) error {
	var bad *BadRecordError
	if errors.As(err, &bad) {
		return s.errorf("%w", err)
	}
	return err
}

// decodeData decodes data, the content of one file (or the lines of a part
// of it) from schema in the given mode, and returns its rows and the
// evolved schema, applying the bad-record policy (see decodeSkipping).
func (s *RowsSource) decodeData(key string, data []byte, schema *row.Schema, mode row.Evolution, skipped func(*BadRecordError)) ([]row.Row, *row.Schema, error) {
	cfg := s.cfg
	cfg.onSkip = skipped
	opts := append([]format.RowsOption{format.WithSchema(schema), format.WithEvolution(mode)}, s.cfg.readerOpts...)
	if s.cfg.fold {
		opts = append(opts, format.WithCaseInsensitiveNames())
	}
	var rows []row.Row
	var end *row.Schema
	timings, started := measuring()
	defer func() { timings.addDecode(started, int64(len(data))) }()
	err := decodeSkipping(key, data, s.format.Name == "csv", cfg, func(data []byte) error {
		if rows == nil {
			// At most one row per line: no growing, and no garbage.
			rows = make([]row.Row, 0, bytes.Count(data, []byte{'\n'})+1)
		}
		rows = rows[:0]
		rr := s.format.Open(bytes.NewReader(data), opts...)
		for r, err := range rr.All() {
			if err != nil {
				return err
			}
			rows = append(rows, r)
		}
		end = rr.Schema()
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if end == nil {
		end = schema
	}
	return rows, end, nil
}

// normalize converts Int values in Float columns of schema to Float, so that
// every value has exactly its column's kind (one identity per number).
func normalize(b zset.Batch[row.Row], schema *row.Schema) zset.Batch[row.Row] {
	var floats []int
	for i := range schema.Len() {
		if schema.Column(i).Kind == row.KindFloat {
			floats = append(floats, i)
		}
	}
	if len(floats) == 0 {
		return b
	}
	var rb row.Builder
	for i, c := range b {
		fix := false
		for _, p := range floats {
			if p < c.Row.Len() && c.Row.Get(p).Kind() == row.KindInt {
				fix = true
				break
			}
		}
		if !fix {
			continue
		}
		for p, v := range c.Row.All() {
			if v.Kind() == row.KindInt && schema.Column(p).Kind == row.KindFloat {
				v = row.Float(float64(v.Int()))
			}
			rb.Set(p, v)
		}
		b[i].Row = rb.Row()
	}
	return b
}

// rowsOffset is the offset of a Rows source: where the source has read to
// (see offset.go), with the schema pinned to it.
type rowsOffset struct {
	readState
	// Base is the schema in force when the epoch that ended at this offset
	// started; Schema is the schema after it.
	Base   *row.Schema
	Schema *row.Schema
}

// rowsDoc is the JSON of a Rows offset: the files part, which is the same
// as a Source offset and loads the format before the watermark too, with
// the two schemas.
type rowsDoc struct {
	offsetDoc
	Base   *row.Schema `json:"base,omitempty"`
	Schema *row.Schema `json:"schema,omitempty"`
}

func encodeRowsOffset(offset rowsOffset) ([]byte, error) {
	timings, started := measuring()
	data, err := json.Marshal(rowsDoc{offsetDoc: docOf(offset.readState), Base: offset.Base, Schema: offset.Schema})
	timings.addOffset(started, int64(len(data)))
	return data, err
}

func decodeRowsOffset(encoded []byte) (rowsOffset, error) {
	if len(encoded) == 0 {
		return rowsOffset{}, nil
	}
	timings, started := measuring()
	defer func() { timings.addOffset(started, int64(len(encoded))) }()
	var doc rowsDoc
	if err := json.Unmarshal(encoded, &doc); err != nil {
		return rowsOffset{}, fmt.Errorf("invalid offset: %w", err)
	}
	state, err := doc.state()
	if err != nil {
		return rowsOffset{}, err
	}
	return rowsOffset{readState: state, Base: doc.Base, Schema: doc.Schema}, nil
}
