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
	"github.com/uhstray-io/stream/internal/filetiming"
	"github.com/uhstray-io/stream/internal/ingeststats"
	"github.com/uhstray-io/stream/internal/nodemem"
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

// Evolve sets how Rows reads unexpected fields and values (mode) and
// when the schema may change (policy). The defaults are row.AddNewColumns
// and EvolveSchema. The mode applies after the initial schema is known
// (see Rows). Typed sources always use the schema of their Go type.
func Evolve(mode row.Evolution, policy SchemaPolicy) Option {
	return func(cfg *config) { cfg.mode, cfg.policy = mode, policy }
}

// SharesRows reports whether rows from one file can share storage.
func (source *RowsSource) SharesRows() bool { return source.format.Name == "json" }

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
	seals sealCache
	skips skipTally
	read  readsize.Last
	set   readSet

	mu      sync.Mutex
	b       storage.Bucket
	initial *row.Schema    // the inferred initial schema, once known
	pinned  *row.Schema    // the schema at the last offset seen
	offsets [2]savedOffset // endpoints of the last planned epoch
	cache   *epochCache    // the rows decoded by the last Latest
	next    *prefetched    // the next epoch, being decoded ahead
}

// decodedRows keeps the coordinates and changes of one successful decode
// together through speculation, prefetch and the epoch cache.
type decodedRows struct {
	rows    zset.Batch[row.Row]
	origins []Origin
}

func (batch decodedRows) usable(ctx context.Context) bool {
	return len(batch.origins) == len(batch.rows) || !captureOrigins(ctx)
}

// Planning already has both immutable schemas and both read states.
// Keep them through the reads, schema checks and lineage calls that
// follow. Compare private copies since callers own the encoded bytes.
type savedOffset struct {
	encoded []byte
	value   rowsOffset
}

func (src *RowsSource) offset(encoded []byte) (rowsOffset, error) {
	if len(encoded) == 0 {
		return rowsOffset{}, nil
	}
	src.mu.Lock()
	for index := range src.offsets {
		saved := &src.offsets[index]
		if bytes.Equal(encoded, saved.encoded) {
			value := saved.value
			src.mu.Unlock()
			return value, nil
		}
	}
	src.mu.Unlock()
	return decodeRowsOffset(encoded)
}

type epochCache struct {
	skips    *ingeststats.Counts
	from, to []byte
	decodedRows
}

var _ SkipReporter = (*RowsSource)(nil)

// Name implements plan.Source.
func (s *RowsSource) Name() string { return s.name }

// UseCheckpointArea implements the engine's optional interface for a
// source that keeps state of its own: the source puts its read set in
// bucket, a directory of its own under the pipeline's checkpoints. A
// source without one keeps no read set (see readset.go).
func (src *RowsSource) UseCheckpointArea(bucket storage.Bucket) { src.set.use(bucket) }

// Skipped implements SkipReporter: the input this source skipped. The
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
	revision, same := reader.idle.unchanged(ctx, bucket, from)
	if same {
		return waiting{}, nil
	}
	start, err := reader.offset(from)
	if err != nil {
		return waiting{}, reader.errorf("%w", err)
	}
	sealed := reader.seals.start(ctx, bucket, from)
	files, bytes, oldest, held, err := backlog(ctx, bucket, reader.cfg, start.readState, &reader.set, sealed.seal, reader.errorf)
	if err != nil {
		return waiting{}, err
	}
	reader.idle.listed(revision, from, files == 0 && !held, sealed.since)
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
	pinned, err := s.offset(at)
	if err != nil {
		return nil, s.errorf("%w", err)
	}
	return pinned.Schema, nil
}

// SchemaChanges returns the schema changes of the epoch (from, to]:
// row.Diff of the schema at from (none at the beginning) and the schema at
// to. It reads only the offsets. table.RowsSource has the same method.
func (s *RowsSource) SchemaChanges(_ context.Context, from, to []byte) ([]row.Change, error) {
	start, err := s.offset(from)
	if err != nil {
		return nil, s.errorf("%w", err)
	}
	end, err := s.offset(to)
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
	files, _, err := listNew(ctx, b, sampleCfg, readState{}, &s.set, seal{}, s.errorf)
	if err != nil {
		return nil, err
	}
	schema, err := s.decodeFiles(ctx, b, row.MustSchema(), row.AddNewColumns, files, nil, func([]row.Row, []Origin) {}, true)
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

// latest applies this epoch's file limit without changing the source settings.
func (src *RowsSource) latest(ctx context.Context, from []byte, limited config) ([]byte, error) {
	limited = limited.within(ctx)
	bucket, err := src.bucket(ctx)
	if err != nil {
		return nil, err
	}
	rev, same := src.idle.unchanged(ctx, bucket, from)
	if same {
		return from, nil
	}
	start, err := src.offset(from)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	base := start.Schema
	if len(from) == 0 {
		if base, err = src.initialSchema(ctx); err != nil {
			return nil, err
		}
	}
	sealed := src.seals.start(ctx, bucket, from)
	added, more, scan, err := listNewMore(ctx, bucket, limited, start.readState, &src.set, sealed.seal, src.errorf)
	if err != nil {
		return nil, err
	}
	plan := planEpoch(limited, src.format.Name, added)
	if len(plan.files) == 0 {
		src.idle.listed(rev, from, scan.complete && !scan.held, sealed.since)
		src.seals.finish(from, from, sealed, scan.sealOf())
		return from, nil
	}
	// Planning may decode a different range from the one a recompute
	// consumes. Charge retries immediately and skips only on a cache hit.
	var planned *ingeststats.Counts
	if counts := ingeststats.From(ctx); counts != nil && !plan.split {
		planned = new(ingeststats.Counts)
		ctx = planned.Context(ctx)
		defer func() { counts.Retries.Add(planned.Retries.Load()) }()
	}
	var skips skipCounter
	skips.reportRecordsTo(ctx, src.cfg, &src.skips, src.name)
	var batch decodedRows
	var end *row.Schema
	var after readState
	var passed []readSetEntry
	if plan.split {
		// The file does not fit the node, so its rows cannot be kept for
		// Read to take: find the schema of the whole file, which the
		// offset pins, and let the epoch decode the rows as it runs.
		end, err = src.scanSchema(ctx, bucket, plan, base)
		more = false // the file is the whole epoch; there is nothing to read ahead
	} else {
		batch, end, err = src.nextEpoch(ctx, from, base, plan.files, &skips)
	}
	if err == nil {
		after, passed = scan.next(plan.files)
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
	target := rowsOffset{readState: after, Base: base, Schema: end}
	upto, err := encodeRowsOffset(target)
	if err != nil {
		return nil, err
	}
	// The epoch is named by the offset it ends at, so decoding it again
	// (Read without the cache, or a replay after a crash) does not count
	// its records twice.
	src.skips.record(upto, skips.dropped, skips.last)
	src.idle.listed(rev, upto, scan.complete && !scan.held, sealed.since)
	src.seals.finish(from, upto, sealed, scan.sealOf())
	src.mu.Lock()
	src.offsets = [2]savedOffset{{bytes.Clone(from), start}, {bytes.Clone(upto), target}}
	if !plan.split {
		// A file read in pieces is read again as the epoch runs: keeping
		// its rows here is the memory the pieces exist to avoid.
		src.cache = &epochCache{from: src.offsets[0].encoded, to: src.offsets[1].encoded, decodedRows: batch, skips: planned}
	}
	src.pinned = end
	src.mu.Unlock()
	if more && !nodemem.Shared(ctx) {
		// The rows of the next epoch would be held from now until it is
		// read, however long that is, and nobody has set that memory aside.
		src.prefetch(ctx, bucket, upto, after, end, limited)
	}
	return upto, nil
}

// scanSchema reads the plan's one large file a piece at a time and
// returns the schema the whole of it evolves to, keeping no rows. The
// offset at the end of the epoch pins that schema, so every piece is
// normalized to the schema of the file as a whole and the rows the epoch
// gives are exactly the rows of reading the file whole.
//
// It costs a pass over the file. A file small enough to hold is decoded
// once, here, and its rows are kept for Read to take; a file larger than
// the node cannot be kept, so its schema is found first and its rows are
// decoded again as the epoch runs.
func (src *RowsSource) scanSchema(ctx context.Context, bucket storage.Bucket, plan epochPlan,
	base *row.Schema) (*row.Schema, error) {
	// The scan is not the ingestion: what it leaves out is counted,
	// reported and quarantined when the epoch reads the file, so nothing
	// here reaches a quarantine or the skipped-record count. Retries are
	// the exception, because the scan really does retry a backend that
	// fails, and a count of them that left those out would be wrong.
	cfg := src.cfg.within(ctx)
	cfg.quarantine = nil
	end := base
	err := plan.pieces(ctx, bucket, cfg, src.format.Name, &src.skips, src.errorf, func(rng fileRange, body []byte) error {
		after := end
		err := readUnit(ctx, cfg, &src.skips, func() (err error) {
			_, after, err = src.decodeChunk(ctx, bucket, end, rng, body, nil, nil)
			return err
		})
		if err != nil {
			if cfg.skipsUnit(ctx, err) && cfg.skipMode == SkipSegment {
				// The epoch will leave this piece out too, and a piece
				// that is left out evolves nothing.
				return nil
			}
			return err // SkipFile stops here, as the epoch will
		}
		end = after
		return nil
	})
	if err != nil && cfg.skipsUnit(ctx, err) {
		// Either the bytes of a piece could not be read, so that where it
		// ends is not known and the rest of the file cannot be found, or
		// the ingestion gives up on a whole file at a time. The epoch
		// gives up in the same place and reads no more of the file.
		err = nil
	}
	if err != nil {
		return nil, err
	}
	return end, nil
}

// readPieces reads the plan's one large file a piece at a time, giving the
// changes of each piece to emit as it is decoded, so that the node holds
// one piece and not the file. want is the schema the epoch's offset pins:
// every piece is normalized to it, so the pieces one after another are
// exactly what reading the file whole gives. It returns the schema the
// pieces it kept evolve to, which is want unless the file read differently
// from how it did when the offset was made.
func (src *RowsSource) readPieces(ctx context.Context, bucket storage.Bucket, plan epochPlan,
	base, want *row.Schema, skips *skipCounter, emit func(decodedRows) error) (*row.Schema, error) {
	end, cursor := base, readCursor{File: plan.files[0]}
	err := plan.pieces(ctx, bucket, src.cfg.within(ctx), src.format.Name, &src.skips, src.errorf, func(rng fileRange, body []byte) error {
		cursor = readCursor{File: rng.file, Done: rng.start, Lines: rng.lines}
		var batch decodedRows
		after := end
		err := readUnit(ctx, src.cfg, &src.skips, func() (err error) {
			batch, after, err = src.decodeChunk(ctx, bucket, end, rng, body, want, skips.add)
			return err
		})
		if err == nil {
			err = skips.err
		}
		if err != nil {
			if !src.cfg.skipsUnit(ctx, err) || src.cfg.skipMode == SkipFile {
				return err // SkipFile leaves out the rest of the file: see below
			}
			if report := skipSegment(ctx, src.cfg, &src.skips, src.name, rng, err); report != nil {
				return report
			}
			return nil
		}
		end = after
		return fromCaller(emit(batch))
	})
	if err != nil && src.cfg.skipsUnit(ctx, err) {
		// Either the bytes of a piece could not be read, so the piece
		// after it cannot be found, or the ingestion gives up on a whole
		// file at a time. Both leave out the rest of the file.
		if report := skipRestOfFile(ctx, src.cfg, &src.skips, src.name, &cursor, err); report != nil {
			return nil, report
		}
		err = nil
	}
	return end, err
}

// decodeChunk decodes one chunk of a file too large to read whole, from
// schema base, and returns its rows and the schema after it. body is the
// chunk's bytes when the caller has them already, nil to read them.
//
// The pieces of a file are decoded one after another, each from the schema
// the one before it ended with, exactly as the files of an epoch are. So
// the rows of the pieces are the rows of the whole file, in the same order.
//
// want is the schema to normalize the rows to, nil for the schema the
// piece itself ends with. An epoch normalizes every piece to the schema of
// the whole file, which is what reading the file whole does, so a column
// that widens in a later piece widens in the rows of the earlier ones too.
func (src *RowsSource) decodeChunk(ctx context.Context, bucket storage.Bucket, base *row.Schema, rng fileRange,
	body []byte, want *row.Schema, onSkip func(*BadRecordError)) (decodedRows, *row.Schema, error) {
	data, shift, err := chunkData(ctx, bucket, src.cfg, rng, src.format.Name, body, src.errorf)
	if err != nil {
		return decodedRows{}, nil, err
	}
	skipped := func(bad *BadRecordError) {
		shiftLines(bad, int(shift))
		if onSkip != nil {
			onSkip(bad)
		}
	}
	// A repeated CSV header is synthetic. The end of data always
	// coincides with the original end of the range.
	var batch decodedRows
	var origins *[]Origin
	if want != nil && captureOrigins(ctx) {
		origins = &batch.origins
	}
	rows, end, err := src.decodeData(rng.file.Key, data, base, src.cfg.mode, skipped, rng.end-int64(len(data)), origins)
	if err != nil {
		shiftLines(err, int(shift))
		return decodedRows{}, nil, src.badRecord(err)
	}
	out := make(zset.Batch[row.Row], 0, len(rows))
	for _, decoded := range rows {
		out = append(out, zset.Change[row.Row]{Row: decoded, Weight: 1})
	}
	if want == nil {
		want = end
	}
	batch.rows = normalize(out, want)
	return batch, end, nil
}

// A backlog is read in several epochs. While the engine runs one epoch,
// the source already decodes the files of the next one (the "prefetch"),
// so that the next Latest only checks that the listing still gives the
// same files and takes the result. The result is that of decoding them in
// Latest; when anything differs, Latest decodes the files itself.
type prefetched struct {
	counts ingeststats.Counts
	from   []byte        // the offset the next epoch starts at
	base   *row.Schema   // the schema it starts from
	done   chan struct{} // closed when the fields below are set
	files  []fileEntry
	decodedRows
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
		files, _, err := listNew(ctx, b, limited, read, &s.set, seal{}, s.errorf)
		if err != nil || len(files) == 0 || planEpoch(limited, s.format.Name, files).split {
			p.err = errors.Join(err, errNoPrefetch)
			return
		}
		p.files = files
		p.decodedRows, p.end, p.err = s.decodeEpoch(p.counts.Context(ctx), b, base, files, func(bad *BadRecordError) { p.skipped = append(p.skipped, bad) })
	}()
}

var errNoPrefetch = errors.New("nothing prefetched")

// nextEpoch returns the rows and the final schema of the epoch that starts
// at from with schema base and reads files: the prefetched result when it
// is for exactly these files and this schema, else a decode of the files.
// The skipped records go to skips either way.
func (src *RowsSource) nextEpoch(ctx context.Context, from []byte, base *row.Schema, files []fileEntry, skips *skipCounter) (decodedRows, *row.Schema, error) {
	src.mu.Lock()
	p := src.next
	src.next = nil
	src.mu.Unlock()
	if p != nil && bytes.Equal(p.from, from) {
		select {
		case <-p.done:
			matched := slices.Equal(p.files, files) && sameSchema(p.base, base)
			counts := ingeststats.From(ctx)
			if matched && counts != nil {
				counts.Retries.Add(p.counts.Retries.Load())
			}
			if p.err == nil && matched && p.usable(ctx) {
				counts.IncludeSkips(&p.counts)
				for _, bad := range p.skipped {
					skips.add(bad)
				}
				return p.decodedRows, p.end, nil
			}
		case <-ctx.Done():
			return decodedRows{}, nil, context.Cause(ctx)
		}
	}
	b, err := src.bucket(ctx)
	if err != nil {
		return decodedRows{}, nil, err
	}
	return src.decodeEpoch(ctx, b, base, files, skips.add)
}

// Read implements plan.Source: the rows of the files in to that are not in
// from, read from the schema pinned in to, with the schema at to.
//
// A caller that cannot hold a large epoch at once uses ReadChunked
// instead; the two give the same rows.
func (s *RowsSource) Read(ctx context.Context, from, to []byte) (dataflow.RowBatch, error) {
	out := dataflow.RowBatch{}
	receive := originReceiver(ctx)
	var origins []Origin
	err := s.readEpoch(ctx, from, to, func(piece dataflow.RowBatch, positions []Origin) error {
		if receive != nil {
			origins = joinOrigins(origins, positions)
		}
		out.Schema = piece.Schema
		out.Rows = append(out.Rows, piece.Rows...)
		return nil
	})
	if err != nil {
		return dataflow.RowBatch{}, err
	}
	if receive != nil {
		receive(origins)
	}
	return out, nil
}

// ReadsInPieces implements plan.ChunkedSource.
func (src *RowsSource) ReadsInPieces(ctx context.Context, from, upto []byte) (bool, error) {
	start, err := src.offset(from)
	if err != nil {
		return false, src.errorf("%w", err)
	}
	end, err := src.offset(upto)
	if err != nil {
		return false, src.errorf("%w", err)
	}
	return readsInPieces(src.cfg.within(ctx), src.format.Name, start.readState, end.readState, src.errorf)
}

// ReadChunked implements plan.ChunkedSource: it gives the epoch a piece at
// a time, so that a file larger than the node is still one epoch. Every
// piece carries the schema of the whole epoch.
func (src *RowsSource) ReadChunked(ctx context.Context, from, upto []byte, each func(dataflow.RowBatch) error) error {
	receive := originReceiver(ctx)
	return src.readEpoch(ctx, from, upto, func(piece dataflow.RowBatch, origins []Origin) error {
		if receive != nil {
			receive(origins)
		}
		return each(piece)
	})
}

func (src *RowsSource) readEpoch(ctx context.Context, from, upto []byte, emit func(dataflow.RowBatch, []Origin) error) error {
	start, err := src.offset(from)
	if err != nil {
		return src.errorf("%w", err)
	}
	end, err := src.offset(upto)
	if err != nil {
		return src.errorf("%w", err)
	}
	files, named, err := epochFiles(start.readState, end.readState, src.errorf)
	if err != nil {
		return err
	}
	if !named {
		bucket, err := src.bucket(ctx)
		if err != nil {
			return err
		}
		if files, err = replayFiles(ctx, bucket, src.cfg, &src.set, start.readState, end.readState, src.errorf); err != nil {
			return err
		}
	}
	src.read.Record(from, upto, sizeOf(files))
	if len(files) == 0 {
		return emit(dataflow.RowBatch{Schema: start.Schema}, nil)
	}
	if len(from) > 0 && start.Schema.Fingerprint() != end.Base.Fingerprint() {
		return src.errorf("read range: the schema at the from offset is not the base schema of the to offset")
	}
	src.mu.Lock()
	cached := src.cache
	if cached != nil && bytes.Equal(cached.from, from) && bytes.Equal(cached.to, upto) {
		src.cache = nil
	} else {
		if nodemem.Shared(ctx) {
			// A recompute reads another range than the one that was
			// planned, whose rows would be held beside it.
			src.cache = nil
		}
		cached = nil
	}
	src.mu.Unlock()
	// Every piece carries the schema the offset pins, so a caller that
	// takes the pieces one at a time sees what a caller of Read sees.
	sent := false
	send := func(batch decodedRows) error {
		sent = true
		return emit(dataflow.RowBatch{Schema: end.Schema, Rows: batch.rows}, batch.origins)
	}
	if cached != nil && cached.usable(ctx) {
		ingeststats.From(ctx).IncludeSkips(cached.skips)
		if err := send(cached.decodedRows); err != nil {
			return err
		}
	} else {
		bucket, err := src.bucket(ctx)
		if err != nil {
			return err
		}
		var skips skipCounter
		skips.reportRecordsTo(ctx, src.cfg, &src.skips, src.name)
		evolved := end.Base
		var batch decodedRows
		for len(files) > 0 {
			plan := nextReadPlan(src.cfg.within(ctx), src.format.Name, files)
			if plan.split {
				evolved, err = src.readPieces(ctx, bucket, plan, evolved, end.Schema, &skips, send)
			} else {
				batch, evolved, err = src.decodeEpoch(ctx, bucket, evolved, plan.files, skips.add)
			}
			files = files[len(plan.files):]
			if err != nil {
				return err
			}
			if skips.err != nil {
				return skips.err
			}
			if batch.rows != nil && len(files) > 0 {
				// A later file may have widened a column.
				batch.rows = normalize(batch.rows, end.Schema)
				if err := send(batch); err != nil {
					return err
				}
				batch = decodedRows{}
			}
		}
		if evolved.Fingerprint() != end.Schema.Fingerprint() {
			return src.errorf("replay of the epoch gave schema %v, but the offset pinned %v", evolved, end.Schema)
		}
		// Same epoch, same offset: this replaces the count Latest
		// recorded for it instead of adding to it.
		src.skips.record(upto, skips.dropped, skips.last)
		if batch.rows != nil {
			if err := send(batch); err != nil {
				return err
			}
		}
	}
	src.mu.Lock()
	src.pinned = end.Schema
	src.mu.Unlock()
	if !sent {
		// A file whose pieces were all left out gives no rows, and the
		// caller is still owed the schema of the epoch.
		return send(decodedRows{})
	}
	return nil
}

// decodeEpoch reads files in order, evolving the schema from base, and
// returns their rows (every value converted to its column's final kind) and
// the final schema.
func (s *RowsSource) decodeEpoch(ctx context.Context, b storage.Bucket, base *row.Schema, files []fileEntry, onSkip func(*BadRecordError)) (decodedRows, *row.Schema, error) {
	var batch decodedRows
	var parts [][]row.Row
	total := 0
	schema, err := s.decodeFiles(ctx, b, base, s.cfg.mode, files, onSkip, func(rows []row.Row, origins []Origin) {
		batch.origins = joinOrigins(batch.origins, origins)
		parts = append(parts, rows)
		total += len(rows)
	}, false)
	if err != nil {
		return decodedRows{}, nil, err
	}
	out := make(zset.Batch[row.Row], 0, total)
	for _, rows := range parts {
		for _, r := range rows {
			out = append(out, zset.Change[row.Row]{Row: r, Weight: 1})
		}
	}
	batch.rows = normalize(out, schema)
	return batch, schema, nil
}

// decodeFiles decodes files in key order from schema start in the given
// mode, passes the rows of each file (or part of a file) to keep, in
// order, and returns the final schema. The files are decoded in parallel
// (see decodeOrdered), whole or in parts (see units); the rows, the schema,
// the errors and the calls of the onSkip callback are those of decoding
// the files one after another.
func (s *RowsSource) decodeFiles(ctx context.Context, b storage.Bucket, start *row.Schema, mode row.Evolution, files []fileEntry, onSkip func(*BadRecordError), keep func([]row.Row, []Origin), prefixOnly bool) (*row.Schema, error) {
	type unitRows struct {
		rows    []row.Row
		origins []Origin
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
		ctx = new(ingeststats.Counts).Context(ctx)
	}
	capture := !prefixOnly && captureOrigins(ctx)
	units := s.units(files, prefixOnly)
	shared := make([]sharedFile, len(files)) // the content of the files decoded in parts
	workers := decodeWorkers(len(units))
	limited := s.cfg.within(ctx)
	cfg := orderedConfig{workers: workers, window: 4 * workers, budget: limited.epochBytes(),
		cost: func(i int) int64 { return units[i].size }, firstAlone: start.Len() == 0}
	return decodeOrdered(ctx, len(units), cfg, start, sameSchema,
		func(ctx context.Context, i int, from *row.Schema) unitResult[*row.Schema, unitRows] {
			u := units[i]
			var out unitRows
			var origins *[]Origin
			if capture {
				origins = &out.origins
			}
			skipped := func(bad *BadRecordError) { out.skipped = append(out.skipped, bad) }
			var end *row.Schema
			err := readUnit(ctx, sampleCfg, tally, func() (err error) {
				out = unitRows{}
				if u.parts == 1 {
					out.rows, end, err = s.decodeFile(ctx, b, files[u.file], from, mode, skipped, prefixOnly, origins)
				} else {
					out.rows, end, err = s.decodePart(ctx, b, files[u.file], &shared[u.file], u.part, u.parts, from, mode, skipped, origins)
				}
				return err
			})
			if err != nil && s.cfg.skipsUnit(ctx, err) {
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
			keep(out.rows, out.origins)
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
// records are passed to skipped in file order.
func (s *RowsSource) decodeFile(ctx context.Context, b storage.Bucket, f fileEntry, schema *row.Schema, mode row.Evolution, skipped func(*BadRecordError), prefixOnly bool, origins *[]Origin) ([]row.Row, *row.Schema, error) {
	limited := s.cfg.within(ctx)
	if prefixOnly && limited.splits(f.Size, s.format.Name) {
		// Inferring a schema from a file larger than the node may hold
		// would defeat the memory bound before a single chunk had been
		// planned. The first chunk of the file is what the inference
		// sees; a guess made from the first files does not need more.
		data, _, err := nextChunk(ctx, b, limited, readCursor{File: f}, quotedFields(s.format.Name), s.errorf)
		if err != nil {
			return nil, nil, err
		}
		rows, end, err := s.decodeData(f.Key, data, schema, mode, skipped, 0, origins)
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
	rows, end, err := s.decodeData(f.Key, data, schema, mode, skipped, 0, origins)
	return rows, end, s.badRecord(err)
}

// decodePart decodes part `part` of `parts` of file f as decodeFile
// decodes a whole file. The part is the lines that start in its share of
// the bytes; sf holds the file content, read once for all the parts. Line
// numbers in errors and skipped records count from the start of the file.
func (s *RowsSource) decodePart(ctx context.Context, b storage.Bucket, f fileEntry, sf *sharedFile, part, parts int, schema *row.Schema, mode row.Evolution, skipped func(*BadRecordError), origins *[]Origin) ([]row.Row, *row.Schema, error) {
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
	}, int64(lo), origins)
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
func (s *RowsSource) decodeData(key string, data []byte, schema *row.Schema, mode row.Evolution, skipped func(*BadRecordError), offset int64, origins *[]Origin) ([]row.Row, *row.Schema, error) {
	opts := append([]format.RowsOption{format.WithSchema(schema), format.WithEvolution(mode)}, s.cfg.readerOpts...)
	if s.cfg.fold {
		opts = append(opts, format.WithCaseInsensitiveNames())
	}
	var rows []row.Row
	var end *row.Schema
	timings, started := filetiming.Start()
	defer func() { timings.AddDecode(started, int64(len(data))) }()
	original := data
	err := s.cfg.decodeSkipping(key, data, s.format.Name == "csv", skipped, func(data []byte) error {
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
		if origins != nil {
			first := Origin{Source: s.name, File: key, Offset: offset}
			positions, err := recordOrigins(original, data, s.format.Name == "csv", first, len(rows))
			if err != nil {
				// Failure to locate a decoded row is never damaged input.
				return fromCaller(err)
			}
			*origins = positions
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
func normalize(changes zset.Batch[row.Row], schema *row.Schema) zset.Batch[row.Row] {
	floats := schema.FloatColumns()
	if len(floats) == 0 {
		return changes
	}
	var builder row.Builder
	for i := range changes {
		changes[i].Row, _ = row.WidenInts(&builder, changes[i].Row, floats)
	}
	return changes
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
	timings, started := filetiming.Start()
	data, err := json.Marshal(rowsDoc{offsetDoc: docOf(offset.readState), Base: offset.Base, Schema: offset.Schema})
	timings.AddOffset(started, int64(len(data)))
	return data, err
}

func decodeRowsOffset(encoded []byte) (rowsOffset, error) {
	if len(encoded) == 0 {
		return rowsOffset{}, nil
	}
	timings, started := filetiming.Start()
	defer func() { timings.AddOffset(started, int64(len(encoded))) }()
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
