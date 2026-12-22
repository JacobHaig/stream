package stream

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// Evolution is what a file source does when the data has fields that its
// schema lacks.
type Evolution = row.Evolution

// The evolution modes.
const (
	// AddNewColumns adds new fields as columns, and widens a column's type
	// when needed (int to double). The default.
	AddNewColumns = row.AddNewColumns
	// Rescue keeps the schema; new fields and values of the wrong type go
	// to the _rescued_data column as JSON.
	Rescue = row.Rescue
	// FailOnNewColumns stops with an error when a new field appears.
	FailOnNewColumns = row.FailOnNewColumns
	// NoEvolution keeps the schema and drops new fields.
	NoEvolution = row.NoEvolution
)

// sources makes the sources of both front ends, so that ReadFiles in Go and
// read_files in SQL give equal sources for equal arguments.
func (p *Pipeline) sources() bind.Sources {
	return pipelineSources{open: p.opener, defaults: p.readDefaults}
}

// pipelineSources makes sources that open storage with the pipeline's
// opener, when it has one, and fills in the pipeline's default read_files
// options.
type pipelineSources struct {
	open     storage.Opener
	defaults map[string]string
}

// readFilesOptions are the read_files options a file source understands.
var readFilesOptions = map[string]bool{
	"format": true, "schemaevolutionmode": true, "pathglobfilter": true, "header": true,
	"delimiter": true, "sep": true, "maxfilesperepoch": true, "maxbytesperepoch": true, "inferschema": true,
	"settlefor": true, "ingestmode": true, "skipmode": true, "chunkretries": true,
	"schemapolicy": true, "memorybound": true, "schemahints": true,
}

// noOpReadOptions maps a read_files option to the value that is already the
// file source's behaviour, so that setting it changes nothing. ReadFiles
// removes these, because a source's description is its identity: it is what
// a table's fingerprint hashes, and the fingerprint must describe the
// pipeline, not the loader that built it. Loading a project through its
// stream.yaml fills in the config's own schema_evolution default, and that
// alone used to give a table a different fingerprint from the same
// definition loaded any other way, so the first run after the switch
// recomputed the table for nothing.
//
// Only an option with one fixed default belongs here. maxFilesPerEpoch and
// maxBytesPerEpoch do not: their defaults belong to the file source and may
// change, so a value written there stays part of the definition.
var noOpReadOptions = map[string]string{
	"schemaevolutionmode": row.AddNewColumns.String(),
	"ingestmode":          files.Strict.String(), "skipmode": files.SkipRecord.String(), "schemapolicy": files.EvolveSchema.String(),
}

func (ps pipelineSources) ReadFiles(name, url string, opts map[string]string) (plan.Source, error) {
	merged := make(map[string]string, len(opts)+len(ps.defaults))
	for k, v := range ps.defaults {
		merged[k] = v
	}
	for k, v := range opts {
		merged[k] = v
	}
	opts = merged
	if url == "" {
		return nil, errors.New("empty path")
	}
	var unknown []string
	for k := range opts {
		if !readFilesOptions[k] {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		known := make([]string, 0, len(readFilesOptions))
		for k := range readFilesOptions {
			known = append(known, k)
		}
		msg := "unknown read_files option " + strings.Join(unknown, ", ")
		if h := bind.DidYouMean(unknown[0], known); h != "" {
			msg += "; " + h
		}
		return nil, errors.New(msg)
	}
	switch f := strings.ToLower(opts["format"]); f {
	case "json", "csv":
		opts["format"] = f
	case "":
		return nil, errors.New("read_files needs a format: format => 'json' or 'csv'")
	default:
		return nil, fmt.Errorf("unsupported format %q: use json or csv", f)
	}
	if _, _, err := fileOptions(opts); err != nil {
		return nil, err
	}
	// After fileOptions, so that an unparseable value is still an error.
	for k, noOp := range noOpReadOptions {
		if v, ok := opts[k]; ok && strings.EqualFold(v, noOp) {
			delete(opts, k)
		}
	}
	return &fileSource{name: name, url: url, opts: opts, opener: ps.open}, nil
}

func (ps pipelineSources) ReadTable(location string) (plan.Source, error) {
	return ps.tableFeed(FeedName(location), location), nil
}

// ReadTableAt returns the rows of the table at location at one version
// (FROM t AT (...)). Its name is the feed's name with the version after
// it, so that two versions of one table are two sources.
func (sources pipelineSources) ReadTableAt(location string, travelAt bind.At) (plan.Source, error) {
	travel := table.At{Version: travelAt.Version, Timestamp: travelAt.Timestamp, Tag: travelAt.Tag}
	var suffix string
	switch {
	case travelAt.Tag != "":
		if err := table.CheckTagName(travelAt.Tag); err != nil {
			return nil, err
		}
		suffix = "tag_" + travelAt.Tag
	case !travelAt.Timestamp.IsZero():
		suffix = "ts_" + strconv.FormatInt(travelAt.Timestamp.UnixMicro(), 10)
	default:
		suffix = "v" + strconv.FormatInt(travelAt.Version, 10)
	}
	return table.RowsAt(FeedName(location)+"_at_"+suffix, location, travel, sources.tableOptions()...), nil
}

// TableChanges returns the changes of versions first to last of the table
// at location (table_changes).
func (sources pipelineSources) TableChanges(location string, first, last int64) (plan.Source, error) {
	name := fmt.Sprintf("%s_changes_%d_%d", FeedName(location), first, last)
	return table.ChangeRows(name, location, first, last, sources.tableOptions()...), nil
}

// tableOptions are the options of a source over a stored table.
func (sources pipelineSources) tableOptions() []table.SourceOption {
	if sources.open != nil {
		return []table.SourceOption{table.Opener(sources.open)}
	}
	return nil
}

func (ps pipelineSources) tableFeed(name, location string, options ...table.SourceOption) *table.RowsSource {
	return table.Rows(name, location, append(ps.tableOptions(), options...)...)
}

// FeedName returns the default source name for the change feed of the table
// at location: its last path element, with characters that are not valid in
// a source name replaced by '_'. "s3://lake/shop/bronze/" gives "bronze".
// The name keys the feed's progress, so it stays the same if the lake moves.
// A path may also use the separator of this system: on Windows
// C:\lake\bronze gives "bronze" too.
func FeedName(location string) string {
	loc := location
	if _, rest, ok := strings.Cut(loc, "://"); ok {
		loc = rest
	}
	seps := "/" + string(filepath.Separator) // "//" on Unix, so only '/'
	loc = strings.TrimRight(loc, seps)
	if i := strings.LastIndexAny(loc, seps); i >= 0 {
		loc = loc[i+1:]
	}
	out := []rune(loc)
	for i, r := range out {
		if !(r == '-' || r == '_' || r == '.' || unicode.IsLetter(r) || unicode.IsDigit(r)) {
			out[i] = '_'
		}
	}
	name := string(out)
	if name == "" || name == "." || name == ".." {
		return "table_feed"
	}
	return name
}

// fileSource is a read_files source. It opens the underlying file source
// on first use, so that building a pipeline reads nothing.
type fileSource struct {
	name, url string
	opts      map[string]string
	opener    storage.Opener // nil: the opener of the context, or the default

	once sync.Once
	src  plan.Source
	err  error

	// area is where the engine told the source to keep state of its own,
	// held until the source is opened because opening it is lazy.
	areaMu sync.Mutex
	area   storage.Bucket
}

// Evolution returns the schema evolution mode the source reads with. It
// implements plan.EvolvingSource, which a data contract reads to reject a
// mode that would hide a new field from the contract's own check. The
// option is read from the map rather than from the opened source, because
// opening is lazy and the plan is checked before anything is read.
func (source *fileSource) Evolution() row.Evolution {
	mode, err := row.ParseEvolution(source.opts["schemaevolutionmode"])
	if err != nil {
		return row.AddNewColumns // the default; an unparseable value is an error elsewhere
	}
	return mode
}

// UseCheckpointArea gives the source a directory of its own under the
// pipeline's checkpoints, where a file source keeps its read set. The
// underlying source is opened lazily, so the bucket is held until it is.
func (source *fileSource) UseCheckpointArea(bucket storage.Bucket) {
	source.areaMu.Lock()
	source.area = bucket
	source.areaMu.Unlock()
	if opened, err := source.open(); err == nil {
		source.handArea(opened)
	}
}

// handArea passes the checkpoint area, if the engine gave one, to the
// source that was just opened.
func (source *fileSource) handArea(opened plan.Source) {
	source.areaMu.Lock()
	bucket := source.area
	source.areaMu.Unlock()
	if bucket == nil {
		return
	}
	if keeper, ok := opened.(interface{ UseCheckpointArea(storage.Bucket) }); ok {
		keeper.UseCheckpointArea(bucket)
	}
}

// SharesRows reports whether rows from one file can share storage.
func (source *fileSource) SharesRows() bool { return source.opts["format"] == "json" }

// Name implements plan.Source.
func (s *fileSource) Name() string { return s.name }

// String describes the source as read_files(...), for plans and
// fingerprints.
func (s *fileSource) String() string {
	keys := make([]string, 0, len(s.opts))
	for k := range s.opts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString("read_files('" + strings.ReplaceAll(s.url, "'", "''") + "'")
	for _, k := range keys {
		b.WriteString(", " + k + " => '" + strings.ReplaceAll(s.opts[k], "'", "''") + "'")
	}
	b.WriteString(")")
	return b.String()
}

func (s *fileSource) open() (plan.Source, error) {
	s.once.Do(func() {
		if s.src, s.err = openFiles(s.name, s.url, s.opts, s.opener); s.err == nil {
			s.handArea(s.src)
		}
	})
	return s.src, s.err
}

// Schema implements plan.Source.
func (s *fileSource) Schema(ctx context.Context) (*row.Schema, error) {
	src, err := s.open()
	if err != nil {
		return nil, err
	}
	return src.Schema(ctx)
}

// Latest implements plan.Source.
func (s *fileSource) Latest(ctx context.Context, from []byte) ([]byte, error) {
	src, err := s.open()
	if err != nil {
		return nil, err
	}
	return src.Latest(ctx, from)
}

// LatestWithin stops at most parts files past from. The engine calls it
// instead of Latest for a pipeline that a cost budget throttles.
func (source *fileSource) LatestWithin(ctx context.Context, from []byte, parts int) ([]byte, error) {
	inner, err := source.open()
	if err != nil {
		return nil, err
	}
	bounded, canStopShort := inner.(interface {
		LatestWithin(ctx context.Context, from []byte, parts int) ([]byte, error)
	})
	if !canStopShort {
		return inner.Latest(ctx, from)
	}
	return bounded.LatestWithin(ctx, from, parts)
}

// Read implements plan.Source.
func (s *fileSource) Read(ctx context.Context, from, to []byte) (plan.Batch, error) {
	src, err := s.open()
	if err != nil {
		return plan.Batch{}, err
	}
	return src.Read(ctx, from, to)
}

// ReadsInPieces implements plan.ChunkedSource, when the file source behind
// it does: a file larger than the node is one epoch, read a piece at a time.
func (source *fileSource) ReadsInPieces(ctx context.Context, from, upto []byte) (bool, error) {
	inner, err := source.open()
	if err != nil {
		return false, err
	}
	if chunked, ok := inner.(plan.ChunkedSource); ok {
		return chunked.ReadsInPieces(ctx, from, upto)
	}
	return false, nil
}

// ReadChunked implements plan.ChunkedSource. A source that cannot read in
// pieces gives the whole range as one.
func (source *fileSource) ReadChunked(ctx context.Context, from, upto []byte, each func(plan.Batch) error) error {
	inner, err := source.open()
	if err != nil {
		return err
	}
	if chunked, ok := inner.(plan.ChunkedSource); ok {
		return chunked.ReadChunked(ctx, from, upto, each)
	}
	batch, err := inner.Read(ctx, from, upto)
	if err != nil {
		return err
	}
	return each(batch)
}

// AppendOnly implements plan.AppendOnlySource: new files only add rows.
func (s *fileSource) AppendOnly() bool { return true }

// Inputs implements plan.InputNamer: the files the source read in
// (from, upto], which is what runtime lineage names.
func (source *fileSource) Inputs(ctx context.Context, from, upto []byte) ([]lineage.File, error) {
	opened, err := source.open()
	if err != nil {
		return nil, err
	}
	namer, canName := opened.(plan.InputNamer)
	if !canName {
		return nil, fmt.Errorf("source %s cannot name the files it read", source.name)
	}
	return namer.Inputs(ctx, from, upto)
}

// SampleRead implements plan.SampleSource, when the file source behind it
// does: a data preview reads only its first files, and the running
// pipeline's own offsets are untouched.
func (source *fileSource) SampleRead(ctx context.Context, maxRows int, maxBytes int64) (plan.SampleResult, error) {
	inner, err := source.open()
	if err != nil {
		return plan.SampleResult{}, err
	}
	return plan.ReadSample(ctx, inner, maxRows, maxBytes)
}

// SchemaAt returns the schema in force at an offset, when the underlying
// source can tell (the engine uses it to report schema changes).
func (s *fileSource) SchemaAt(ctx context.Context, at []byte) (*row.Schema, error) {
	src, err := s.open()
	if err != nil {
		return nil, err
	}
	sa, ok := src.(interface {
		SchemaAt(context.Context, []byte) (*row.Schema, error)
	})
	if !ok {
		return src.Schema(ctx)
	}
	return sa.SchemaAt(ctx, at)
}

// SchemaChanges returns what the epoch (from, to] changed in the schema,
// when the underlying source can tell.
func (s *fileSource) SchemaChanges(ctx context.Context, from, to []byte) ([]row.Change, error) {
	src, err := s.open()
	if err != nil {
		return nil, err
	}
	sc, ok := src.(interface {
		SchemaChanges(context.Context, []byte, []byte) ([]row.Change, error)
	})
	if !ok {
		return nil, nil
	}
	return sc.SchemaChanges(ctx, from, to)
}

// The optional source methods that fileSource forwards.
var (
	_ plan.Source           = (*fileSource)(nil)
	_ plan.AppendOnlySource = (*fileSource)(nil)
	_ plan.ChunkedSource    = (*fileSource)(nil)
	_ interface {
		SchemaAt(context.Context, []byte) (*row.Schema, error)
		SchemaChanges(context.Context, []byte, []byte) ([]row.Change, error)
		Kind() string
		Path() string
		Backlog(context.Context, []byte) (int, int64, time.Time, error)
		ReadBytes([]byte, []byte) (int64, bool)
		UseCheckpointArea(storage.Bucket)
	} = (*fileSource)(nil)
)

// ReadBytes returns the bytes that the source's last read of
// (fromOffset, toOffset] covered, for the engine's event log. ok is false
// when the underlying source does not count them, or has not read that
// range.
func (source *fileSource) ReadBytes(fromOffset, toOffset []byte) (int64, bool) {
	underlying, err := source.open()
	if err != nil {
		return 0, false
	}
	counter, ok := underlying.(interface {
		ReadBytes(fromOffset, toOffset []byte) (int64, bool)
	})
	if !ok {
		return 0, false
	}
	return counter.ReadBytes(fromOffset, toOffset)
}

// Kind returns the kind of source, for dashboards.
func (s *fileSource) Kind() string { return "files" }

// Path returns where the source reads from, for dashboards. It does no I/O.
func (s *fileSource) Path() string { return files.SourcePath(s.url, s.opts["pathglobfilter"]) }

// Backlog returns how many files and bytes after from are not read yet,
// and when the oldest of them was last written: the landing time a
// freshness backlog age counts from. oldest is the zero time when no file
// waits, and also when the underlying source cannot date what waits.
func (source *fileSource) Backlog(ctx context.Context, from []byte) (files int, bytes int64, oldest time.Time, err error) {
	opened, err := source.open()
	if err != nil {
		return 0, 0, time.Time{}, err
	}
	counter, ok := opened.(interface {
		Backlog(context.Context, []byte) (int, int64, time.Time, error)
	})
	if !ok {
		return 0, 0, time.Time{}, nil
	}
	return counter.Backlog(ctx, from)
}
