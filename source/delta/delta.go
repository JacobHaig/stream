// Package delta reads a Delta Lake table as a source of a pipeline. It
// never writes to the table.
//
//	orders, err := delta.New("orders", "s3://lake/orders", nil)
//
// The location is the table's folder, the one that holds _delta_log. It is
// anything storage.Open accepts; s3:// and other remote schemes need their
// storage package to be imported.
//
// # What it gives
//
// The first read gives the rows of the table at its newest version. Every
// later read gives what the commits since then changed: a row of an added
// file with weight 1, a row of a removed file with weight -1. An UPDATE
// rewrites whole files, and the rows it left alone cancel out. A commit that
// says it changes no rows (dataChange is false, as for OPTIMIZE) gives
// nothing, and is trusted.
//
// Rows can therefore be taken back, so the source is not append-only: it can
// feed a materialized view, and not a streaming table.
//
// The offset is a version of one table, {"table": <id>, "version": <n>}. The
// log and the data files do not change once written, so a range of versions
// always reads the same.
//
// # Checkpoints
//
// A version is read from the newest classic checkpoint at or before it
// (<v>.checkpoint.parquet, or every part of a multi-part one), found from
// the version _last_checkpoint names and by a listing when that hint is
// missing, stale or past the version, and then the JSON log entries after
// it. With no checkpoint the log is read from version 0. Delta deletes log
// entries (after 30 days by default) once a checkpoint covers them, so an
// offset older than the oldest checkpoint left cannot be read again: the
// error asks for a full refresh.
//
// A checkpoint does not say which versions before it changed the rows, so
// Latest replays the log from the offset when it can, to report no change
// when there is none. A column added before the checkpoint takes the place
// the checkpoint's schema gives it; only columns added after it are moved to
// the end.
//
// # What it refuses
//
// It refuses, with an error that names the cause:
//
//   - V2 checkpoints (<v>.checkpoint.<uuid>.json or .parquet, and a
//     classic one that names sidecar files) when the table cannot be read
//     without one;
//   - reader features it does not know, among them deletionVectors,
//     timestampNtz, typeWidening and variantType, and column mapping when it
//     is switched on;
//   - column types other than string, boolean, binary, byte, short, integer,
//     long, float, double, decimal, date, timestamp, struct, array
//     and map with string keys;
//   - a data file outside the table's folder, as a shallow clone has;
//   - a data file that VACUUM removed while a range still needed it.
//
// A decimal(p,s) column reads into an exact DECIMAL(p, s), whichever way the
// file stores it: as an INT32, an INT64 or two's-complement bytes. A file
// written before the column was widened to a larger precision or scale is
// read rescaled; one with a larger scale or more whole digits than the
// column is refused.
//
// A change of the table's schema that only adds columns is followed. New
// columns go to the end, whatever place Delta gives them. Any other change
// asks for a full refresh of the pipeline.
package delta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/internal/nodemem"
	"github.com/uhstray-io/stream/internal/readsize"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// maxSampleFiles is how many data files a preview opens at most.
const maxSampleFiles = 32

// New returns the Delta table at location as a source. name keys the
// source's offsets in checkpoints, so it must not change when the table
// moves. open opens the location; nil is the opener the context carries,
// or storage.Open. Nothing is read until the source is used.
func New(name, location string, open storage.Opener) (plan.Source, error) {
	if name == "" {
		return nil, errors.New("delta: the source needs a name")
	}
	if strings.TrimSpace(location) == "" {
		return nil, fmt.Errorf("delta: source %s: the table needs a location", name)
	}
	return &source{name: name, log: tableLog{location: location, opener: open}}, nil
}

type source struct {
	// Last remembers the bytes the last read covered, for the engine's
	// event log.
	readsize.Last
	name string
	log  tableLog
}

var (
	_ plan.Source           = (*source)(nil)
	_ plan.AppendOnlySource = (*source)(nil)
	_ plan.ChunkedSource    = (*source)(nil)
	_ plan.SampleSource     = (*source)(nil)
	_ plan.InputNamer       = (*source)(nil)
)

func (src *source) Name() string { return src.name }

// Kind names this kind of source for the dashboard.
func (src *source) Kind() string { return "delta" }

// Path is the table's location, for the dashboard.
func (src *source) Path() string { return shown(src.log.location) }

// String describes the source in plans. It is part of the definition of
// every table that reads the source, so reading from another location is a
// change of the table.
func (src *source) String() string { return fmt.Sprintf("read_delta(%q)", src.Path()) }

// AppendOnly implements plan.AppendOnlySource.
func (src *source) AppendOnly() bool { return false }

func (src *source) errorf(text string, args ...any) error {
	return fmt.Errorf("delta: source %s (%s): "+text, append([]any{src.name, src.Path()}, args...)...)
}

// shown returns a location as errors and plans may print it: a URL without its
// password, query and fragment, where a token can be.
func shown(location string) string {
	if !strings.Contains(location, "://") {
		return location
	}
	parsed, err := url.Parse(location)
	if err != nil {
		return "a URL that cannot be parsed"
	}
	parsed.RawQuery, parsed.Fragment, parsed.RawFragment = "", "", ""
	return parsed.Redacted()
}

// offset is a position in the table's log.
type offset struct {
	Table   string `json:"table"`
	Version int64  `json:"version"`
}

// parseOffset reads an offset; started is false for the beginning, which is
// before version 0.
func parseOffset(text []byte) (position offset, started bool, err error) {
	if len(text) == 0 {
		return offset{Version: -1}, false, nil
	}
	if err := json.Unmarshal(text, &position); err != nil || position.Version < 0 || position.Table == "" {
		return offset{}, false, fmt.Errorf("invalid offset %q", text)
	}
	return position, true, nil
}

// resolve returns the table at an offset, nil at the beginning. It fails if
// another table has taken the location since.
func (src *source) resolve(ctx context.Context, position offset, started bool) (*snapshot, error) {
	if !started {
		return nil, nil
	}
	snap, err := src.log.at(ctx, position.Version)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	if snap.tableID != position.Table {
		return nil, src.recreated(position)
	}
	return snap, nil
}

func (src *source) recreated(position offset) error {
	return src.errorf("the table was dropped or recreated after the source offset (version %d of table id %s); "+
		"run a full refresh of the pipeline", position.Version, position.Table)
}

// Schema returns the schema of the newest version.
func (src *source) Schema(ctx context.Context) (*row.Schema, error) {
	snap, err := src.newest(ctx)
	if err != nil {
		return nil, err
	}
	return snap.schema, nil
}

func (src *source) newest(ctx context.Context) (*snapshot, error) {
	version, err := src.log.newest(ctx)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	snap, err := src.log.at(ctx, version)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	return snap, nil
}

// SchemaAt returns the schema at an offset, nil at the beginning.
func (src *source) SchemaAt(ctx context.Context, position []byte) (*row.Schema, error) {
	parsed, started, err := parseOffset(position)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	snap, err := src.resolve(ctx, parsed, started)
	if snap == nil {
		return nil, err
	}
	return snap.schema, nil
}

// SchemaChanges returns what changed in the schema between two offsets.
func (src *source) SchemaChanges(ctx context.Context, from, upto []byte) ([]row.Change, error) {
	before, err := src.SchemaAt(ctx, from)
	if err != nil {
		return nil, err
	}
	after, err := src.SchemaAt(ctx, upto)
	if err != nil {
		return nil, err
	}
	return row.Diff(before, after), nil
}

// Latest returns the newest version, or from when no commit after it
// changed the table's rows.
func (src *source) Latest(ctx context.Context, from []byte) ([]byte, error) {
	start, started, err := parseOffset(from)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	version, err := src.log.newest(ctx)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	if version < start.Version {
		return nil, src.recreated(start)
	}
	before, err := src.resolve(ctx, start, started)
	if err != nil {
		return nil, err
	}
	snap, err := src.log.at(ctx, version)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	changed := snap.changed
	if changed == snap.floor && start.Version < snap.floor {
		// The snapshot starts at a checkpoint past the offset, which does
		// not say whether the versions between changed the rows.
		switch {
		case before != nil:
			exact, err := src.log.advance(ctx, before, version, nil)
			if err != nil {
				return nil, src.errorf("%w", err)
			}
			changed = exact.changed
		case len(snap.files) == 0:
			changed = -1 // from the beginning, an empty table has nothing to read
		}
	}
	if changed <= start.Version {
		return from, nil
	}
	return snap.offset(), nil
}

// changes returns the table at upto, and the files whose rows the range
// (from, upto] adds or takes back, sorted by path.
func (src *source) changes(ctx context.Context, from, upto []byte) (*snapshot, []fileChange, error) {
	start, started, err := parseOffset(from)
	if err != nil {
		return nil, nil, src.errorf("%w", err)
	}
	end, ended, err := parseOffset(upto)
	if err != nil {
		return nil, nil, src.errorf("%w", err)
	}
	if end.Version < start.Version {
		return nil, nil, src.errorf("read range (%d, %d] is reversed", start.Version, end.Version)
	}
	if !ended {
		return nil, nil, nil
	}
	before, err := src.resolve(ctx, start, started)
	if err != nil {
		return nil, nil, err
	}
	weights := map[string]fileChange{}
	var after *snapshot
	if before == nil {
		if after, err = src.resolve(ctx, end, ended); err != nil {
			return nil, nil, err
		}
		for path, file := range after.files {
			weights[path] = fileChange{file, 1}
		}
	} else {
		// A file that the range both adds and removes is not read at all.
		after, err = src.log.advance(ctx, before, end.Version, func(file dataFile, weight int64) {
			weight += weights[file.path].weight
			weights[file.path] = fileChange{file, weight}
		})
		if err != nil {
			return nil, nil, src.errorf("%w", err)
		}
		if after.tableID != end.Table {
			return nil, nil, src.recreated(end)
		}
	}
	files := make([]fileChange, 0, len(weights))
	for _, change := range weights {
		if change.weight != 0 {
			files = append(files, change)
		}
	}
	slices.SortFunc(files, func(left, right fileChange) int { return strings.Compare(left.path, right.path) })
	return after, files, nil
}

// Inputs implements plan.InputNamer. It names the files whose rows the range
// took back as well: they were read too.
func (src *source) Inputs(ctx context.Context, from, upto []byte) ([]lineage.File, error) {
	_, files, err := src.changes(ctx, from, upto)
	if err != nil {
		return nil, err
	}
	inputs := make([]lineage.File, len(files))
	for index, file := range files {
		inputs[index] = lineage.File{Key: file.path, Size: file.size}
	}
	return inputs, nil
}

// Read implements plan.Source. The rows are read against the schema at
// upto.
func (src *source) Read(ctx context.Context, from, upto []byte) (plan.Batch, error) {
	snap, files, err := src.changes(ctx, from, upto)
	if err != nil || snap == nil {
		return plan.Batch{}, err
	}
	var whole plan.Batch
	err = src.readPieces(ctx, snap, files, math.MaxInt64, func(piece plan.Batch) error {
		whole = piece
		return nil
	})
	if err != nil {
		return plan.Batch{}, err
	}
	src.Record(from, upto, sizeOf(files))
	if takesBack(files) {
		whole.Rows = zset.Consolidate(whole.Rows)
	}
	return whole, nil
}

// rowExpansion is how many bytes of memory a byte of a data file is taken
// to need: Parquet is encoded by column and compressed, and rows are not.
const rowExpansion = 4

// rowOverhead is the memory a change takes beside the bytes of its row.
const rowOverhead = 32

// ReadsInPieces implements plan.ChunkedSource: it reports whether the rows
// of the range are likely to be more than the node can hold. A range that
// takes rows back is read whole, because the rows a rewritten file kept
// cancel out only when both files are there.
func (src *source) ReadsInPieces(ctx context.Context, from, upto []byte) (bool, error) {
	_, files, err := src.changes(ctx, from, upto)
	if err != nil || takesBack(files) {
		return false, err
	}
	return !nodemem.Detect().Within(ctx).Fits(sizeOf(files) * rowExpansion), nil
}

// ReadChunked implements plan.ChunkedSource.
func (src *source) ReadChunked(ctx context.Context, from, upto []byte, each func(plan.Batch) error) error {
	snap, files, err := src.changes(ctx, from, upto)
	if err != nil || snap == nil {
		return err
	}
	if takesBack(files) {
		whole, err := src.Read(ctx, from, upto)
		if err != nil {
			return err
		}
		return each(whole)
	}
	// A piece grows by appending, which can hold its rows twice for a moment.
	err = src.readPieces(ctx, snap, files, nodemem.Detect().Within(ctx).Bytes/2, each)
	if err != nil {
		return err
	}
	src.Record(from, upto, sizeOf(files))
	return nil
}

// readPieces reads the files in order and gives each their changes, in
// pieces that end once they hold pieceBytes. There is always at least one,
// which carries the schema.
func (src *source) readPieces(ctx context.Context, snap *snapshot, files []fileChange, pieceBytes int64, each func(plan.Batch) error) error {
	piece := plan.Batch{Schema: snap.schema}
	var held int64
	given := false
	for _, file := range files {
		err := src.readFile(ctx, snap, file, readBuffer, nil, math.MaxInt, func(rows []row.Row) error {
			for _, line := range rows {
				held += int64(len(line.Encoding())) + rowOverhead
			}
			piece.Rows = appendRows(piece.Rows, rows, file.weight)
			if held < pieceBytes {
				return nil
			}
			full := piece
			piece, held, given = plan.Batch{Schema: snap.schema}, 0, true
			return each(full)
		})
		if err != nil {
			return err
		}
	}
	if given && len(piece.Rows) == 0 {
		return nil
	}
	return each(piece)
}

func takesBack(files []fileChange) bool {
	return slices.ContainsFunc(files, func(file fileChange) bool { return file.weight < 0 })
}

func sizeOf(files []fileChange) (total int64) {
	for _, file := range files {
		total += file.size
	}
	return total
}

func appendRows(batch zset.Batch[row.Row], rows []row.Row, weight int64) zset.Batch[row.Row] {
	batch = slices.Grow(batch, len(rows))
	for _, line := range rows {
		batch = append(batch, zset.Change[row.Row]{Row: line, Weight: weight})
	}
	return batch
}

// readFile gives each the first count rows of a data file, in order.
func (src *source) readFile(ctx context.Context, snap *snapshot, file fileChange, buffer int, limit *budget, count int, each func([]row.Row) error) error {
	fail := func(err error) error { return src.errorf("data file %s: %w", file.path, err) }
	bucket, err := src.log.open(ctx)
	if err != nil {
		return fail(err)
	}
	reader, err := openFile(ctx, bucket, snap, file.dataFile, buffer, limit)
	if err != nil {
		return fail(err)
	}
	defer reader.close()
	for count > 0 {
		rows, err := reader.next(count)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fail(err)
		}
		if err := each(rows); err != nil {
			return err
		}
		count -= len(rows)
	}
	return nil
}

// SampleRead implements plan.SampleSource: the first rows of the newest
// version, its files in order of their path. maxBytes bounds what is read of
// the data files. The log has to be read from the newest checkpoint to
// know which files those are, so only ctx bounds that.
func (src *source) SampleRead(ctx context.Context, maxRows int, maxBytes int64) (plan.SampleResult, error) {
	var result plan.SampleResult
	if maxRows <= 0 {
		return result, nil
	}
	// A source of its own, so that the running pipeline's is not disturbed.
	private := &source{name: src.name, log: tableLog{location: src.log.location, opener: src.log.opener}}
	snap, err := private.newest(ctx)
	if err != nil {
		return result, err
	}
	_, files, err := private.changes(ctx, nil, snap.offset())
	if err != nil {
		return result, err
	}
	if maxBytes <= 0 {
		maxBytes = math.MaxInt64
	}
	limit := &budget{left: maxBytes}
	result.Batch.Schema = snap.schema
	for _, file := range files {
		if len(result.Batch.Rows) > maxRows || result.Files == maxSampleFiles || limit.left == 0 {
			result.Truncated = true
			break
		}
		start := len(result.Batch.Rows)
		// One row past the limit tells a full sample from a cut one.
		err := private.readFile(ctx, snap, file, previewBuffer, limit, maxRows+1-start, func(rows []row.Row) error {
			result.Batch.Rows = appendRows(result.Batch.Rows, rows, 1)
			return nil
		})
		if err != nil && !limit.spent {
			return plan.SampleResult{}, err
		}
		result.Files++
		if end := min(len(result.Batch.Rows), maxRows); end > start {
			result.Spans = append(result.Spans, plan.Span{Name: file.path, Start: start, End: end})
		}
		if limit.spent {
			result.Truncated = true
			break
		}
	}
	if limit.spent && len(result.Batch.Rows) == 0 {
		return plan.SampleResult{}, src.errorf("the preview budget of %d bytes is too small to read the first rows", maxBytes)
	}
	if len(result.Batch.Rows) > maxRows {
		result.Batch.Rows, result.Truncated = result.Batch.Rows[:maxRows], true
	}
	result.Bytes = maxBytes - limit.left
	return result, nil
}

func (snap *snapshot) offset() []byte {
	text, _ := json.Marshal(offset{Table: snap.tableID, Version: snap.version}) // two plain fields cannot fail
	return text
}
