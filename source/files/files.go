// Package files is a stream source that reads files from a directory or an
// object-store prefix, in the style of Databricks Auto Loader: it lists the
// prefix, and reads each new file exactly once.
//
//	orders := files.Source[Order]("orders", "s3://landing/orders/", format.JSONLines[Order]())
//	raw := p.Read(orders)
//
// The URL is anything storage.Open accepts: a local path, file://, mem:// or
// s3:// (package storage/s3 is imported, so s3:// always works). s3:// URLs
// take credentials from the AWS_* environment, unless the context carries an
// opener (storage.WithOpener) or the source has one (WithOpener), for
// example from s3.Opener with explicit settings.
//
// # Files
//
// Files must be immutable once visible: once a file appears under the
// prefix, its content must not change, and it must stay until it has been
// processed (a replay reads it again). Write each file atomically (write
// elsewhere, then rename; an S3 PUT is atomic). The offset records each
// file's size and ETag (or modification time where the backend has no
// ETag).
//
// A file that no longer matches what the offset recorded for it is an
// error, and stays an error: Read fails rather than return different rows
// on a replay, and every later listing fails too. That second check is
// what makes a broken writer loud. The source skips a processed file by
// key, so bytes appended to it after it was read would otherwise never be
// read and nothing would say so. The way out is to make the file match
// again, or to rebuild the pipeline from the start of its sources
// (engine.FullRefresh).
//
// SettleFor is for a writer that cannot rename and appends to the file
// under its final name: the source then leaves a file alone until it has
// stopped changing, so it is read once and whole instead of halfway.
//
// Keys with a segment that starts with '.' or '_' (for example "_SUCCESS"
// or ".part-0.tmp") are ignored. A file that appears later is picked up
// even if its key sorts before files already read.
//
// # Offsets
//
// The offset is the set of files processed so far, sorted by key, as JSON:
// {"files": [{"key": ..., "size": ..., "etag": ...}, ...]}. Each epoch
// (Latest) adds up to MaxFilesPerEpoch new keys, in key order. Read(from, to)
// reads the files in to that are not in from, in key order, so a replay of
// the same range returns the same batch. The offset grows with the number of
// files; compacting it to a high-water mark is planned for phase 3.
//
// # Checking for new files
//
// Latest and Backlog are called on every trigger tick, and most of those
// calls find nothing new. Listing the folder to learn that costs a stat per
// file, so the source avoids it: once a listing has found no file outside
// the offset, it keeps the backend's revision token (storage.Revisioner),
// and while that token stays the same it reports "nothing new" without
// listing. For a local folder the token is the modification time of each
// directory, which a file system updates when an entry is added, so a check
// costs one stat whatever the number of files. A backend without a cheap
// check, S3 among them, lists as before. The source lists anyway every 30
// seconds, which bounds how late a file is noticed on a file system whose
// directory times lag.
//
// # Measuring where the time goes
//
// The engine times an epoch in five steps, and none of them is "listing"
// or "decoding": a Rows source does most of its work in Latest, which the
// engine counts as planning. MeasureInto makes the source add up, by
// itself, the time it spends listing the folder, fetching file bytes,
// decoding them, and encoding and decoding its offset. It is off by
// default and costs nothing when off (one atomic load per operation, no
// clock readings), and it is for the harnesses in bench/, not for
// production. See Timings.
//
// Every row is a change with weight +1: the source is append-only.
package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/readsize"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	_ "github.com/uhstray-io/stream/storage/s3" // so that s3:// URLs always work
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// Option configures Source.
type Option func(*config)

type config struct {
	maxFiles int
	maxBytes int64
	settle   time.Duration
	glob     string
	open     storage.Opener
	skip     bool
	onSkip   func(*BadRecordError)

	// Rows only.
	mode       row.Evolution
	fold       bool
	schema     *row.Schema
	sample     int
	readerOpts []format.RowsOption
}

// MaxFilesPerEpoch limits how many new files one epoch reads. n <= 0 means
// no limit. The default is no limit for Source and 1000 for Rows.
func MaxFilesPerEpoch(n int) Option { return func(c *config) { c.maxFiles = n } }

// MaxBytesPerEpoch limits the total size of the new files one epoch reads,
// so that a large backlog is processed in several epochs instead of being
// held in memory at once. An epoch always takes at least one file, even a
// larger one. n <= 0 means no limit. The default is no limit for Source and
// DefaultMaxBytesPerEpoch for Rows.
//
// Splitting a backlog does not affect exactly-once processing: each epoch's
// files are recorded in its offset, and later epochs take the files that no
// offset holds yet.
func MaxBytesPerEpoch(n int64) Option { return func(c *config) { c.maxBytes = n } }

// DefaultMaxBytesPerEpoch is the MaxBytesPerEpoch default of Rows.
const DefaultMaxBytesPerEpoch = 128 << 20

// SettleFor leaves a file alone until it has not been modified for d, so
// that a writer which appends to a file under its final name is read once,
// whole, rather than caught halfway. d <= 0, the default, reads a file as
// soon as it is listed, which is right for a writer that renames each
// finished file into place.
//
// A file read halfway is never lost quietly: whatever the window, a file
// that no longer matches what the offset recorded for it fails the next
// listing (see the package documentation). The window is what turns that
// failure into an ordinary read for a writer that cannot rename.
//
// d is compared with the backend's modification time for the file, so it
// is only as good as that clock. Make it comfortably larger than the
// backend's timestamp granularity and than the difference between the two
// clocks: S3 reports whole seconds, so a file there can look up to a
// second older than it is, which takes a second off the window.
func SettleFor(window time.Duration) Option { return func(cfg *config) { cfg.settle = window } }

// WithOpener makes the source open its URL with open (for example one built
// by s3.Opener with explicit credentials) instead of storage.Open. It takes
// precedence over an opener carried by the context (see storage.WithOpener).
func WithOpener(open storage.Opener) Option { return func(c *config) { c.open = open } }

// openBucket opens url with the configured opener, or else storage.Open,
// which honours an opener carried by ctx.
func (c *config) openBucket(ctx context.Context, url string) (storage.Bucket, error) {
	if c.open != nil {
		return c.open(ctx, url)
	}
	return storage.Open(ctx, url)
}

// Glob reads only files whose key, relative to the source prefix, matches
// pattern with path.Match. '*' does not match '/': use "*.jsonl" for files
// directly under the prefix and "*/*.jsonl" for one level of subdirectories.
// A malformed pattern makes Latest fail.
func Glob(pattern string) Option { return func(c *config) { c.glob = pattern } }

// SkipBadRecords makes the source skip records that cannot be decoded,
// instead of failing the epoch (the default). onSkip, if not nil, is called
// for each skipped record; use it to log them. It can be called from
// several goroutines, and again for the same record when the engine replays
// an epoch.
//
// A skipped record is lost data, so the source always counts it, callback
// or not: the source implements SkipReporter, whose Skipped method reports
// how many records the last epoch dropped, how many were dropped in all,
// and the last of them. The count is what makes a dropped record impossible
// to miss; the callback is for the detail of each one.
//
// A skipped record is the line where the decode error starts: the source
// blanks that line and decodes the file again. This suits JSON Lines and CSV
// records on one line. An error that has no line number, and for CSV an
// error on the first line of the file (the header), still fails the epoch.
func SkipBadRecords(onSkip func(*BadRecordError)) Option {
	return func(c *config) { c.skip, c.onSkip = true, onSkip }
}

// BadRecordError reports a record that could not be decoded: the file, the
// 1-based line where the record starts (0 if unknown) and the cause, which
// is usually a *format.DecodeError.
type BadRecordError struct {
	File string
	Line int
	Err  error
}

func (e *BadRecordError) Error() string {
	return fmt.Sprintf("files: %s: %v", e.File, e.Err)
}

func (e *BadRecordError) Unwrap() error { return e.Err }

// Source returns a source that reads the files under url with codec. See the
// package documentation.
//
// name keys the source's offsets in checkpoints. It is required, and it must
// stay the same when the landing location moves: with a new name, every
// file would be read again.
func Source[T comparable](name, url string, codec format.Codec[T], opts ...Option) typed.Source[T] {
	var cfg config
	for _, o := range opts {
		o(&cfg)
	}
	return &source[T]{name: name, url: url, codec: codec, cfg: cfg}
}

type source[T comparable] struct {
	name  string
	url   string
	codec format.Codec[T]
	cfg   config

	idle  idleCache
	skips skipTally
	read  readsize.Last

	mu sync.Mutex
	b  storage.Bucket
}

var (
	_ typed.AppendOnlySource = (*source[int])(nil)
	_ SkipReporter           = (*source[int])(nil)
)

func (s *source[T]) Name() string { return s.name }

// Skipped implements SkipReporter: the records SkipBadRecords dropped.
func (src *source[T]) Skipped() SkipStats { return src.skips.stats() }

// AppendOnly implements stream.AppendOnlySource: file rows are only added.
func (s *source[T]) AppendOnly() bool { return true }

// Kind returns "files", the kind of this source.
func (s *source[T]) Kind() string { return "files" }

// Path returns the URL the source reads, with the Glob pattern, if any,
// joined to its path.
func (s *source[T]) Path() string { return SourcePath(s.url, s.cfg.glob) }

// Backlog returns how many matching files, and how many bytes, are not yet
// read past the offset from. It lists the folder once and reads no file.
func (s *source[T]) Backlog(ctx context.Context, from []byte) (files int, bytes int64, err error) {
	b, err := s.bucket(ctx)
	if err != nil {
		return 0, 0, err
	}
	rev, same := s.idle.unchanged(ctx, b, from)
	if same {
		return 0, 0, nil
	}
	done, err := decodeOffset(from)
	if err != nil {
		return 0, 0, s.errorf("%w", err)
	}
	files, bytes, held, err := backlog(ctx, b, s.cfg, done, s.errorf)
	if err == nil {
		s.idle.listed(rev, from, files == 0 && !held)
	}
	return files, bytes, err
}

func (s *source[T]) bucket(ctx context.Context) (storage.Bucket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.b == nil {
		b, err := s.cfg.openBucket(ctx, s.url)
		if err != nil {
			return nil, fmt.Errorf("files %s: %w", s.url, err)
		}
		s.b = b
	}
	return s.b, nil
}

func (s *source[T]) Latest(ctx context.Context, from typed.Offset) (typed.Offset, error) {
	b, err := s.bucket(ctx)
	if err != nil {
		return nil, err
	}
	rev, same := s.idle.unchanged(ctx, b, from)
	if same {
		return from, nil
	}
	done, err := decodeOffset(from)
	if err != nil {
		return nil, s.errorf("%w", err)
	}
	added, held, err := listNew(ctx, b, s.cfg, done, s.errorf)
	if err != nil {
		return from, err
	}
	s.idle.listed(rev, from, len(added) == 0 && !held)
	if len(added) == 0 {
		return from, nil
	}
	return encodeOffset(union(done, added))
}

// listNew lists the files under the prefix that match the options and are
// not in done (sorted by key), in key order, up to MaxFilesPerEpoch and
// MaxBytesPerEpoch.
func listNew(ctx context.Context, bucket storage.Bucket, cfg config, done []fileEntry, errorf func(string, ...any) error) ([]fileEntry, bool, error) {
	added, _, held, err := listNewMore(ctx, bucket, cfg, done, errorf)
	return added, held, err
}

// listNewMore is listNew that also reports whether a limit left new files
// out (more files wait for the next epoch).
func listNewMore(ctx context.Context, bucket storage.Bucket, cfg config, done []fileEntry, errorf func(string, ...any) error) (added []fileEntry, more, held bool, err error) {
	if cfg.glob != "" {
		if _, err := path.Match(cfg.glob, ""); err != nil {
			return nil, false, false, errorf("glob %q: %w", cfg.glob, err)
		}
	}
	timings, started := measuring()
	var size, seen int64
	full := false
	now := time.Now()
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			timings.addList(started, seen)
			return nil, false, false, errorf("list: %w", err)
		}
		seen++
		take, young, err := cfg.consider(done, info, now, errorf)
		if err != nil {
			timings.addList(started, seen)
			return nil, false, false, err
		}
		held = held || young
		if !take {
			continue
		}
		if full || cfg.maxBytes > 0 && len(added) > 0 && size+info.Size > cfg.maxBytes {
			timings.addList(started, seen)
			return added, true, held, nil
		}
		added = append(added, entryOf(info))
		size += info.Size
		full = cfg.maxFiles > 0 && len(added) >= cfg.maxFiles
	}
	timings.addList(started, seen)
	return added, false, held, nil
}

// backlog counts the files under the prefix that match the options and are
// not in done, and their total size, from one listing without reading any
// file. The per-epoch limits do not apply: this is everything waiting.
func backlog(ctx context.Context, bucket storage.Bucket, cfg config, done []fileEntry, errorf func(string, ...any) error) (files int, bytes int64, held bool, err error) {
	if cfg.glob != "" {
		if _, err := path.Match(cfg.glob, ""); err != nil {
			return 0, 0, false, errorf("glob %q: %w", cfg.glob, err)
		}
	}
	timings, started := measuring()
	var seen int64
	now := time.Now()
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			timings.addList(started, seen)
			return 0, 0, false, errorf("list: %w", err)
		}
		seen++
		take, young, err := cfg.consider(done, info, now, errorf)
		if err != nil {
			timings.addList(started, seen)
			return 0, 0, false, err
		}
		held = held || young
		if !take {
			continue
		}
		files++
		bytes += info.Size
	}
	timings.addList(started, seen)
	return files, bytes, held, nil
}

// consider classifies one listed object against the offset. take says it is
// input this epoch may read; young says it is new but still inside its
// settle window (SettleFor), so the folder must be listed again rather than
// reported as fully consumed.
//
// A file the offset already records has been read, so its content must not
// change. If it no longer matches, the listing fails: bytes appended to a
// recorded file would never be read, because the source skips a file by
// key, and content that replaced it would make a replay return different
// rows. The per-read check in fetch covers only the window between planning
// an epoch and reading it; this is the same check for the rest of the
// file's life, and it is what keeps the loss from being silent.
func (cfg config) consider(done []fileEntry, info storage.ObjectInfo, now time.Time, errorf func(string, ...any) error) (take, young bool, err error) {
	if ignored(info.Key) || !cfg.matches(info.Key) {
		return false, false, nil
	}
	if was, found := recorded(done, info.Key); found {
		if cur := entryOf(info); cur != was {
			return false, false, changed(errorf, was, cur)
		}
		return false, false, nil
	}
	if cfg.settle > 0 && now.Sub(info.ModTime) < cfg.settle {
		return false, true, nil
	}
	return true, false, nil
}

// SourcePath returns url with the glob pattern, if any, joined to its path
// (before any query string): the files a source made with Glob(glob)
// reads, as its Path method reports it. Wrappers can use it to describe a
// source without opening it.
func SourcePath(url, glob string) string {
	if glob == "" {
		return url
	}
	base, query, hasQuery := strings.Cut(url, "?")
	out := strings.TrimSuffix(base, "/") + "/" + glob
	if hasQuery {
		out += "?" + query
	}
	return out
}

// union returns the entries of done and added, sorted by key.
func union(done, added []fileEntry) []fileEntry {
	timings, started := measuring()
	all := append(slices.Clone(done), added...)
	slices.SortFunc(all, func(a, b fileEntry) int { return strings.Compare(a.Key, b.Key) })
	timings.addOffset(started, 0) // no JSON here: the bytes are counted where it is encoded
	return all
}

func (s *source[T]) errorf(format string, args ...any) error {
	return fmt.Errorf("files source %s (%s): "+format, append([]any{s.name, s.url}, args...)...)
}

func (c config) matches(key string) bool {
	if c.glob == "" {
		return true
	}
	ok, _ := path.Match(c.glob, key)
	return ok
}

// ignored reports whether a key has a hidden segment ('.' or '_' first).
func ignored(key string) bool {
	for seg := range strings.SplitSeq(key, "/") {
		if strings.HasPrefix(seg, ".") || strings.HasPrefix(seg, "_") {
			return true
		}
	}
	return false
}

func (s *source[T]) Read(ctx context.Context, from, to typed.Offset) (zset.Batch[T], error) {
	done, err := decodeOffset(from)
	if err != nil {
		return nil, s.errorf("%w", err)
	}
	upto, err := decodeOffset(to)
	if err != nil {
		return nil, s.errorf("%w", err)
	}
	var files []fileEntry
	for _, f := range upto {
		if !contains(done, f.Key) {
			files = append(files, f)
		}
	}
	if len(files) != len(upto)-len(done) {
		return nil, s.errorf("read range: the from offset is not a subset of the to offset")
	}
	s.read.Record(from, to, sizeOf(files))
	if len(files) == 0 {
		return nil, nil
	}
	b, err := s.bucket(ctx)
	if err != nil {
		return nil, err
	}
	// The files are independent: decode them in parallel, and keep their
	// rows, errors and skipped records in key order (see decodeOrdered).
	type fileRows struct {
		rows    []T
		skipped []*BadRecordError
	}
	var out zset.Batch[T]
	skips := skipCounter{onSkip: s.cfg.onSkip}
	workers := decodeWorkers(len(files))
	cfg := orderedConfig{workers: workers, window: 4 * workers, budget: s.cfg.maxBytes,
		cost: func(i int) int64 { return files[i].Size }}
	_, err = decodeOrdered(ctx, len(files), cfg, struct{}{}, func(struct{}, struct{}) bool { return true },
		func(ctx context.Context, i int, _ struct{}) unitResult[struct{}, fileRows] {
			var fr fileRows
			rows, err := s.readFile(ctx, b, files[i], func(bad *BadRecordError) { fr.skipped = append(fr.skipped, bad) })
			fr.rows = rows
			return unitResult[struct{}, fileRows]{out: fr, err: err}
		},
		func(_ int, fr fileRows) error {
			for _, bad := range fr.skipped {
				skips.add(bad)
			}
			for _, r := range fr.rows {
				out = append(out, zset.Change[T]{Row: r, Weight: 1})
			}
			return nil
		})
	if err != nil {
		return nil, err
	}
	// The epoch is named by the offset it ends at, so reading it again
	// (a replay after a crash) does not count its records twice.
	s.skips.record(to, skips.dropped, skips.last)
	return out, nil
}

// readFile decodes every row of one file, applying the bad-record policy;
// skipped records go to skipped. It fails if the file no longer matches the
// size and version in the offset.
func (s *source[T]) readFile(ctx context.Context, b storage.Bucket, f fileEntry, skipped func(*BadRecordError)) ([]T, error) {
	data, err := fetch(ctx, b, f, s.errorf, nil)
	if err != nil {
		return nil, err
	}
	cfg := s.cfg
	cfg.onSkip = skipped
	var rows []T
	timings, started := measuring()
	err = decodeSkipping(f.Key, data, s.codec.Name() == "csv", cfg, func(data []byte) error {
		var err error
		rows, err = decodeAll(s.codec, data)
		return err
	})
	timings.addDecode(started, int64(len(data)))
	return rows, err
}

// fetch is fetchBytes, timed when a harness asked for it (MeasureInto).
func fetch(ctx context.Context, b storage.Bucket, f fileEntry, errorf func(string, ...any) error, buf []byte) ([]byte, error) {
	timings, started := measuring()
	data, err := fetchBytes(ctx, b, f, errorf, buf)
	timings.addFetch(started, int64(len(data)))
	return data, err
}

// fetchBytes reads a whole file after checking that it still matches its
// offset entry (size and ETag or modification time). The file is read
// into buf[:size] when buf is large enough, else into a new buffer.
func fetchBytes(ctx context.Context, bucket storage.Bucket, file fileEntry, errorf func(string, ...any) error, buf []byte) ([]byte, error) {
	info, err := bucket.Stat(ctx, file.Key)
	if err != nil {
		return nil, errorf("%w", err)
	}
	if now := entryOf(info); now != file {
		return nil, changed(errorf, file, now)
	}
	rc, err := bucket.Open(ctx, file.Key)
	if err != nil {
		return nil, errorf("%w", err)
	}
	defer rc.Close()
	// Read exactly the recorded size into one buffer of that size, then
	// make sure the file does not go on.
	var data []byte
	if int64(cap(buf)) >= file.Size {
		data = buf[:file.Size]
	} else {
		data = make([]byte, file.Size)
	}
	n, err := io.ReadFull(rc, data)
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) && file.Size > 0 {
		now := file
		now.Size = int64(n)
		return nil, changed(errorf, file, now)
	}
	if err != nil {
		return nil, errorf("read %s: %w", file.Key, err)
	}
	var more [1]byte
	if m, _ := io.ReadFull(rc, more[:]); m > 0 {
		now := file
		now.Size = file.Size + 1 // at least
		return nil, changed(errorf, file, now)
	}
	return data, nil
}

// decodeSkipping runs decode on data. On a decode error it applies the
// bad-record policy: by default the error is returned as a *BadRecordError;
// with SkipBadRecords the bad line is blanked and decode runs again on the
// whole file. header says the first line of the file is a header (CSV),
// whose errors are never skipped. Errors that are not about one record
// (no line number, or a new column under FailOnNewColumns) are never
// skipped either.
func decodeSkipping(key string, data []byte, header bool, cfg config, decode func([]byte) error) error {
	for {
		err := decode(data)
		if err == nil {
			return nil
		}
		bad := &BadRecordError{File: key, Err: err}
		var de *format.DecodeError
		if errors.As(err, &de) {
			bad.Line = de.Line
		}
		if !cfg.skip || bad.Line <= 0 || errors.Is(err, row.ErrNewColumn) || (header && bad.Line == firstLine(data)) {
			return bad
		}
		var ok bool
		if data, ok = blankLine(data, bad.Line); !ok {
			return bad
		}
		if cfg.onSkip != nil {
			cfg.onSkip(bad)
		}
	}
}

// changed is the error for a file that differs from what its offset entry
// recorded.
func changed(errorf func(string, ...any) error, was, now fileEntry) error {
	return errorf("file %s changed after it was planned (was size %d etag %q mtime %v, now size %d etag %q mtime %v): files must be immutable once visible",
		was.Key, was.Size, was.ETag, was.ModTime, now.Size, now.ETag, now.ModTime)
}

func decodeAll[T any](codec format.Codec[T], data []byte) ([]T, error) {
	var rows []T
	for row, err := range codec.Decode(bytes.NewReader(data)) {
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// firstLine returns the 1-based number of the first non-blank line.
func firstLine(data []byte) int {
	n := 1
	for l := range bytes.Lines(data) {
		if len(bytes.TrimSpace(l)) > 0 {
			return n
		}
		n++
	}
	return 0
}

// blankLine returns data with the content of line n (1-based) removed and
// its newline kept, so that later lines keep their numbers. It reports false
// if the line does not exist or is already blank (no progress possible).
func blankLine(data []byte, n int) ([]byte, bool) {
	start := 0
	for i := 1; i < n; i++ {
		j := bytes.IndexByte(data[start:], '\n')
		if j < 0 {
			return nil, false
		}
		start += j + 1
	}
	end := len(data)
	if j := bytes.IndexByte(data[start:], '\n'); j >= 0 {
		end = start + j
	}
	if len(bytes.TrimSpace(data[start:end])) == 0 {
		return nil, false
	}
	out := make([]byte, 0, len(data)-(end-start))
	out = append(out, data[:start]...)
	return append(out, data[end:]...), true
}

// fileEntry is one processed file in an offset: its key and the size and
// version it had when it was planned.
type fileEntry struct {
	Key  string `json:"key"`
	Size int64  `json:"size"`
	// ETag is the backend's version tag. ModTime is recorded only when
	// there is no ETag.
	ETag    string    `json:"etag,omitempty"`
	ModTime time.Time `json:"mtime,omitzero"`
}

func entryOf(info storage.ObjectInfo) fileEntry {
	e := fileEntry{Key: info.Key, Size: info.Size, ETag: info.ETag}
	if e.ETag == "" {
		e.ModTime = info.ModTime.UTC()
	}
	return e
}

// contains reports whether the sorted entries hold key.
func contains(entries []fileEntry, key string) bool {
	_, found := recorded(entries, key)
	return found
}

// recorded returns what the sorted entries hold for key.
func recorded(entries []fileEntry, key string) (fileEntry, bool) {
	index, found := slices.BinarySearchFunc(entries, key, func(entry fileEntry, target string) int { return strings.Compare(entry.Key, target) })
	if !found {
		return fileEntry{}, false
	}
	return entries[index], true
}

// TODO(phase 3): the offset lists every file ever processed, so it grows
// without bound. Compact it to a high-water mark plus a recent set, as
// planned in plans/development/2026-12-07-stream-engine-foundation.md
// (section 6.6 and section 9, phase 3).
type offsetDoc struct {
	Files []fileEntry `json:"files"`
}

func encodeOffset(files []fileEntry) (typed.Offset, error) {
	timings, started := measuring()
	data, err := json.Marshal(offsetDoc{Files: files})
	timings.addOffset(started, int64(len(data)))
	if err != nil {
		return nil, err
	}
	return typed.Offset(data), nil
}

// decodeOffset returns the entries of an offset, sorted by key; nil for the
// beginning.
func decodeOffset(o typed.Offset) ([]fileEntry, error) {
	if len(o) == 0 {
		return nil, nil
	}
	timings, started := measuring()
	defer func() { timings.addOffset(started, int64(len(o))) }()
	var doc offsetDoc
	if err := json.Unmarshal(o, &doc); err != nil {
		return nil, fmt.Errorf("invalid offset: %w", err)
	}
	for i := 1; i < len(doc.Files); i++ {
		if doc.Files[i-1].Key >= doc.Files[i].Key {
			return nil, errors.New("invalid offset: files are not sorted by key, or repeat")
		}
	}
	return doc.Files, nil
}
