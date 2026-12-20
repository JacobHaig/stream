package table

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/readsize"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// SourceOption configures Source.
type SourceOption func(*sourceConfig)

type sourceConfig struct {
	appendOnly bool
	maxCommits int
	open       storage.Opener
	watermark  *dataflow.DeclaredWatermark
}

// DeclaredWatermark says that the table is a streaming table of pipeline
// pipelineName that declares WATERMARK FOR column. Rows then tells the
// planner (RowsSource.DeclaredWatermark), and the pipeline that reads the
// feed bounds its state with the watermark each version records
// (Commit.Watermark). The watermark itself always comes from the commits,
// so a version the writer committed without one bounds nothing new.
func DeclaredWatermark(pipelineName, tableName, column string) SourceOption {
	return func(config *sourceConfig) {
		config.watermark = &dataflow.DeclaredWatermark{Pipeline: pipelineName, Table: tableName, Column: column}
	}
}

// Opener makes the source open its table with open (for example one
// built by s3.Opener with explicit credentials) instead of storage.Open. It
// takes precedence over an opener carried by the context (see
// storage.Opener).
func Opener(open storage.Opener) SourceOption { return func(c *sourceConfig) { c.open = open } }

// AppendOnly asserts that the table only ever receives positive weights
// (for example a streaming table), so the source can feed a streaming
// table. Without it the source reports AppendOnly() == false, which is the
// safe answer for a materialized view's change feed. With it, Read fails if
// it finds a negative weight.
func AppendOnly() SourceOption { return func(c *sourceConfig) { c.appendOnly = true } }

// MaxCommitsPerEpoch limits how many data-changing commits one epoch reads.
// n <= 0 means no limit (the default).
func MaxCommitsPerEpoch(n int) SourceOption { return func(c *sourceConfig) { c.maxCommits = n } }

// Source returns the change feed of the table at location as a
// stream.Source: each epoch reads the deltas of the commits after the
// previous offset. Commits whose DataChange is false are skipped; if only
// such commits are new, Latest reports nothing new.
//
// name keys the source's offsets in checkpoints. It is required, and must
// not change when the table moves: a new name would make the reading
// pipeline read the whole feed again into state that already holds it.
//
// The offset is JSON: {"table": <table id>, "version": <version>}. If the
// table was dropped (for example by a full refresh of the pipeline that
// writes it), or dropped and created again, Latest and Read fail with an
// error that asks for a full refresh of the reading pipeline: the old
// offset does not describe the new table.
func Source[T comparable](name, location string, opts ...SourceOption) typed.Source[T] {
	var cfg sourceConfig
	for _, o := range opts {
		o(&cfg)
	}
	return &tableSource[T]{feed: feed{name: name, loc: location, cfg: cfg}}
}

// feed is the part of a change-feed source shared by the typed Source and
// the dynamic Rows: offsets, Latest, and walking a range of commits.
type feed struct {
	name string
	loc  string
	cfg  sourceConfig
	// read remembers the bytes the last read covered, for the engine's
	// event log (see internal/readsize).
	read readsize.Last

	mu sync.Mutex
	s  *store
}

// ReadBytes returns the bytes of the data files of the versions that the
// source's last read of (fromOffset, toOffset] covered. ok is false when
// the source has not read that range.
func (tableFeed *feed) ReadBytes(fromOffset, toOffset []byte) (int64, bool) {
	return tableFeed.read.ReadBytes(fromOffset, toOffset)
}

func (t *feed) Name() string { return t.name }

// Kind returns "table", the kind of this source.
func (t *feed) Kind() string { return "table" }

// AppendOnly implements stream.AppendOnlySource.
func (t *feed) AppendOnly() bool { return t.cfg.appendOnly }

// TableLocation returns the location of the table this source reads, in
// normalized form (see NormalizeLocation). The engine compares it with ==
// to the normalized dataflow.Table.Location() of other pipelines' tables to
// order pipelines.
func (t *feed) TableLocation() string { return NormalizeLocation(t.loc) }

func (t *feed) store(ctx context.Context) (*store, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.s == nil {
		if t.cfg.open != nil {
			ctx = storage.WithOpener(ctx, t.cfg.open)
		}
		s, err := openStore(ctx, t.loc)
		if err != nil {
			return nil, err
		}
		t.s = s
	}
	return t.s, nil
}

func (t *feed) latest(ctx context.Context, from []byte) ([]byte, error) {
	return t.latestWithin(ctx, from, 0)
}

// latestWithin is latest, stopping at most parts data-changing versions
// past from. 0 means no bound of its own; MaxCommitsPerEpoch still
// applies, and the smaller of the two wins.
func (t *feed) latestWithin(ctx context.Context, from []byte, parts int) ([]byte, error) {
	bound := t.cfg.maxCommits
	if parts > 0 && (bound <= 0 || parts < bound) {
		bound = parts
	}
	var to offset
	n := 0
	var marks []versionMark
	f, err := t.after(ctx, from, func(v int64, c Commit) bool {
		to.Table = c.TableID
		if c.Watermark != nil {
			marks = append(marks, versionMark{version: v, mark: *c.Watermark})
		}
		if !c.DataChange {
			return true
		}
		to.Version, n = v, n+1
		return bound <= 0 || n < bound
	})
	if err != nil {
		return nil, err
	}
	if to.Version == 0 || to.Version == f.Version {
		return from, nil
	}
	to.Watermarks = maps.Clone(f.Watermarks)
	for _, held := range marks {
		if held.version > to.Version {
			break
		}
		if current, seen := to.Watermarks[held.mark.Column]; !seen || held.mark.Micros > current {
			if to.Watermarks == nil {
				to.Watermarks = map[string]int64{}
			}
			to.Watermarks[held.mark.Column] = held.mark.Micros
		}
	}
	return encodeOffset(to)
}

// versionMark is the watermark one version of a table records.
type versionMark struct {
	version int64
	mark    Watermark
}

// Backlog returns how many data-changing versions of the table come after
// the offset from (versions are this source's unit, in place of files),
// the total bytes of their data files, and when the oldest of them was
// committed: the landing time a freshness backlog age counts from. It
// reads the log entries in that range, not the data files. Versions that
// change no data (such as checkpoints, or commits of empty deltas) are not
// counted: the source skips them too. MaxCommitsPerEpoch does not apply.
//
// oldest is the zero time when no version waits, and also when the commit
// that waits carries no timestamp. The count tells those apart.
func (t *feed) Backlog(ctx context.Context, from []byte) (versions int, bytes int64, oldest time.Time, err error) {
	_, err = t.after(ctx, from, func(_ int64, commit Commit) bool {
		if !commit.DataChange {
			return true
		}
		if versions == 0 {
			// The commits come oldest first, so the first one counted
			// is the one the backlog age is measured from.
			oldest = commit.Timestamp
		}
		versions++
		for _, add := range commit.Adds {
			bytes += add.Bytes
		}
		return true
	})
	if err != nil {
		return 0, 0, time.Time{}, err
	}
	return versions, bytes, oldest, nil
}

// after calls fn for each commit after the offset from, oldest first, until
// fn returns false. It checks that from and every commit belong to the same
// table, and returns the decoded from.
func (t *feed) after(ctx context.Context, from []byte, fn func(v int64, c Commit) bool) (offset, error) {
	s, err := t.store(ctx)
	if err != nil {
		return offset{}, err
	}
	f, err := decodeOffset(from)
	if err != nil {
		return offset{}, s.errorf("source %s: %w", t.name, err)
	}
	latest, err := s.latest(ctx)
	if err != nil {
		return offset{}, err
	}
	if f.Version > 0 {
		if latest < f.Version {
			return offset{}, t.recreated(s, f)
		}
		c, err := s.mustReadCommit(ctx, f.Version)
		if err != nil {
			return offset{}, err
		}
		if c.TableID != f.Table {
			return offset{}, t.recreated(s, f)
		}
	}
	table := f.Table
	for v := f.Version + 1; v <= latest; v++ {
		c, err := s.mustReadCommit(ctx, v)
		if err != nil {
			return offset{}, err
		}
		if table == "" {
			table = c.TableID
		} else if c.TableID != table {
			return offset{}, t.recreated(s, f)
		}
		if !fn(v, c) {
			break
		}
	}
	return f, nil
}

// each calls fn for every commit in (from, to], oldest first, after checking
// that the range is valid and that every commit belongs to the table the
// offsets name.
func (t *feed) each(ctx context.Context, from, to []byte, fn func(s *store, f, e offset, c Commit) error) (*store, offset, offset, error) {
	s, err := t.store(ctx)
	if err != nil {
		return nil, offset{}, offset{}, err
	}
	f, err := decodeOffset(from)
	if err != nil {
		return nil, offset{}, offset{}, s.errorf("source %s: %w", t.name, err)
	}
	e, err := decodeOffset(to)
	if err != nil {
		return nil, offset{}, offset{}, s.errorf("source %s: %w", t.name, err)
	}
	if e.Version < f.Version {
		return nil, offset{}, offset{}, s.errorf("source %s: read range (%d, %d] is reversed", t.name, f.Version, e.Version)
	}
	if f.Version > 0 && f.Table != e.Table {
		return nil, offset{}, offset{}, s.errorf("source %s: read range spans two tables (ids %s and %s)", t.name, f.Table, e.Table)
	}
	var read int64
	for v := f.Version + 1; v <= e.Version; v++ {
		c, err := s.readCommit(ctx, v)
		if errors.Is(err, storage.ErrNotExist) || (err == nil && c.TableID != e.Table) {
			return nil, offset{}, offset{}, t.recreated(s, e)
		}
		if err != nil {
			return nil, offset{}, offset{}, err
		}
		for _, added := range c.Adds {
			read += added.Bytes
		}
		if err := fn(s, f, e, c); err != nil {
			return nil, offset{}, offset{}, err
		}
	}
	t.read.Record(from, to, read)
	return s, f, e, nil
}

// recreated is the error for an offset that does not describe the table at
// the location any more.
func (t *feed) recreated(s *store, o offset) error {
	return s.errorf("source %s: the table was dropped or recreated after the source offset (version %d of table id %s); run a full refresh of the reading pipeline", t.name, o.Version, o.Table)
}

type tableSource[T comparable] struct{ feed }

var _ typed.AppendOnlySource = (*tableSource[int])(nil)

func (t *tableSource[T]) Latest(ctx context.Context, from typed.Offset) (typed.Offset, error) {
	return t.latest(ctx, from)
}

// LatestWithin stops at most parts data-changing versions past from. The
// engine calls it instead of Latest for a pipeline a cost budget is
// throttling, so that the epoch reads a smaller batch. Which versions an
// epoch takes changes nothing about what the pipeline finally commits: a
// smaller batch is more epochs over the same changes.
//
// It takes and returns plain bytes, not typed.Offset, because the engine
// asks for one method that typed and dynamic sources share.
func (t *tableSource[T]) LatestWithin(ctx context.Context, from []byte, parts int) ([]byte, error) {
	return t.latestWithin(ctx, from, parts)
}

func (t *tableSource[T]) Read(ctx context.Context, from, to typed.Offset) (zset.Batch[T], error) {
	var out zset.Batch[T]
	_, _, _, err := t.each(ctx, from, to, func(s *store, _, _ offset, c Commit) error {
		if c.SchemaVersion > 0 {
			return s.errorf("source %s: the table is dynamic (it has a schema): read it with table.Rows", t.name)
		}
		if !c.DataChange {
			return nil
		}
		n := len(out)
		var err error
		if out, err = readDelta(ctx, s, c, out); err != nil {
			return err
		}
		if t.cfg.appendOnly && zset.HasRetractions(out[n:]) {
			return s.errorf("source %s: version %d has a negative weight, but the source was declared AppendOnly", t.name, c.Version)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return zset.Consolidate(out), nil
}

// offset is the position of a table source: a version of one table.
//
// Watermarks holds, by column, the largest watermark the commits up to
// Version recorded that the source has read (see Commit.Watermark): the
// bound the reader has applied to its state by the time it reaches
// Version. It never goes down, also when a later commit records no
// watermark (the writer dropped its declaration), so a reader that
// restarts from the offset keeps judging rows against the bound its state
// was cut to. An offset written before watermarks travelled has none,
// which bounds nothing.
type offset struct {
	Table      string           `json:"table"`
	Version    int64            `json:"version"`
	Watermarks map[string]int64 `json:"watermarks,omitempty"`
}

func encodeOffset(o offset) ([]byte, error) { return json.Marshal(o) }

func decodeOffset(o []byte) (offset, error) {
	var out offset
	if len(o) == 0 {
		return out, nil
	}
	if err := json.Unmarshal(o, &out); err != nil || out.Version < 0 {
		return offset{}, fmt.Errorf("invalid table source offset %q", string(o))
	}
	return out, nil
}

// NormalizeLocation returns the canonical form of a table location, so that
// two spellings of one location compare equal:
//
//   - a bare path becomes an absolute file:// URL ("./t" and "/abs/t" become
//     "file:///abs/t"); "file://localhost/x" becomes "file:///x";
//   - on Windows a file:// path is resolved as storage opens it: C:\x
//     becomes "file:///C:/x", and "file:///x" (no drive) is on the current
//     drive, so it becomes "file:///C:/x" when the current drive is C:;
//   - the scheme is lower-cased;
//   - the path is cleaned: repeated '/', "." and ".." segments and a trailing
//     '/' are removed ("mem://a//t/" becomes "mem://a/t");
//   - the query is kept, with its parameters sorted by name.
//
// NormalizeLocation(NormalizeLocation(x)) == NormalizeLocation(x). A location
// that does not parse is returned with trailing '/' removed.
func NormalizeLocation(location string) string {
	if location == "" {
		return ""
	}
	if !strings.Contains(location, "://") {
		p, ok := localURLPath(location)
		if !ok {
			return strings.TrimRight(location, "/")
		}
		return "file://" + p
	}
	u, err := url.Parse(location)
	if err != nil {
		return strings.TrimRight(location, "/")
	}
	scheme := strings.ToLower(u.Scheme)
	host := u.Host
	if scheme == "file" && host == "localhost" {
		host = ""
	}
	p := u.Path
	switch {
	case p == "":
	case scheme == "file" && runtime.GOOS == "windows":
		// On Windows, storage opens file:///C:/x as C:\x, and file:///x as
		// \x on the current drive. Resolve the path the same way, so that
		// file:///x, file:///C:/x and the bare path C:\x compare equal.
		if len(p) >= 3 && p[0] == '/' && p[2] == ':' {
			p = p[1:]
		}
		if abs, ok := localURLPath(p); ok {
			p = abs
		}
	default:
		if p = path.Clean("/" + p); p == "/" {
			p = ""
		}
	}
	out := scheme + "://" + host + p
	if u.RawQuery != "" {
		if q, err := url.ParseQuery(u.RawQuery); err == nil {
			out += "?" + q.Encode()
		} else {
			out += "?" + u.RawQuery
		}
	}
	return out
}

// localURLPath returns the path part of the file:// URL of the local path p:
// p made absolute, with forward slashes and a leading '/'. On Windows the
// drive letter is upper-cased, so C:\x and c:\x both give "/C:/x". It
// reports false when p cannot be made absolute.
func localURLPath(p string) (string, bool) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", false
	}
	if v := filepath.VolumeName(abs); len(v) == 2 && v[1] == ':' {
		abs = strings.ToUpper(v) + abs[2:]
	}
	abs = filepath.ToSlash(abs)
	if !strings.HasPrefix(abs, "/") {
		abs = "/" + abs // Windows: C:/x
	}
	return abs, true
}
