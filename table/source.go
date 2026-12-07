package table

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"strings"
	"sync"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/stream"
	"github.com/uhstray-io/stream/zset"
)

// SourceOption configures Source.
type SourceOption func(*sourceConfig)

type sourceConfig struct {
	appendOnly bool
	maxCommits int
}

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
func Source[T comparable](name, location string, opts ...SourceOption) stream.Source[T] {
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

	mu sync.Mutex
	s  *store
}

func (t *feed) Name() string { return t.name }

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
		s, err := openStore(ctx, t.loc)
		if err != nil {
			return nil, err
		}
		t.s = s
	}
	return t.s, nil
}

func (t *feed) latest(ctx context.Context, from []byte) ([]byte, error) {
	s, err := t.store(ctx)
	if err != nil {
		return nil, err
	}
	f, err := decodeOffset(from)
	if err != nil {
		return nil, s.errorf("source %s: %w", t.name, err)
	}
	latest, err := s.latest(ctx)
	if err != nil {
		return nil, err
	}
	if f.Version > 0 {
		if latest < f.Version {
			return nil, t.recreated(s, f)
		}
		c, err := s.mustReadCommit(ctx, f.Version)
		if err != nil {
			return nil, err
		}
		if c.TableID != f.Table {
			return nil, t.recreated(s, f)
		}
	}
	to, n := f, 0
	for v := f.Version + 1; v <= latest; v++ {
		c, err := s.mustReadCommit(ctx, v)
		if err != nil {
			return nil, err
		}
		if to.Version == 0 && to.Table == "" {
			to.Table = c.TableID
		} else if c.TableID != to.Table {
			return nil, t.recreated(s, f)
		}
		if !c.DataChange {
			continue
		}
		to.Version, n = v, n+1
		if t.cfg.maxCommits > 0 && n >= t.cfg.maxCommits {
			break
		}
	}
	if to.Version == f.Version {
		return from, nil
	}
	return encodeOffset(to)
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
	for v := f.Version + 1; v <= e.Version; v++ {
		c, err := s.readCommit(ctx, v)
		if errors.Is(err, storage.ErrNotExist) || (err == nil && c.TableID != e.Table) {
			return nil, offset{}, offset{}, t.recreated(s, e)
		}
		if err != nil {
			return nil, offset{}, offset{}, err
		}
		if err := fn(s, f, e, c); err != nil {
			return nil, offset{}, offset{}, err
		}
	}
	return s, f, e, nil
}

// recreated is the error for an offset that does not describe the table at
// the location any more.
func (t *feed) recreated(s *store, o offset) error {
	return s.errorf("source %s: the table was dropped or recreated after the source offset (version %d of table id %s); run a full refresh of the reading pipeline", t.name, o.Version, o.Table)
}

type tableSource[T comparable] struct{ feed }

var _ stream.AppendOnlySource = (*tableSource[int])(nil)

func (t *tableSource[T]) Latest(ctx context.Context, from stream.Offset) (stream.Offset, error) {
	return t.latest(ctx, from)
}

func (t *tableSource[T]) Read(ctx context.Context, from, to stream.Offset) (zset.Batch[T], error) {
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
type offset struct {
	Table   string `json:"table"`
	Version int64  `json:"version"`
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
		abs, err := filepath.Abs(location)
		if err != nil {
			return strings.TrimRight(location, "/")
		}
		abs = filepath.ToSlash(abs)
		if !strings.HasPrefix(abs, "/") {
			abs = "/" + abs // Windows: C:/x
		}
		return "file://" + abs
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
	if p != "" {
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
