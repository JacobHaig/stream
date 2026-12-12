package table

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	_ "github.com/uhstray-io/stream/storage/s3" // so that s3:// locations always work
)

// Object keys inside a table location.
const (
	logPrefix  = "_log/"
	hintKey    = "_log/_last"
	dataPrefix = "data/"
)

// WriterID identifies who writes a table; commits are idempotent per writer
// and epoch.
type WriterID struct {
	Pipeline string `json:"pipeline"`
	Table    string `json:"table"`
}

// String returns "pipeline/table".
func (id WriterID) String() string { return id.Pipeline + "/" + id.Table }

// AddFile is a data file added by a commit.
type AddFile struct {
	// Path is the file's key relative to the table location.
	Path string `json:"path"`
	// Rows is the number of changes (lines) in the file.
	Rows int64 `json:"rows"`
	// Bytes is the file size.
	Bytes int64 `json:"bytes"`
}

// WriterEpoch is the last epoch a writer committed, and the version of that
// commit. Checkpoint commits carry one for every writer of the table.
type WriterEpoch struct {
	WriterID
	Epoch   uint64 `json:"epoch"`
	Version int64  `json:"version"`
}

// Commit is one entry of the table log.
type Commit struct {
	// Version is the table version this commit creates, starting at 1.
	Version int64 `json:"version"`
	// TableID is a random id chosen by the commit that created the table
	// (version 1) and repeated in every later commit. A table that is
	// dropped and created again gets a new id, so readers and writers can
	// tell that a version number now names different content.
	TableID string `json:"tableId"`
	// MinReaderVersion and MinWriterVersion are the table's protocol at
	// this version: the lowest reader version that reads the table
	// correctly here, and the lowest writer version that may append to
	// it. Every commit records the protocol the table has with it, so the
	// latest commit alone gives it, and a checkpoint speaks for every
	// version it stands for. Both are absent on commits written before
	// the protocol existed, which means version 1. See protocol.go.
	MinReaderVersion int `json:"minReaderVersion,omitempty"`
	MinWriterVersion int `json:"minWriterVersion,omitempty"`
	// Timestamp is when the writer created the commit.
	Timestamp time.Time `json:"timestamp"`
	// Writer and Epoch identify the writer's epoch. Writer is nil for
	// compaction commits.
	Writer *WriterID `json:"writer,omitempty"`
	Epoch  uint64    `json:"epoch,omitempty"`
	// Txn is a random id. A writer uses it to recognise its own commit when
	// the response to its write was lost.
	Txn string `json:"txn"`
	// Adds are the data files this commit adds.
	Adds []AddFile `json:"adds"`
	// Removes are the paths of the data files this commit removes.
	Removes []string `json:"removes"`
	// DataChange is false if the commit does not change the table contents
	// (compaction, empty delta). The change feed skips such commits.
	DataChange bool `json:"dataChange"`
	// RowsAdded and RowsRemoved are the sums of the positive weights and of
	// the negated negative weights of the commit's changes (Z-set
	// semantics: an update is one removal and one addition). Rows is the
	// number of live rows after the commit: the sum of the weights of the
	// table's contents. A checkpoint repeats Rows. Commits written before
	// these counts existed have no Rows in the log; Log fills it in.
	//
	// On a commit that rewrites files without changing the contents
	// (Operation is OperationOptimize) RowsAdded and RowsRemoved describe
	// the files the commit wrote, not a change to the table: Rows repeats
	// the count of the version before it.
	RowsAdded   int64  `json:"rowsAdded,omitempty"`
	RowsRemoved int64  `json:"rowsRemoved,omitempty"`
	Rows        *int64 `json:"rows,omitempty"`
	// Operation says what made the commit: OperationWrite, OperationCompact,
	// OperationOptimize or OperationCheckpoint. It is empty on commits
	// written before the log recorded it.
	Operation string `json:"operation,omitempty"`
	// Checkpoint marks a commit after which the live files are exactly its
	// Adds (compaction, and Checkpoint). Readers stop scanning the log
	// backwards here.
	Checkpoint bool `json:"checkpoint,omitempty"`
	// Retractions is set on a checkpoint whose live files hold a negative
	// weight. Compact consolidates, so its checkpoints never set it; a
	// checkpoint written by Checkpoint keeps the files as they are, so it
	// does when they do. Readers use it to tell whether the live files can
	// be read in order without consolidating them first.
	Retractions bool `json:"retractions,omitempty"`
	// Writers is set on checkpoints: the last epoch of every writer so far.
	Writers []WriterEpoch `json:"writers,omitempty"`
	// SchemaVersion is set on every commit of a dynamic table (one written
	// with Writer.CommitRows): the version of the schema its rows use. It
	// starts at 1 and grows by one each time the schema changes. It is 0
	// for typed tables.
	SchemaVersion int64 `json:"schemaVersion,omitempty"`
	// Schema is set when a commit changes the schema of a dynamic table,
	// and on every checkpoint of a dynamic table: the schema in force from
	// this commit on.
	Schema *row.Schema `json:"schema,omitempty"`
}

// store is a table location opened as a bucket.
type store struct {
	loc string
	b   storage.Bucket
}

func openStore(ctx context.Context, location string) (*store, error) {
	b, err := storage.Open(ctx, location)
	if err != nil {
		return nil, fmt.Errorf("table %s: %w", location, err)
	}
	return &store{loc: location, b: b}, nil
}

func (s *store) errorf(format string, args ...any) error {
	return fmt.Errorf("table %s: "+format, append([]any{s.loc}, args...)...)
}

func logKey(v int64) string { return fmt.Sprintf("%s%020d.json", logPrefix, v) }

// parseLogKey returns the version of a log key, or false for other keys.
func parseLogKey(key string) (int64, bool) {
	name, ok := strings.CutPrefix(key, logPrefix)
	if !ok {
		return 0, false
	}
	digits, ok := strings.CutSuffix(name, ".json")
	if !ok || len(digits) != 20 {
		return 0, false
	}
	v, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || v <= 0 {
		return 0, false
	}
	return v, true
}

// readCommit reads the commit of version v. The error wraps
// storage.ErrNotExist if there is none, and ErrUnsupportedProtocol if the
// commit needs a newer reader than this build.
//
// Every read of a commit comes through here, readers and writers alike,
// so this one guard is what stops an older binary from misreading a table
// a newer one wrote.
func (s *store) readCommit(ctx context.Context, v int64) (Commit, error) {
	data, err := s.get(ctx, logKey(v))
	if err != nil {
		return Commit{}, err
	}
	var c Commit
	if err := json.Unmarshal(data, &c); err != nil {
		return Commit{}, s.errorf("version %d: decode commit: %w", v, err)
	}
	if c.Version != v {
		return Commit{}, s.errorf("log entry %s holds version %d", logKey(v), c.Version)
	}
	if err := s.checkReadable(protocolOf(c), v); err != nil {
		return Commit{}, err
	}
	return c, nil
}

// mustReadCommit is readCommit for a version that must exist.
func (s *store) mustReadCommit(ctx context.Context, v int64) (Commit, error) {
	c, err := s.readCommit(ctx, v)
	if errors.Is(err, storage.ErrNotExist) {
		return Commit{}, s.errorf("log version %d is missing: it is older than the retention period and CleanLog deleted it, or the table was dropped or is corrupt: %w", v, err)
	}
	return c, err
}

func (s *store) get(ctx context.Context, key string) ([]byte, error) {
	rc, err := s.b.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		return nil, s.errorf("read %s: %w", key, err)
	}
	return data, nil
}

func (s *store) exists(ctx context.Context, key string) (bool, error) {
	_, err := s.b.Stat(ctx, key)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, storage.ErrNotExist):
		return false, nil
	}
	return false, err
}

// latest returns the latest version, 0 for a table with no commits. It
// starts from the _last hint (or a listing of _log/ when the hint is missing
// or wrong) and checks forward for later versions.
func (s *store) latest(ctx context.Context) (int64, error) {
	v, err := s.hint(ctx)
	if err != nil {
		return 0, err
	}
	if v > 0 {
		ok, err := s.exists(ctx, logKey(v))
		if err != nil {
			return 0, err
		}
		if !ok {
			v = 0
		}
	}
	if v == 0 {
		if v, err = s.listLatest(ctx); err != nil {
			return 0, err
		}
	}
	for {
		ok, err := s.exists(ctx, logKey(v+1))
		if err != nil {
			return 0, err
		}
		if !ok {
			return v, nil
		}
		v++
	}
}

// hint returns the version in _log/_last, or 0 if it is missing or garbled.
func (s *store) hint(ctx context.Context) (int64, error) {
	data, err := s.get(ctx, hintKey)
	if errors.Is(err, storage.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil || v < 0 {
		return 0, nil
	}
	return v, nil
}

// writeHint records v as the latest version. It is best effort: readers
// verify the hint, so a failed, stale or torn write does no harm, and it
// is never synced.
func (s *store) writeHint(ctx context.Context, v int64) {
	_ = s.b.Put(storage.BestEffort(ctx), hintKey, strings.NewReader(strconv.FormatInt(v, 10)))
}

// listLatest lists _log/ and returns the highest version.
func (s *store) listLatest(ctx context.Context) (int64, error) {
	var latest int64
	for info, err := range s.b.List(ctx, logPrefix) {
		if err != nil {
			return 0, s.errorf("list log: %w", err)
		}
		if v, ok := parseLogKey(info.Key); ok && v > latest {
			latest = v
		}
	}
	return latest, nil
}

// claim writes the log entry of c with PutIfAbsent and returns the commit
// it wrote and the entry's size. The error wraps storage.ErrExists if
// another commit has the version already. In a sync group, the entry is an
// ordered write: it lands after the data files it names, which were
// written before it.
//
// was is the table's protocol at the version before c, and fileFormat the
// format version of the data files c adds (jsonLinesFormat when it adds
// none). claim records on c the protocol the table has with it, which is
// was raised by every registered feature c uses, and refuses to write at
// all when this build is too old to be that writer. Every commit is
// written here, so neither the raise nor the refusal can be skipped by a
// new way of building one.
//
// A caller writes its data file before it claims, so a refusal leaves
// that file an orphan, which Vacuum collects. In practice the reader
// guard in readCommit has already refused: every path to a commit reads
// the log first.
func (s *store) claim(ctx context.Context, c Commit, was protocolVersions, fileFormat int) (Commit, int64, error) {
	c = withProtocol(c, was, fileFormat)
	if err := s.checkWritable(protocolOf(c), c.Version); err != nil {
		return c, 0, err
	}
	if c.Adds == nil {
		c.Adds = []AddFile{}
	}
	if c.Removes == nil {
		c.Removes = []string{}
	}
	data, err := json.Marshal(c)
	if err != nil {
		return c, 0, s.errorf("encode commit: %w", err)
	}
	return c, int64(len(data)), s.b.PutIfAbsent(ctx, logKey(c.Version), bytes.NewReader(data))
}

// state is the table at one version: its live files and the last epoch of
// each writer.
type state struct {
	version       int64
	tableID       string
	schema        *row.Schema // nil for typed tables
	schemaVersion int64
	live          []AddFile // in the order they were added
	writers       map[WriterID]WriterEpoch

	// rows is the live row count at the version, if rowsKnown (the commit
	// recorded it). noRemovals is true if no live file holds a negative
	// weight: they come from a checkpoint (consolidated) or from commits
	// that recorded RowsRemoved == 0.
	rows       int64
	rowsKnown  bool
	noRemovals bool

	// versions is the table's protocol at the version: the highest any
	// commit read to rebuild the state records. A writer carries it
	// forward onto the commit it writes next.
	versions protocolVersions
}

// stateAt rebuilds the table state at version v. It reads the log backwards
// from v to the latest checkpoint (or version 1), then applies the commits
// forwards.
func (s *store) stateAt(ctx context.Context, v int64) (state, error) {
	st := state{version: v, writers: map[WriterID]WriterEpoch{}, noRemovals: true, rowsKnown: v == 0, versions: protocolV1}
	var commits []Commit
	for u := v; u >= 1; u-- {
		c, err := s.mustReadCommit(ctx, u)
		if err != nil {
			return state{}, err
		}
		commits = append(commits, c)
		if c.Checkpoint {
			break
		}
	}
	slices.Reverse(commits)
	for _, c := range commits {
		if c.TableID != commits[0].TableID {
			return state{}, s.errorf("the table was dropped and recreated while it was read (version %d); try again", c.Version)
		}
		st.tableID = c.TableID
		st.versions = st.versions.highest(protocolOf(c))
		if c.Schema != nil {
			st.schema, st.schemaVersion = c.Schema, c.SchemaVersion
		}
		if c.Rows != nil {
			st.rows, st.rowsKnown = *c.Rows, true
		} else {
			st.rows, st.rowsKnown = 0, false
		}
		if c.Checkpoint {
			st.noRemovals = !c.Retractions
		} else if len(c.Adds) > 0 && (c.Rows == nil || c.RowsRemoved > 0) {
			st.noRemovals = false
		}
		if c.Checkpoint {
			st.live = slices.Clone(c.Adds)
			for _, we := range c.Writers {
				st.writers[we.WriterID] = we
			}
		} else {
			if len(c.Removes) > 0 {
				st.live = slices.DeleteFunc(st.live, func(f AddFile) bool {
					return slices.Contains(c.Removes, f.Path)
				})
			}
			st.live = append(st.live, c.Adds...)
		}
		if c.Writer != nil {
			if old, ok := st.writers[*c.Writer]; !ok || c.Epoch >= old.Epoch {
				st.writers[*c.Writer] = WriterEpoch{WriterID: *c.Writer, Epoch: c.Epoch, Version: c.Version}
			}
		}
	}
	return st, nil
}

// line is one change in a data file, with the row still encoded.
type line struct {
	W int64           `json:"w"`
	R json.RawMessage `json:"r"`
}

// typedLine is one change in a data file, decoded.
type typedLine[T any] struct {
	W int64 `json:"w"`
	R T     `json:"r"`
}

// eachLine decodes the lines of a data file into L (line or typedLine[T]).
// It reads the whole file, so it ends by checking that the file held what
// f records (see checkAdd); pass AddFile{Path: path} to read a file no
// commit describes.
func eachLine[L any](ctx context.Context, tableStore *store, addFile AddFile, callback func(L) error) error {
	file, err := tableStore.b.Open(ctx, addFile.Path)
	if err != nil {
		return tableStore.errorf("data file %s: %w", addFile.Path, err)
	}
	defer file.Close()
	counted := &countingReader{reader: file}
	dec := json.NewDecoder(counted)
	for n := int64(1); ; n++ {
		var l L
		if err := dec.Decode(&l); err == io.EOF {
			return tableStore.checkAdd(addFile, n-1, counted.bytesRead)
		} else if err != nil {
			return tableStore.errorf("data file %s: change %d: %w", addFile.Path, n, err)
		}
		if err := callback(l); err != nil {
			return err
		}
	}
}

// Log returns every commit still in the log of the table at location,
// oldest first. It is meant for tools and dashboards; it reads the whole
// log, and no data files. Every returned commit has RowsAdded, RowsRemoved
// and Rows set: for commits written before the log recorded counts, Log
// computes them from the data files of those commits, once per process (a
// writer's next commit records the count, so later versions need no data
// reads).
//
// CleanLog deletes entries past the retention period, so the first commit
// returned is not always version 1. It is always a checkpoint when it is
// not, so the live files and the row count it carries are complete.
func Log(ctx context.Context, location string) ([]Commit, error) {
	s, err := openStore(ctx, location)
	if err != nil {
		return nil, err
	}
	v, err := s.latest(ctx)
	if err != nil {
		return nil, err
	}
	first, err := s.logStart(ctx)
	if err != nil {
		return nil, err
	}
	first = max(first, 1)
	out := make([]Commit, 0, max(v-first+1, 0))
	for u := first; u <= v; u++ {
		c, err := s.mustReadCommit(ctx, u)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	if err := s.fillCounts(ctx, out); err != nil {
		return nil, err
	}
	return out, nil
}

// LatestVersion returns the latest version of the table at location, or 0
// if it has no commits.
func LatestVersion(ctx context.Context, location string) (int64, error) {
	s, err := openStore(ctx, location)
	if err != nil {
		return 0, err
	}
	return s.latest(ctx)
}
