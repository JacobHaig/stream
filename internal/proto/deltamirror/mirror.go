// Package deltamirror is a prototype: it writes a Delta Lake table beside
// one of our tables, holding the table's current contents, so that Spark,
// Databricks, DuckDB, Polars and Trino can read it. Our log stays the
// source of truth; the mirror is derived and can be rebuilt at any time.
//
// It exists to answer the crux of the table-format decision (see
// plans/development/2026-12-10-table-format.md): Delta and Iceberg hold
// row-level state, while a table here is a Z-set delta log whose rows carry
// integer weights. A mirror of the consolidated contents is the one shape
// that keeps both, and this package measures what that costs.
//
// Two ways to carry a weight into a row-level format:
//
//	WeightColumn  one Parquet row per distinct row, with the weight in a
//	              _weight column. Exact and compact, but an outside reader
//	              has to know to SUM(_weight) rather than COUNT(*).
//	Explode       a row of weight w becomes w identical Parquet rows. The
//	              mirror then looks like an ordinary table to any engine,
//	              at the cost of the rows the weights were compressing.
//
// The mirror is idempotent. Each commit carries a Delta txn action whose
// appId names our table and whose version is the table version mirrored,
// which is the protocol's own exactly-once mechanism and the same idea as
// table.WriterEpoch. Mirroring a version that is already there does
// nothing.
//
// A replay of a commit that was already accepted succeeds too. The data
// file's name comes from the table version and the file's bytes, so a
// second run of the same table version writes the same file and the same
// commit. When that run finds its Delta version taken by a commit with the
// same table version and the same file (a run that crashed before its
// caller saw the result, or two runs at once), it reports that commit as
// its own. A commit with other contents at that version is still a
// conflict.
//
// It is not wired into the engine. It writes one Parquet file per commit
// and keeps no checkpoints, so a long-lived mirror would grow a long log.
package deltamirror

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/proto/parquet"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// WeightColumn is the name of the column that carries the Z-set weight in
// WeightColumn mode.
const WeightColumn = "_weight"

// Mode is how a Z-set weight reaches the mirror.
type Mode int

const (
	// Weights keeps one row per distinct row and puts the weight in the
	// _weight column.
	Weights Mode = iota
	// Explode repeats a row of weight w as w rows and adds no column.
	Explode
)

const logPrefix = "_delta_log/"

// Stats describes one mirror run.
type Stats struct {
	// DeltaVersion is the Delta version written, or the version already
	// there when Skipped.
	DeltaVersion int64
	// TableVersion is the version of our table that the mirror now holds.
	TableVersion int64
	// Rows is the number of Parquet rows written, and Weight their total
	// Z-set weight. They differ in Weights mode.
	Rows   int64
	Weight int64
	// Bytes is the size of the Parquet file.
	Bytes int64
	// Skipped is true when the mirror already held this table version.
	Skipped bool
}

// Mirror writes the current contents of the table at tableLoc as a new
// Delta version at mirrorLoc. Both are storage locations (a path, file://,
// mem:// or s3://).
func Mirror(ctx context.Context, tableLoc, mirrorLoc string, mode Mode, codec parquet.Codec) (Stats, error) {
	bucket, err := storage.Open(ctx, mirrorLoc)
	if err != nil {
		return Stats{}, fmt.Errorf("deltamirror: open %s: %w", mirrorLoc, err)
	}
	return mirrorInto(ctx, tableLoc, bucket, mode, codec)
}

// mirrorInto is Mirror into an open bucket.
func mirrorInto(ctx context.Context, tableLoc string, bucket storage.Bucket, mode Mode, codec parquet.Codec) (Stats, error) {
	snapshot, err := table.Read(ctx, tableLoc)
	if err != nil {
		return Stats{}, fmt.Errorf("deltamirror: read %s: %w", tableLoc, err)
	}
	version := snapshot.Version

	prev, err := latestCommit(ctx, bucket)
	if err != nil {
		return Stats{}, err
	}
	if prev.found && prev.txnVersion >= version {
		return Stats{DeltaVersion: prev.version, TableVersion: prev.txnVersion, Skipped: true}, nil
	}

	cols, rows, weight := project(snapshot.Schema, snapshot.Rows, mode)
	var buf bytes.Buffer
	if _, err := parquet.Write(&buf, cols, rows, codec); err != nil {
		return Stats{}, fmt.Errorf("deltamirror: %w", err)
	}
	name := dataFileName(version, buf.Bytes())
	if err := bucket.Put(ctx, name, bytes.NewReader(buf.Bytes())); err != nil {
		return Stats{}, fmt.Errorf("deltamirror: write %s: %w", name, err)
	}

	next := prev.version + 1
	if !prev.found {
		next = 0
	}
	entry := commitEntry(commitInput{
		deltaVersion: next,
		tableVersion: version,
		tableLoc:     tableLoc,
		cols:         cols,
		file:         name,
		size:         int64(buf.Len()),
		rows:         int64(len(rows)),
		removes:      prev.adds,
	})
	err = bucket.PutIfAbsent(ctx, logKey(next), bytes.NewReader(entry))
	if errors.Is(err, storage.ErrExists) {
		taken, readErr := readCommit(ctx, bucket, next)
		if readErr != nil {
			return Stats{}, readErr
		}
		if !taken.sameCommit(appID(tableLoc), version, name) {
			return Stats{}, fmt.Errorf("deltamirror: another writer took Delta version %d; run again", next)
		}
		// The same commit is already there: a replay of a run that was
		// accepted. It succeeds as that run did.
		err = nil
	}
	if err != nil {
		return Stats{}, fmt.Errorf("deltamirror: commit %s: %w", logKey(next), err)
	}
	return Stats{
		DeltaVersion: next,
		TableVersion: version,
		Rows:         int64(len(rows)),
		Weight:       weight,
		Bytes:        int64(buf.Len()),
	}, nil
}

// project turns the table's contents into the rows the mirror stores.
func project(schema *row.Schema, batch zset.Batch[row.Row], mode Mode) ([]parquet.Column, []row.Row, int64) {
	cols := parquet.ColumnsOf(schema)
	width := schema.Len()
	var rows []row.Row
	var weight int64
	if mode == Weights {
		cols = append(cols, parquet.Column{Name: WeightColumn, Kind: row.KindInt})
		rows = make([]row.Row, 0, len(batch))
		for _, change := range batch {
			rows = append(rows, row.Concat(change.Row, width, row.Make(row.Int(change.Weight))))
			weight += change.Weight
		}
		return cols, rows, weight
	}
	for _, change := range batch {
		for range change.Weight {
			rows = append(rows, change.Row)
		}
		weight += change.Weight
	}
	return cols, rows, weight
}

// dataFileName names the data file of a commit from the table version it
// holds and its bytes. A replay of the same table version writes the same
// name, so a run that crashed before its commit leaves no extra file, and
// a replayed commit can be known as the same one. The table version keeps
// the name of a later commit with the same contents apart from the file it
// removes.
func dataFileName(tableVersion int64, data []byte) string {
	sum := sha256.Sum256(data)
	return fmt.Sprintf("part-00000-%020d-%s-c000.parquet", tableVersion, hex.EncodeToString(sum[:16]))
}

// appID is the appId of the txn action of the mirror of a table.
func appID(tableLoc string) string { return "stream-mirror:" + tableLoc }

// state is what the mirror's latest log entry says.
type state struct {
	found      bool
	version    int64    // the Delta version of that entry
	txnApp     string   // the appId of its txn action
	txnVersion int64    // the table version it mirrored
	adds       []string // the files it added, which are the live files
}

// sameCommit reports whether the entry is the commit of the given table
// version of the given table, adding only the given file.
func (entry state) sameCommit(app string, tableVersion int64, file string) bool {
	return entry.txnApp == app && entry.txnVersion == tableVersion && len(entry.adds) == 1 && entry.adds[0] == file
}

// latestCommit reads the mirror's highest Delta version. Every commit this
// package writes removes the files of the one before it, so the adds of the
// latest entry are the live files.
func latestCommit(ctx context.Context, bucket storage.Bucket) (state, error) {
	var latest state
	for info, err := range bucket.List(ctx, logPrefix) {
		if err != nil {
			return state{}, fmt.Errorf("deltamirror: list log: %w", err)
		}
		version, parsed := parseLogKey(info.Key)
		if parsed && (!latest.found || version > latest.version) {
			latest.found, latest.version = true, version
		}
	}
	if !latest.found {
		return latest, nil
	}
	return readCommit(ctx, bucket, latest.version)
}

// readCommit reads the log entry of one Delta version.
func readCommit(ctx context.Context, bucket storage.Bucket, version int64) (state, error) {
	entry := state{found: true, version: version, txnVersion: -1}
	reader, err := bucket.Open(ctx, logKey(version))
	if err != nil {
		return state{}, fmt.Errorf("deltamirror: read %s: %w", logKey(version), err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		return state{}, fmt.Errorf("deltamirror: read %s: %w", logKey(version), err)
	}
	for line := range strings.Lines(string(data)) {
		var action struct {
			Add *struct {
				Path string `json:"path"`
			} `json:"add"`
			Txn *struct {
				AppID   string `json:"appId"`
				Version int64  `json:"version"`
			} `json:"txn"`
		}
		if strings.TrimSpace(line) == "" {
			continue
		}
		if err := json.Unmarshal([]byte(line), &action); err != nil {
			return state{}, fmt.Errorf("deltamirror: %s: %w", logKey(version), err)
		}
		if action.Add != nil {
			entry.adds = append(entry.adds, action.Add.Path)
		}
		if action.Txn != nil {
			entry.txnApp, entry.txnVersion = action.Txn.AppID, action.Txn.Version
		}
	}
	return entry, nil
}

func logKey(version int64) string { return fmt.Sprintf("%s%020d.json", logPrefix, version) }

func parseLogKey(key string) (int64, bool) {
	name, hasPrefix := strings.CutPrefix(key, logPrefix)
	if !hasPrefix {
		return 0, false
	}
	digits, hasSuffix := strings.CutSuffix(name, ".json")
	if !hasSuffix || len(digits) != 20 {
		return 0, false
	}
	version, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || version < 0 {
		return 0, false
	}
	return version, true
}

type commitInput struct {
	deltaVersion int64
	tableVersion int64
	tableLoc     string
	cols         []parquet.Column
	file         string
	size         int64
	rows         int64
	removes      []string
}

// commitEntry builds one Delta log entry: the actions, one JSON object per
// line. protocol and metaData come first, as the protocol requires.
func commitEntry(input commitInput) []byte {
	now := time.Now().UnixMilli()
	var out []byte
	add := func(action any) {
		encoded, err := json.Marshal(action)
		if err != nil {
			panic(err) // only plain structs reach this
		}
		out = append(append(out, encoded...), '\n')
	}

	add(map[string]any{"protocol": map[string]any{
		"minReaderVersion": 1,
		"minWriterVersion": 2, // the version that defines the txn action
	}})
	add(map[string]any{"metaData": map[string]any{
		"id":               mirrorID(input.tableLoc),
		"format":           map[string]any{"provider": "parquet", "options": map[string]any{}},
		"schemaString":     schemaString(input.cols),
		"partitionColumns": []string{},
		"configuration":    map[string]any{},
		"createdTime":      now,
	}})
	// The txn action is Delta's exactly-once mechanism: a reader of the log
	// takes the highest version per appId, so replaying a mirror run that
	// already landed changes nothing.
	add(map[string]any{"txn": map[string]any{
		"appId":       appID(input.tableLoc),
		"version":     input.tableVersion,
		"lastUpdated": now,
	}})
	for _, path := range input.removes {
		add(map[string]any{"remove": map[string]any{
			"path":              path,
			"deletionTimestamp": now,
			"dataChange":        true,
			"partitionValues":   map[string]any{},
		}})
	}
	add(map[string]any{"add": map[string]any{
		"path":             input.file,
		"partitionValues":  map[string]any{},
		"size":             input.size,
		"modificationTime": now,
		"dataChange":       true,
		"stats":            fmt.Sprintf(`{"numRecords":%d}`, input.rows),
	}})
	add(map[string]any{"commitInfo": map[string]any{
		"timestamp": now,
		"operation": "STREAM MIRROR",
		"operationParameters": map[string]any{
			"sourceTable":   input.tableLoc,
			"sourceVersion": input.tableVersion,
		},
		"engineInfo": "stream table-format prototype",
	}})
	return out
}

// mirrorID is a stable id for the mirror of a table.
func mirrorID(tableLoc string) string {
	hash := uint64(1469598103934665603)
	for i := range len(tableLoc) {
		hash = (hash ^ uint64(tableLoc[i])) * 1099511628211
	}
	return fmt.Sprintf("%016x-0000-0000-0000-000000000000", hash)
}

// schemaString is the Delta schema: a JSON struct type, as a string.
func schemaString(cols []parquet.Column) string {
	type field struct {
		Name     string         `json:"name"`
		Type     string         `json:"type"`
		Nullable bool           `json:"nullable"`
		Metadata map[string]any `json:"metadata"`
	}
	fields := make([]field, len(cols))
	for i, column := range cols {
		fields[i] = field{Name: column.Name, Type: deltaType(column), Nullable: true, Metadata: map[string]any{}}
	}
	encoded, err := json.Marshal(map[string]any{"type": "struct", "fields": fields})
	if err != nil {
		panic(err)
	}
	return string(encoded)
}

// deltaType names a column's type in Delta's type system. A KindNull column
// has only ever held NULLs, so any nullable type reads it back the same.
func deltaType(column parquet.Column) string {
	switch column.Kind {
	case row.KindDecimal:
		return fmt.Sprintf("decimal(%d,%d)", column.Precision, column.Scale)
	case row.KindBool:
		return "boolean"
	case row.KindInt:
		return "long"
	case row.KindFloat:
		return "double"
	case row.KindBytes:
		return "binary"
	case row.KindTimestamp:
		return "timestamp"
	case row.KindDate:
		return "date"
	}
	return "string" // KindString and KindNull
}
