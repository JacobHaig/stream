package deltacopy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

const logPrefix = "_delta_log/"

// stateFormat is the version of the state a commit keeps in its
// commitInfo. A copy whose latest commit has another version is refused
// with an error that asks to delete the copy, never misread.
const stateFormat = 1

// liveFile is one data file of the copy: the file of one bucket.
type liveFile struct {
	Bucket int    `json:"bucket"`
	Path   string `json:"path"`
	Hash   string `json:"hash"`
	Rows   int64  `json:"rows"`
	Size   int64  `json:"size"`
}

// copyState is what the copy holds after one Delta commit.
type copyState struct {
	found        bool
	version      int64 // the Delta version of the commit
	writer       table.WriterID
	epoch        uint64 // the epoch the copy holds the table at
	tableVersion int64  // the table version of that epoch
	schema       string // a hash of the Delta schema string (schemaHash)
	weights      Weights
	buckets      int
	files        []liveFile // the live files, by bucket
	timestamp    time.Time  // when the commit was written
}

// withFiles returns the state with other live files.
func (state copyState) withFiles(files []liveFile) copyState {
	state.files = files
	return state
}

// sameCommit reports whether the commit read as taken is the commit that
// next describes: the same table, epoch and files.
func (taken copyState) sameCommit(next copyState) bool {
	return taken.found && taken.writer == next.writer && taken.epoch == next.epoch &&
		taken.schema == next.schema && slices.Equal(taken.files, next.files)
}

// savedState is the state a commit keeps under "stream" in its
// commitInfo, which Delta readers pass over.
type savedState struct {
	Format       int        `json:"format"`
	Pipeline     string     `json:"pipeline"`
	Table        string     `json:"table"`
	Epoch        uint64     `json:"epoch"`
	TableVersion int64      `json:"tableVersion"`
	Weights      string     `json:"weights"`
	Schema       string     `json:"schemaHash"`
	Buckets      int        `json:"buckets"`
	Files        []liveFile `json:"files"`
}

// readState reads the state of the copy from its latest commit. A
// location with no log is a copy not written yet.
func readState(ctx context.Context, bucket storage.Bucket) (copyState, error) {
	latest, found := int64(-1), false
	for info, err := range bucket.List(ctx, logPrefix) {
		if err != nil {
			return copyState{}, fmt.Errorf("list the Delta log: %w", err)
		}
		if version, isCommit := parseLogKey(info.Key); isCommit && version > latest {
			latest, found = version, true
		}
	}
	if !found {
		return copyState{}, nil
	}
	return readCommit(ctx, bucket, latest)
}

// readCommit reads the state that the commit of one Delta version keeps.
func readCommit(ctx context.Context, bucket storage.Bucket, version int64) (copyState, error) {
	reader, err := bucket.Open(ctx, logKey(version))
	if err != nil {
		return copyState{}, fmt.Errorf("read %s: %w", logKey(version), err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		return copyState{}, fmt.Errorf("read %s: %w", logKey(version), err)
	}
	var saved *savedState
	var schema string
	var timestamp int64
	for line := range strings.Lines(string(data)) {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var action struct {
			MetaData *struct {
				SchemaString string `json:"schemaString"`
			} `json:"metaData"`
			CommitInfo *struct {
				Timestamp int64       `json:"timestamp"`
				Stream    *savedState `json:"stream"`
			} `json:"commitInfo"`
		}
		if err := json.Unmarshal([]byte(line), &action); err != nil {
			return copyState{}, fmt.Errorf("%s: %w", logKey(version), err)
		}
		if action.MetaData != nil {
			schema = action.MetaData.SchemaString
		}
		if action.CommitInfo != nil {
			saved, timestamp = action.CommitInfo.Stream, action.CommitInfo.Timestamp
		}
	}
	if saved == nil {
		return copyState{}, fmt.Errorf("Delta version %d was not written by stream: a Delta copy is written by stream alone; delete it and stream writes it again", version)
	}
	if saved.Format != stateFormat {
		return copyState{}, fmt.Errorf("Delta version %d keeps its state in format %d, and this stream reads format %d: delete the copy and stream writes it again", version, saved.Format, stateFormat)
	}
	weights := Rows
	if saved.Weights == Column.String() {
		weights = Column
	}
	state := copyState{
		found:        true,
		version:      version,
		writer:       table.WriterID{Pipeline: saved.Pipeline, Table: saved.Table},
		epoch:        saved.Epoch,
		tableVersion: saved.TableVersion,
		weights:      weights,
		buckets:      saved.Buckets,
		files:        saved.Files,
		timestamp:    time.UnixMilli(timestamp).UTC(),
	}
	// The schema string is only in the commit that changed it, so the
	// state keeps a hash of it, which is all a comparison needs.
	state.schema = saved.Schema
	if schema != "" && schemaHash(schema) != saved.Schema {
		return copyState{}, fmt.Errorf("Delta version %d: its schema does not match the state it keeps", version)
	}
	return state, nil
}

// schemaHash is the short form of a schema string kept in the state.
func schemaHash(schema string) string {
	sum := sha256.Sum256([]byte(schema))
	return hex.EncodeToString(sum[:16])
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

// commitChanges is what one commit changes.
type commitChanges struct {
	// metadata writes the metaData with schemaText, and the protocol
	// too at version 0.
	metadata   bool
	schemaText string
	adds       []liveFile
	removes    []liveFile
	operation  string
}

// appID is the appId of the copy's txn actions: the table's writer.
func appID(writer table.WriterID) string { return "stream:" + writer.String() }

// tableID is the Delta table id of a copy: a UUID made from the table's
// writer, the same on every commit and every run.
func tableID(writer table.WriterID) string {
	sum := sha256.Sum256([]byte("stream delta copy " + writer.String()))
	text := hex.EncodeToString(sum[:16])
	return text[0:8] + "-" + text[8:12] + "-" + text[12:16] + "-" + text[16:20] + "-" + text[20:32]
}

// commitEntry builds one Delta log entry: the actions, one JSON object per
// line, the protocol and the metaData first as the protocol requires.
func commitEntry(config Config, current, next copyState, changes commitChanges) []byte {
	now := config.now().UnixMilli()
	var out []byte
	add := func(action any) {
		encoded, err := json.Marshal(action)
		if err != nil {
			panic(err) // only plain values reach this
		}
		out = append(append(out, encoded...), '\n')
	}
	if changes.metadata && next.version == 0 {
		add(map[string]any{"protocol": map[string]any{
			"minReaderVersion": 1,
			"minWriterVersion": 2, // the version that defines the txn action
		}})
	}
	if changes.metadata {
		description := "The Delta copy of the stream table " + config.Writer.String() + ". stream writes it; do not write to it."
		if next.weights == Column {
			description += " Each row is stored once with its count in " + WeightColumn + ": sum " + WeightColumn + ", do not count rows."
		}
		add(map[string]any{"metaData": map[string]any{
			"id":               tableID(config.Writer),
			"description":      description,
			"format":           map[string]any{"provider": "parquet", "options": map[string]any{}},
			"schemaString":     changes.schemaText,
			"partitionColumns": []string{},
			"configuration":    map[string]any{},
			"createdTime":      now,
		}})
	}
	if len(changes.adds) > 0 || changes.metadata {
		// Delta's key for exactly-once writes: a reader takes the highest
		// version per appId, and a writer skips a version it has.
		add(map[string]any{"txn": map[string]any{
			"appId":       appID(config.Writer),
			"version":     next.epoch,
			"lastUpdated": now,
		}})
	}
	for _, file := range changes.removes {
		add(map[string]any{"remove": map[string]any{
			"path":                 file.Path,
			"deletionTimestamp":    now,
			"dataChange":           true,
			"extendedFileMetadata": true,
			"partitionValues":      map[string]any{},
			"size":                 file.Size,
		}})
	}
	for _, file := range changes.adds {
		add(map[string]any{"add": map[string]any{
			"path":             file.Path,
			"partitionValues":  map[string]any{},
			"size":             file.Size,
			"modificationTime": now,
			"dataChange":       true,
			"stats":            fmt.Sprintf(`{"numRecords":%d}`, file.Rows),
		}})
	}
	info := map[string]any{
		"timestamp": now,
		"operation": changes.operation,
		"operationParameters": map[string]any{
			"epoch":        strconv.FormatUint(next.epoch, 10),
			"tableVersion": strconv.FormatInt(next.tableVersion, 10),
		},
		"isBlindAppend": false,
		"engineInfo":    "stream",
		"stream": savedState{
			Format:       stateFormat,
			Pipeline:     config.Writer.Pipeline,
			Table:        config.Writer.Table,
			Epoch:        next.epoch,
			TableVersion: next.tableVersion,
			Weights:      next.weights.String(),
			Schema:       next.schema,
			Buckets:      next.buckets,
			Files:        nonNil(next.files),
		},
	}
	if current.found {
		info["readVersion"] = current.version
	}
	add(map[string]any{"commitInfo": info})
	return out
}

func nonNil(files []liveFile) []liveFile {
	if files == nil {
		return []liveFile{}
	}
	return files
}
