package deltacopy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/parquet"
	"github.com/uhstray-io/stream/storage"
)

// # Checkpoints
//
// A checkpoint of version v is the log replayed to v: the protocol, the
// metaData, the latest txn of each appId, the live files as add actions
// and the files removed within the file retention as remove actions
// (tombstones), one action per row of a Parquet file. It is Delta's
// classic checkpoint, _delta_log/<v>.checkpoint.parquet, and
// _delta_log/_last_checkpoint names the newest one.
//
// The copy cannot read Parquet (the core may not import a Parquet
// reader, ADR-0042), so it keeps the same replay as JSON lines beside the
// log, _stream/snapshot-<v>.json (snapshot.go), and builds the next one
// from it and the entries after it. Delta readers never look in _stream,
// and a Delta VACUUM passes over folders whose names start with an
// underscore.
//
// Memory (ADR-0069). A table may have more files than fit in memory
// twice, so nothing here holds them all: the entries after the snapshot
// are replayed into a map of what they change, the old snapshot is read
// a line at a time, sorted by path, and merged with the sorted changes
// into the new one as it is written; the checkpoint is then written from
// the new snapshot, a row group of Maintenance.CheckpointGroupRows
// actions at a time. Each file is written as it is made, through a pipe
// to the bucket's Put (stream.go), so the copy never holds one whole.
//
// Order. A checkpoint is written in three ordered writes, each whole or
// absent after a crash, and each only after the ones before it:
//
//  1. the snapshot of v. Alone it changes nothing a reader sees.
//  2. the checkpoint of v, with PutIfAbsent: once written it never
//     changes. A reader that lists the log uses it; it holds what the
//     entries to v hold, so a reader reads the same rows with or
//     without it.
//  3. _last_checkpoint, naming v. A reader that starts from it finds the
//     checkpoint, which step 2 wrote before it.
//
// A crash between two steps leaves a log that every reader reads as
// before, and the next commit of the copy writes the missing steps.

const (
	// snapshotPrefix is the folder of the copy's own replays of its log.
	snapshotPrefix = "_stream/"
	// snapshotFormat is the version of a snapshot file. A snapshot of
	// another version is refused with an error that asks to delete the
	// copy, never misread. Version 1 was one JSON object.
	snapshotFormat = 2
	// lastCheckpointKey names the newest checkpoint, as Delta has it.
	lastCheckpointKey = logPrefix + "_last_checkpoint"
)

func checkpointKey(version int64) string {
	return fmt.Sprintf("%s%020d.checkpoint.parquet", logPrefix, version)
}

func snapshotKey(version int64) string {
	return fmt.Sprintf("%ssnapshot-%020d.json", snapshotPrefix, version)
}

// parseVersioned reads the version of a key of the form
// <prefix><20 digits><suffix>.
func parseVersioned(key, prefix, suffix string) (int64, bool) {
	name, hasPrefix := strings.CutPrefix(key, prefix)
	if !hasPrefix {
		return 0, false
	}
	digits, hasSuffix := strings.CutSuffix(name, suffix)
	if !hasSuffix || len(digits) != 20 {
		return 0, false
	}
	version, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || version < 0 {
		return 0, false
	}
	return version, true
}

func parseCheckpointKey(key string) (int64, bool) {
	return parseVersioned(key, logPrefix, ".checkpoint.parquet")
}

func parseSnapshotKey(key string) (int64, bool) {
	return parseVersioned(key, snapshotPrefix+"snapshot-", ".json")
}

// The actions of the log, with the fields a checkpoint keeps. They read
// the copy's own log entries, which this package writes.

type protocolAction struct {
	MinReaderVersion int32 `json:"minReaderVersion"`
	MinWriterVersion int32 `json:"minWriterVersion"`
}

type formatSpec struct {
	Provider string            `json:"provider"`
	Options  map[string]string `json:"options"`
}

type metaDataAction struct {
	TableID          string            `json:"id"`
	Name             *string           `json:"name,omitempty"`
	Description      *string           `json:"description,omitempty"`
	Format           formatSpec        `json:"format"`
	SchemaString     string            `json:"schemaString"`
	PartitionColumns []string          `json:"partitionColumns"`
	Configuration    map[string]string `json:"configuration"`
	CreatedTime      *int64            `json:"createdTime,omitempty"`
}

type txnAction struct {
	AppID       string `json:"appId"`
	Version     int64  `json:"version"`
	LastUpdated *int64 `json:"lastUpdated,omitempty"`
}

type addAction struct {
	Path             string            `json:"path"`
	PartitionValues  map[string]string `json:"partitionValues,omitempty"`
	Size             int64             `json:"size"`
	ModificationTime int64             `json:"modificationTime"`
	DataChange       bool              `json:"dataChange"`
	Stats            *string           `json:"stats,omitempty"`
}

type removeAction struct {
	Path                 string            `json:"path"`
	DeletionTimestamp    *int64            `json:"deletionTimestamp,omitempty"`
	DataChange           bool              `json:"dataChange"`
	ExtendedFileMetadata *bool             `json:"extendedFileMetadata,omitempty"`
	PartitionValues      map[string]string `json:"partitionValues,omitempty"`
	Size                 *int64            `json:"size,omitempty"`
}

// logChanges is what the log entries after a snapshot change: the last
// protocol and metaData, the last txn of each appId, and the last action
// of each path, as Delta replays a log.
type logChanges struct {
	protocol *protocolAction
	metaData *metaDataAction
	txns     map[string]txnAction
	files    map[string]*fileAction
}

// commitInfoLine starts the line of an entry that holds the commit's
// information. The copy's own entries keep every live file in it, so it
// is passed over without being read whole.
const commitInfoLine = `{"commitInfo":`

// apply replays the log entry of version, read from body.
func (changes *logChanges) apply(version int64, body io.Reader) error {
	lines := newLineReader(body)
	for {
		text, err := lines.next(commitInfoLine)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read %s: %w", logKey(version), err)
		}
		if len(bytes.TrimSpace(text)) == 0 {
			continue
		}
		var action struct {
			Protocol *protocolAction `json:"protocol"`
			MetaData *metaDataAction `json:"metaData"`
			Txn      *txnAction      `json:"txn"`
			Add      *addAction      `json:"add"`
			Remove   *removeAction   `json:"remove"`
		}
		if err := json.Unmarshal(text, &action); err != nil {
			return fmt.Errorf("%s: %w", logKey(version), err)
		}
		switch {
		case action.Protocol != nil:
			changes.protocol = action.Protocol
		case action.MetaData != nil:
			changes.metaData = action.MetaData
		case action.Txn != nil:
			changes.txns[action.Txn.AppID] = *action.Txn
		case action.Add != nil:
			changes.files[action.Add.Path] = addFile(action.Add)
		case action.Remove != nil:
			changes.files[action.Remove.Path] = removeFile(action.Remove)
		}
	}
}

// readChanges replays the log entries from first to last.
func readChanges(ctx context.Context, bucket storage.Bucket, first, last int64) (*logChanges, error) {
	changes := &logChanges{txns: map[string]txnAction{}, files: map[string]*fileAction{}}
	for version := first; version <= last; version++ {
		body, err := bucket.Open(ctx, logKey(version))
		if errors.Is(err, storage.ErrNotExist) {
			return nil, fmt.Errorf("Delta version %d is missing and no snapshot of the copy covers it: delete the copy and stream writes it again", version)
		}
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", logKey(version), err)
		}
		err = changes.apply(version, body)
		body.Close()
		if err != nil {
			return nil, err
		}
	}
	return changes, nil
}

// buildSnapshot writes the snapshot of version: the newest snapshot at
// or below it, merged with the log entries after that, or the log from
// version 0 when there is no snapshot. It holds the changes of those
// entries, not the files of the snapshot it reads: it merges the two as
// sorted streams into the new file. It returns the version of the
// snapshot it started from, -1 for none. A snapshot of version itself,
// which a run that a crash cut short wrote, is kept as it is: a reader
// of it passes over the tombstones that have expired since.
func buildSnapshot(ctx context.Context, bucket storage.Bucket, snapshots []int64, version, cutoff int64) (int64, error) {
	base := int64(-1)
	for index := len(snapshots) - 1; index >= 0; index-- {
		if snapshots[index] <= version {
			base = snapshots[index]
			break
		}
	}
	if base == version {
		return base, nil
	}
	changes, err := readChanges(ctx, bucket, base+1, version)
	if err != nil {
		return 0, err
	}
	header := snapshotHeader{Format: snapshotFormat, Version: version, Protocol: changes.protocol, MetaData: changes.metaData}
	txns := changes.txns
	var previous *snapshotReader
	if base >= 0 {
		if previous, err = openSnapshot(ctx, bucket, base, cutoff); err != nil {
			return 0, err
		}
		defer previous.Close()
		header.Protocol = cmp.Or(header.Protocol, previous.header.Protocol)
		header.MetaData = cmp.Or(header.MetaData, previous.header.MetaData)
		for _, txn := range previous.header.Txns {
			if _, changed := txns[txn.AppID]; !changed {
				txns[txn.AppID] = txn
			}
		}
	}
	for _, appID := range slices.Sorted(maps.Keys(txns)) {
		header.Txns = append(header.Txns, txns[appID])
	}
	paths := slices.Sorted(maps.Keys(changes.files))
	_, err = putStream(ctx, bucket.Put, snapshotKey(version), func(out io.Writer) error {
		return writeSnapshot(out, header, previous, changes.files, paths, cutoff)
	})
	if err != nil {
		return 0, fmt.Errorf("write %s: %w", snapshotKey(version), err)
	}
	return base, nil
}

// lastCheckpoint returns the version _last_checkpoint names, or -1 when
// there is none. The sink keeps it: only its own checkpoints move it.
func (sink *Sink) lastCheckpoint(ctx context.Context, bucket storage.Bucket) (int64, error) {
	if sink.checkpointKnown {
		return sink.checkpointed, nil
	}
	data, err := readObject(ctx, bucket, lastCheckpointKey)
	switch {
	case errors.Is(err, storage.ErrNotExist):
		sink.checkpointed = -1
	case err != nil:
		return 0, fmt.Errorf("read %s: %w", lastCheckpointKey, err)
	default:
		var hint struct {
			Version *int64 `json:"version"`
		}
		// A hint the copy cannot read counts as none: the next
		// maintenance writes it again, and no log entry is expired by
		// it until then.
		if json.Unmarshal(data, &hint) != nil || hint.Version == nil {
			sink.checkpointed = -1
		} else {
			sink.checkpointed = *hint.Version
		}
	}
	sink.checkpointKnown = true
	return sink.checkpointed, nil
}

// readObject reads a whole object.
func readObject(ctx context.Context, bucket storage.Bucket, key string) ([]byte, error) {
	reader, err := bucket.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return io.ReadAll(reader)
}

// checkpointStats is what _last_checkpoint says about a checkpoint, and
// a digest of the paths of its live files.
type checkpointStats struct {
	actions, adds, bytes int64
	live                 pathDigest
}

// pathDigest is a digest of a set of paths that does not depend on their
// order, so that the live files of a checkpoint, read a row at a time,
// are compared with the ones the copy holds without a list of either.
type pathDigest struct {
	count, sum, mixed uint64
}

// digestSeed is the seed of every pathDigest of the process.
var digestSeed = maphash.MakeSeed()

func (digest *pathDigest) add(path []byte) {
	hash := maphash.Bytes(digestSeed, path)
	digest.count++
	digest.sum += hash
	digest.mixed += hash * hash
}

// liveDigest is the digest of the paths of the live files of state.
func liveDigest(state copyState) pathDigest {
	var digest pathDigest
	for _, file := range state.files {
		hash := maphash.String(digestSeed, file.Path)
		digest.count++
		digest.sum += hash
		digest.mixed += hash * hash
	}
	return digest
}

// writeCheckpoint writes the checkpoint of version from its snapshot,
// then the hint (see the order above). It holds one row group of the
// checkpoint at a time.
func (sink *Sink) writeCheckpoint(ctx context.Context, bucket storage.Bucket, version, cutoff int64) (checkpointStats, error) {
	var stats checkpointStats
	encode := func(out io.Writer) error {
		snapshot, err := openSnapshot(ctx, bucket, version, cutoff)
		if err != nil {
			return err
		}
		defer snapshot.Close()
		stats, err = encodeCheckpoint(out, snapshot, sink.config.Maintenance.CheckpointGroupRows)
		return err
	}
	finished, err := putStream(ctx, bucket.PutIfAbsent, checkpointKey(version), encode)
	if errors.Is(err, storage.ErrExists) {
		// A run that crashed after this step wrote it: it holds the same
		// replay of the same entries. The hint counts it as this run
		// would have written it.
		err = nil
		if !finished {
			err = encode(io.Discard)
		}
	}
	if err != nil {
		return stats, fmt.Errorf("write %s: %w", checkpointKey(version), err)
	}
	hint, err := json.Marshal(map[string]int64{
		"version":       version,
		"size":          stats.actions,
		"sizeInBytes":   stats.bytes,
		"numOfAddFiles": stats.adds,
	})
	if err != nil {
		return stats, err
	}
	if err := bucket.Put(ctx, lastCheckpointKey, bytes.NewReader(hint)); err != nil {
		return stats, fmt.Errorf("write %s: %w", lastCheckpointKey, err)
	}
	sink.checkpointed, sink.checkpointKnown = version, true
	return stats, nil
}

// checkpointFields is the schema of a classic checkpoint, as Spark writes
// it, with the fields the copy's actions have. Every field is optional;
// a reader fills the ones it knows and this file does not have with NULL.
func checkpointFields() []parquet.Node {
	text := func(name string) parquet.Node { return parquet.Leaf(name, parquet.String) }
	long := func(name string) parquet.Node { return parquet.Leaf(name, parquet.Int64) }
	flag := func(name string) parquet.Node { return parquet.Leaf(name, parquet.Boolean) }
	textMap := func(name string) parquet.Node { return parquet.Map(name, text("key"), text("value")) }
	return []parquet.Node{
		parquet.Struct("txn", text("appId"), long("version"), long("lastUpdated")),
		parquet.Struct("add", text("path"), textMap("partitionValues"), long("size"), long("modificationTime"),
			flag("dataChange"), text("stats"), textMap("tags")),
		parquet.Struct("remove", text("path"), long("deletionTimestamp"), flag("dataChange"), flag("extendedFileMetadata"),
			textMap("partitionValues"), long("size")),
		parquet.Struct("metaData", text("id"), text("name"), text("description"),
			parquet.Struct("format", text("provider"), textMap("options")),
			text("schemaString"), parquet.List("partitionColumns", text("element")), textMap("configuration"),
			long("createdTime")),
		parquet.Struct("protocol", parquet.Leaf("minReaderVersion", parquet.Int32), parquet.Leaf("minWriterVersion", parquet.Int32)),
	}
}

// Fields of a checkpoint record, in the order of checkpointFields.
const (
	txnField = iota
	addField
	removeField
	metaDataField
	protocolField
	fieldCount
)

// encodeCheckpoint writes the checkpoint of snapshot to out, one row per
// action: the protocol, the metaData, the txns, then the files in the
// snapshot's order, a row group every groupRows rows. In a checkpoint no
// action is a change of data, so dataChange is false. The rows of files
// point into the file the snapshot reads into, which the writer reads
// when a row is added, so a row boxes nothing.
func encodeCheckpoint(out io.Writer, snapshot *snapshotReader, groupRows int) (checkpointStats, error) {
	var stats checkpointStats
	writer, err := parquet.NewNestedWriter(out, checkpointFields(), parquet.GZIP)
	if err != nil {
		return stats, err
	}
	// record is a row of one action: the field of the action holds
	// values, and the others are NULL. The rows of files reuse one record
	// each, so that values is boxed once.
	record := func(field int, values []any) []any {
		out := make([]any, fieldCount)
		out[field] = values
		return out
	}
	add := func(record []any) error {
		if err := writer.Add(record); err != nil {
			return err
		}
		stats.actions++
		if writer.GroupRows() >= int64(groupRows) {
			return writer.Flush()
		}
		return nil
	}
	header := snapshot.header
	if protocol := header.Protocol; protocol != nil {
		if err := add(record(protocolField, []any{protocol.MinReaderVersion, protocol.MinWriterVersion})); err != nil {
			return stats, err
		}
	}
	if meta := header.MetaData; meta != nil {
		columns := make([]any, len(meta.PartitionColumns))
		for index, name := range meta.PartitionColumns {
			columns[index] = name
		}
		if err := add(record(metaDataField, []any{meta.TableID, optionalText(meta.Name), optionalText(meta.Description),
			[]any{meta.Format.Provider, textMap(meta.Format.Options)},
			meta.SchemaString, columns, textMap(meta.Configuration), optionalLong(meta.CreatedTime)})); err != nil {
			return stats, err
		}
	}
	for _, txn := range header.Txns {
		if err := add(record(txnField, []any{txn.AppID, txn.Version, optionalLong(txn.LastUpdated)})); err != nil {
			return stats, err
		}
	}
	// The fields of an add and of a remove, in checkpointFields' order.
	file := &snapshot.file
	adds := []any{&file.path, nil, &file.size, &file.modificationTime, false, nil, nil}
	removes := []any{&file.path, nil, false, nil, nil, nil}
	addRecord, removeRecord := record(addField, adds), record(removeField, removes)
	for {
		_, more, err := snapshot.next()
		if err != nil {
			return stats, err
		}
		if !more {
			break
		}
		if !file.remove {
			adds[1], adds[5] = textMap(file.partitionValues), present(&file.stats, file.hasStats)
			stats.adds++
			stats.live.add(file.path)
			err = add(addRecord)
		} else {
			removes[1], removes[3] = present(&file.deletionTimestamp, file.hasDeletion), present(&file.extended, file.hasExtended)
			removes[4], removes[5] = textMap(file.partitionValues), present(&file.size, file.hasSize)
			err = add(removeRecord)
		}
		if err != nil {
			return stats, err
		}
	}
	stats.bytes, err = writer.Close()
	return stats, err
}

// present is value when has, and NULL when not.
func present[Value any](value *Value, has bool) any {
	if !has {
		return nil
	}
	return value
}

// noEntries is the empty map, boxed once.
var noEntries any = []parquet.KeyValue{}

// textMap is a map as the Parquet writer takes it, sorted by key. A
// missing map is written empty: Delta's maps are never NULL.
func textMap(values map[string]string) any {
	if len(values) == 0 {
		return noEntries
	}
	out := make([]parquet.KeyValue, 0, len(values))
	for _, key := range slices.Sorted(maps.Keys(values)) {
		out = append(out, parquet.KeyValue{Key: key, Value: values[key]})
	}
	return out
}

func optionalText(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func optionalLong(value *int64) any {
	if value == nil {
		return nil
	}
	return *value
}

// listedLog is what the log folder held when the maintenance began.
type listedLog struct {
	commits     map[int64]storage.ObjectInfo
	checkpoints []int64 // sorted
}

func listLog(ctx context.Context, bucket storage.Bucket) (listedLog, error) {
	out := listedLog{commits: map[int64]storage.ObjectInfo{}}
	for info, err := range bucket.List(ctx, logPrefix) {
		if err != nil {
			return listedLog{}, fmt.Errorf("list the Delta log: %w", err)
		}
		if version, isCommit := parseLogKey(info.Key); isCommit {
			out.commits[version] = info
		} else if version, isCheckpoint := parseCheckpointKey(info.Key); isCheckpoint {
			out.checkpoints = append(out.checkpoints, version)
		}
	}
	slices.Sort(out.checkpoints)
	return out, nil
}

func listSnapshots(ctx context.Context, bucket storage.Bucket) ([]int64, error) {
	var out []int64
	for info, err := range bucket.List(ctx, snapshotPrefix) {
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", snapshotPrefix, err)
		}
		if version, isSnapshot := parseSnapshotKey(info.Key); isSnapshot {
			out = append(out, version)
		}
	}
	slices.SortFunc(out, cmp.Compare[int64])
	return out, nil
}
