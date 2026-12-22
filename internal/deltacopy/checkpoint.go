package deltacopy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
// reader, ADR-0042), so it keeps the same replay as JSON beside the log,
// _stream/snapshot-<v>.json, and builds the next one from it and the
// entries after it. Delta readers never look in _stream, and a Delta
// VACUUM passes over folders whose names start with an underscore.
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
	// copy, never misread.
	snapshotFormat = 1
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
	PartitionValues  map[string]string `json:"partitionValues"`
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

// deletedAt is when the commit that removed the file was written, in
// Unix milliseconds; 0 when the action does not say.
func (remove removeAction) deletedAt() int64 {
	if remove.DeletionTimestamp == nil {
		return 0
	}
	return *remove.DeletionTimestamp
}

// logSnapshot is the log replayed to one version: what a checkpoint of
// that version holds. It is also the snapshot file, as JSON.
type logSnapshot struct {
	Format   int             `json:"format"`
	Version  int64           `json:"version"`
	Protocol *protocolAction `json:"protocol"`
	MetaData *metaDataAction `json:"metaData"`
	Txns     []txnAction     `json:"txns"`
	Adds     []addAction     `json:"adds"`
	Removes  []removeAction  `json:"removes"`
}

// logReplay replays log entries onto a snapshot, by Delta's rules: the
// last protocol, metaData and txn of each appId win; an add makes a path
// live and a remove makes it a tombstone.
type logReplay struct {
	version  int64
	protocol *protocolAction
	metaData *metaDataAction
	txns     map[string]txnAction
	adds     map[string]addAction
	removes  map[string]removeAction
}

func newReplay(base logSnapshot) *logReplay {
	replay := &logReplay{version: base.Version, protocol: base.Protocol, metaData: base.MetaData,
		txns: make(map[string]txnAction, len(base.Txns)), adds: make(map[string]addAction, len(base.Adds)), removes: make(map[string]removeAction, len(base.Removes))}
	for _, txn := range base.Txns {
		replay.txns[txn.AppID] = txn
	}
	for _, add := range base.Adds {
		replay.adds[add.Path] = add
	}
	for _, remove := range base.Removes {
		replay.removes[remove.Path] = remove
	}
	return replay
}

// apply replays the log entry of version, whose bytes are data.
func (replay *logReplay) apply(version int64, data []byte) error {
	for line := range strings.Lines(string(data)) {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var action struct {
			Protocol *protocolAction `json:"protocol"`
			MetaData *metaDataAction `json:"metaData"`
			Txn      *txnAction      `json:"txn"`
			Add      *addAction      `json:"add"`
			Remove   *removeAction   `json:"remove"`
		}
		if err := json.Unmarshal([]byte(line), &action); err != nil {
			return fmt.Errorf("%s: %w", logKey(version), err)
		}
		switch {
		case action.Protocol != nil:
			replay.protocol = action.Protocol
		case action.MetaData != nil:
			replay.metaData = action.MetaData
		case action.Txn != nil:
			replay.txns[action.Txn.AppID] = *action.Txn
		case action.Add != nil:
			replay.adds[action.Add.Path] = *action.Add
			delete(replay.removes, action.Add.Path)
		case action.Remove != nil:
			delete(replay.adds, action.Remove.Path)
			replay.removes[action.Remove.Path] = *action.Remove
		}
	}
	replay.version = version
	return nil
}

// expire drops the tombstones of files removed before cutoff (Unix
// milliseconds): no version still kept reads them.
func (replay *logReplay) expire(cutoff int64) {
	maps.DeleteFunc(replay.removes, func(_ string, remove removeAction) bool { return remove.deletedAt() < cutoff })
}

// snapshot returns the replay as a snapshot, every list sorted, so the
// same log gives the same snapshot and the same checkpoint.
func (replay *logReplay) snapshot() logSnapshot {
	out := logSnapshot{Format: snapshotFormat, Version: replay.version, Protocol: replay.protocol, MetaData: replay.metaData,
		Txns: make([]txnAction, 0, len(replay.txns)), Adds: make([]addAction, 0, len(replay.adds)), Removes: make([]removeAction, 0, len(replay.removes))}
	for _, appID := range slices.Sorted(maps.Keys(replay.txns)) {
		out.Txns = append(out.Txns, replay.txns[appID])
	}
	for _, path := range slices.Sorted(maps.Keys(replay.adds)) {
		out.Adds = append(out.Adds, replay.adds[path])
	}
	for _, path := range slices.Sorted(maps.Keys(replay.removes)) {
		out.Removes = append(out.Removes, replay.removes[path])
	}
	return out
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

// rebuild replays the log to version: from the newest snapshot at or
// below it and the entries after that, or from version 0 when there is
// no snapshot. It returns the version of the snapshot it started from,
// -1 for none.
func rebuild(ctx context.Context, bucket storage.Bucket, snapshots []int64, version int64) (*logReplay, int64, error) {
	base := int64(-1)
	replay := newReplay(logSnapshot{Version: -1})
	for index := len(snapshots) - 1; index >= 0; index-- {
		if snapshots[index] > version {
			continue
		}
		data, err := readObject(ctx, bucket, snapshotKey(snapshots[index]))
		if err != nil {
			return nil, 0, fmt.Errorf("read %s: %w", snapshotKey(snapshots[index]), err)
		}
		var saved logSnapshot
		if err := json.Unmarshal(data, &saved); err != nil {
			return nil, 0, fmt.Errorf("%s: %w", snapshotKey(snapshots[index]), err)
		}
		if saved.Format != snapshotFormat {
			return nil, 0, fmt.Errorf("%s is in format %d, and this stream reads format %d: delete the copy and stream writes it again",
				snapshotKey(snapshots[index]), saved.Format, snapshotFormat)
		}
		if saved.Version != snapshots[index] {
			return nil, 0, fmt.Errorf("%s holds version %d", snapshotKey(snapshots[index]), saved.Version)
		}
		base, replay = saved.Version, newReplay(saved)
		break
	}
	for next := base + 1; next <= version; next++ {
		data, err := readObject(ctx, bucket, logKey(next))
		if errors.Is(err, storage.ErrNotExist) {
			return nil, 0, fmt.Errorf("Delta version %d is missing and no snapshot of the copy covers it: delete the copy and stream writes it again", next)
		}
		if err != nil {
			return nil, 0, fmt.Errorf("read %s: %w", logKey(next), err)
		}
		if err := replay.apply(next, data); err != nil {
			return nil, 0, err
		}
	}
	return replay, base, nil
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

// writeCheckpoint writes the snapshot, the checkpoint and the hint of
// one version, in that order (see the order above).
func (sink *Sink) writeCheckpoint(ctx context.Context, bucket storage.Bucket, snapshot logSnapshot) error {
	saved, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	if err := bucket.Put(ctx, snapshotKey(snapshot.Version), bytes.NewReader(saved)); err != nil {
		return fmt.Errorf("write %s: %w", snapshotKey(snapshot.Version), err)
	}
	records := checkpointRecords(snapshot)
	var file bytes.Buffer
	size, err := parquet.WriteNested(&file, checkpointFields(), records, parquet.GZIP)
	if err != nil {
		return fmt.Errorf("checkpoint of version %d: %w", snapshot.Version, err)
	}
	err = bucket.PutIfAbsent(ctx, checkpointKey(snapshot.Version), bytes.NewReader(file.Bytes()))
	if errors.Is(err, storage.ErrExists) {
		// A run that crashed after this step wrote it: it holds the same
		// replay of the same entries.
		err = nil
	}
	if err != nil {
		return fmt.Errorf("write %s: %w", checkpointKey(snapshot.Version), err)
	}
	hint, err := json.Marshal(map[string]int64{
		"version":       snapshot.Version,
		"size":          int64(len(records)),
		"sizeInBytes":   size,
		"numOfAddFiles": int64(len(snapshot.Adds)),
	})
	if err != nil {
		return err
	}
	if err := bucket.Put(ctx, lastCheckpointKey, bytes.NewReader(hint)); err != nil {
		return fmt.Errorf("write %s: %w", lastCheckpointKey, err)
	}
	sink.checkpointed, sink.checkpointKnown = snapshot.Version, true
	return nil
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

// checkpointRecords is one row per action: the protocol, the metaData,
// the txns, the adds, then the tombstones. In a checkpoint no action is a
// change of data, so dataChange is false.
func checkpointRecords(snapshot logSnapshot) [][]any {
	const (
		txnField = iota
		addField
		removeField
		metaDataField
		protocolField
		fieldCount
	)
	count := len(snapshot.Txns) + len(snapshot.Adds) + len(snapshot.Removes) + 2
	records := make([][]any, 0, count)
	// All records live until WriteNested returns. Share one backing
	// array and cap each record at its own fields.
	fields := make([]any, count*fieldCount)
	record := func(field int, value []any) {
		out := fields[:fieldCount:fieldCount]
		fields = fields[fieldCount:]
		out[field] = value
		records = append(records, out)
	}
	if protocol := snapshot.Protocol; protocol != nil {
		record(protocolField, []any{protocol.MinReaderVersion, protocol.MinWriterVersion})
	}
	if meta := snapshot.MetaData; meta != nil {
		columns := make([]any, len(meta.PartitionColumns))
		for index, name := range meta.PartitionColumns {
			columns[index] = name
		}
		record(metaDataField, []any{meta.TableID, optionalText(meta.Name), optionalText(meta.Description),
			[]any{meta.Format.Provider, textMap(meta.Format.Options)},
			meta.SchemaString, columns, textMap(meta.Configuration), optionalLong(meta.CreatedTime)})
	}
	for _, txn := range snapshot.Txns {
		record(txnField, []any{txn.AppID, txn.Version, optionalLong(txn.LastUpdated)})
	}
	for _, add := range snapshot.Adds {
		record(addField, []any{add.Path, textMap(add.PartitionValues), add.Size, add.ModificationTime, false,
			optionalText(add.Stats), nil})
	}
	for _, remove := range snapshot.Removes {
		var extended any
		if remove.ExtendedFileMetadata != nil {
			extended = *remove.ExtendedFileMetadata
		}
		record(removeField, []any{remove.Path, optionalLong(remove.DeletionTimestamp), false, extended,
			textMap(remove.PartitionValues), optionalLong(remove.Size)})
	}
	return records
}

// textMap is a map as WriteNested takes it, sorted by key. A missing map
// is written empty: Delta's maps are never NULL.
func textMap(values map[string]string) []parquet.KeyValue {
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
