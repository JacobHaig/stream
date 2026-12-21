package delta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/uhstray-io/stream/storage"
)

// A checkpoint is the log replayed to one version, written as Parquet
// beside the log entries, so that a reader need not replay the log from
// version 0. Delta deletes the log entries that a checkpoint covers once
// they are older than the table's log retention, so a table with an old
// history can only be read from a checkpoint.
//
// This reader reads classic checkpoints: <v>.checkpoint.parquet, and the
// parts <v>.checkpoint.<part>.<parts>.parquet of a multi-part one. It does
// not read V2 checkpoints (<v>.checkpoint.<uuid>.json or .parquet), and it
// refuses a classic one that names sidecar files, which only V2 has.

// lastCheckpointKey is the hint that names the newest checkpoint. It may
// be missing or stale, so a listing has the last word.
const lastCheckpointKey = logPrefix + "_last_checkpoint"

// checkpointBatch is how many actions a checkpoint is decoded at a time.
const checkpointBatch = 1024

// checkpointFiles is one classic checkpoint: one file, or every part of a
// multi-part one.
type checkpointFiles struct {
	version int64
	parts   int      // 0 for a single file
	keys    []string // by part number
}

// checkpointName is what the name of a file of the log says about it.
type checkpointName struct {
	version     int64
	part, parts int  // both 0 for a single file
	isV2        bool // a V2 checkpoint, named by a UUID
}

// parseCheckpointKey reads the name of a checkpoint file. isCheckpoint is
// false for any other file of the log.
func parseCheckpointKey(key string) (name checkpointName, isCheckpoint bool) {
	rest := strings.TrimPrefix(key, logPrefix)
	if len(rest) < 20 || strings.Trim(rest[:20], "0123456789") != "" {
		return name, false
	}
	version, err := strconv.ParseInt(rest[:20], 10, 64)
	if err != nil {
		return name, false
	}
	kind, isCheckpoint := strings.CutPrefix(rest[20:], ".checkpoint.")
	if !isCheckpoint {
		return name, false
	}
	name.version = version
	if kind == "parquet" {
		return name, true
	}
	if numbers, isParquet := strings.CutSuffix(kind, ".parquet"); isParquet {
		part, parts, isPart := strings.Cut(numbers, ".")
		if isPart && len(part) == 10 && len(parts) == 10 {
			name.part, _ = strconv.Atoi(part)
			name.parts, _ = strconv.Atoi(parts)
			if name.part >= 1 && name.part <= name.parts {
				return name, true
			}
			return name, false
		}
	}
	if strings.HasSuffix(kind, ".parquet") || strings.HasSuffix(kind, ".json") {
		name.isV2 = true
		return name, true
	}
	return name, false
}

// readHint returns the version _last_checkpoint names. found is false
// when there is no hint or it cannot be read: a hint is only a hint, and a
// listing finds the checkpoints without it.
func readHint(ctx context.Context, bucket storage.Bucket) (version int64, found bool, err error) {
	object, err := bucket.Open(ctx, lastCheckpointKey)
	if errors.Is(err, storage.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	defer object.Close()
	var hint struct {
		Version *int64 `json:"version"`
	}
	if err := json.NewDecoder(io.LimitReader(object, 1<<20)).Decode(&hint); err != nil || hint.Version == nil || *hint.Version < 0 {
		return 0, false, nil
	}
	return *hint.Version, true, nil
}

// hintKey is the key a listing starts after to see the files of version
// and later ones.
func hintKey(version int64) string { return fmt.Sprintf("%s%020d", logPrefix, version) }

// checkpointSearch is what a listing of the log found for one version.
type checkpointSearch struct {
	found bool
	best  checkpointFiles // the newest complete classic checkpoint
	// newestV2 is the newest V2 checkpoint at or before the version, -1
	// for none. It is only named in errors.
	newestV2 int64
}

// findCheckpoint lists the log after the key after, and returns the newest
// complete classic checkpoint at or before version.
func findCheckpoint(ctx context.Context, bucket storage.Bucket, after string, version int64) (checkpointSearch, error) {
	search := checkpointSearch{newestV2: -1}
	parts := map[int64]map[int]map[int]string{} // version, parts, part: key
	for info, err := range storage.ListFrom(ctx, bucket, logPrefix, after) {
		if err != nil {
			return search, err
		}
		name, isCheckpoint := parseCheckpointKey(info.Key)
		if !isCheckpoint || name.version > version {
			continue
		}
		if name.isV2 {
			search.newestV2 = max(search.newestV2, name.version)
			continue
		}
		if parts[name.version] == nil {
			parts[name.version] = map[int]map[int]string{}
		}
		if parts[name.version][name.parts] == nil {
			parts[name.version][name.parts] = map[int]string{}
		}
		parts[name.version][name.parts][name.part] = info.Key
	}
	for _, candidate := range slices.Backward(slices.Sorted(maps.Keys(parts))) {
		// A single file first, then the multi-part one with the fewest
		// parts: both hold the same actions, and a writer that crashed
		// while writing parts leaves some of them behind.
		for _, count := range slices.Sorted(maps.Keys(parts[candidate])) {
			files := parts[candidate][count]
			if count > 0 && len(files) != count {
				continue // not every part is there
			}
			search.found = true
			search.best = checkpointFiles{version: candidate, parts: count}
			for _, part := range slices.Sorted(maps.Keys(files)) {
				search.best.keys = append(search.best.keys, files[part])
			}
			return search, nil
		}
	}
	return search, nil
}

// latestCheckpoint returns the newest complete classic checkpoint at or
// before version, as the Delta protocol finds it: from the version
// _last_checkpoint names, and from the start of the log when there is no
// hint, the hint is past version, or nothing complete is there.
func latestCheckpoint(ctx context.Context, bucket storage.Bucket, version int64) (checkpointSearch, error) {
	hint, hinted, err := readHint(ctx, bucket)
	if err != nil {
		return checkpointSearch{}, err
	}
	if hinted && hint <= version {
		// Keys after "<hint>" begin with the files of the hinted version.
		search, err := findCheckpoint(ctx, bucket, hintKey(hint), version)
		if err != nil || search.found {
			return search, err
		}
	}
	return findCheckpoint(ctx, bucket, "", version)
}

// checkpointAction is one row of a checkpoint: one action, as parquet-go
// reads it. It holds only the columns this reader needs; a column a writer
// left out reads as NULL.
type checkpointAction struct {
	Add *struct {
		Path            *string           `parquet:"path,optional"`
		PartitionValues map[string]string `parquet:"partitionValues,optional"`
		Size            *int64            `parquet:"size,optional"`
		DeletionVector  *struct {
			StorageType *string `parquet:"storageType,optional"`
		} `parquet:"deletionVector,optional"`
	} `parquet:"add,optional"`
	MetaData *struct {
		TableID *string `parquet:"id,optional"`
		Format  *struct {
			Provider *string `parquet:"provider,optional"`
		} `parquet:"format,optional"`
		SchemaString     *string           `parquet:"schemaString,optional"`
		PartitionColumns []string          `parquet:"partitionColumns,optional,list"`
		Configuration    map[string]string `parquet:"configuration,optional"`
	} `parquet:"metaData,optional"`
	Protocol *struct {
		MinReaderVersion *int32   `parquet:"minReaderVersion,optional"`
		ReaderFeatures   []string `parquet:"readerFeatures,optional,list"`
	} `parquet:"protocol,optional"`
	Sidecar *struct {
		Path *string `parquet:"path,optional"`
	} `parquet:"sidecar,optional"`
}

// loadCheckpoint reads a classic checkpoint into the snapshot of its
// version. It has the live files, the protocol and the metaData; which
// versions before it changed the rows it does not say, so changed is the
// checkpoint's version and floor marks it.
func loadCheckpoint(ctx context.Context, bucket storage.Bucket, files checkpointFiles) (*snapshot, error) {
	snap := &snapshot{version: files.version, changed: files.version, floor: files.version, files: map[string]dataFile{}}
	var protocol *protocolAction
	var metadata *metadataAction
	for _, key := range files.keys {
		err := readCheckpointPart(ctx, bucket, key, func(action *checkpointAction) error {
			switch {
			case action.Sidecar != nil:
				return errors.New("it names sidecar files: it is a V2 checkpoint, which is not supported")
			case action.Add != nil:
				return snap.checkpointAdd(action)
			case action.Protocol != nil:
				if protocol != nil {
					return errors.New("it has two protocol actions")
				}
				protocol = &protocolAction{}
				if action.Protocol.MinReaderVersion != nil {
					protocol.MinReaderVersion = int(*action.Protocol.MinReaderVersion)
				}
				// Parquet does not tell an empty list from a missing one.
				features := append([]string{}, action.Protocol.ReaderFeatures...)
				protocol.ReaderFeatures = &features
			case action.MetaData != nil:
				if metadata != nil {
					return errors.New("it has two metaData actions")
				}
				given := action.MetaData
				metadata = &metadataAction{
					TableID:          deref(given.TableID),
					SchemaString:     deref(given.SchemaString),
					PartitionColumns: given.PartitionColumns,
					Configuration:    given.Configuration,
				}
				if given.Format != nil {
					metadata.Format.Provider = deref(given.Format.Provider)
				}
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("checkpoint %s: %w", key, err)
		}
	}
	fail := func(err error) (*snapshot, error) {
		return nil, fmt.Errorf("checkpoint of version %d: %w", files.version, err)
	}
	if protocol == nil || metadata == nil {
		return fail(errors.New("it has no protocol or no metaData action"))
	}
	if err := protocol.check(); err != nil {
		return fail(err)
	}
	snap.protocol = true
	if err := snap.describe(metadata); err != nil {
		return fail(err)
	}
	return snap, nil
}

// checkpointAdd takes one live file of a checkpoint.
func (snap *snapshot) checkpointAdd(action *checkpointAction) error {
	add := action.Add
	if add.Path == nil {
		return errors.New("an add has no path")
	}
	file := dataFile{partitions: make(map[string]*string, len(add.PartitionValues))}
	for name, value := range add.PartitionValues {
		file.partitions[name] = &value
	}
	var err error
	if file.path, err = dataKey(*add.Path); err != nil {
		return fmt.Errorf("add: %w", err)
	}
	switch {
	case add.DeletionVector != nil && add.DeletionVector.StorageType != nil:
		return fmt.Errorf("add %q: deletion vectors are not supported", *add.Path)
	case add.Size == nil || *add.Size <= 0:
		return fmt.Errorf("add %q: the size is missing or not positive", *add.Path)
	}
	if _, twice := snap.files[file.path]; twice {
		return fmt.Errorf("add %q: the checkpoint names this file twice", *add.Path)
	}
	file.size = *add.Size
	snap.files[file.path] = file
	return nil
}

func deref(text *string) string {
	if text == nil {
		return ""
	}
	return *text
}

// readCheckpointPart gives each the actions of one checkpoint file.
func readCheckpointPart(ctx context.Context, bucket storage.Bucket, key string, each func(*checkpointAction) error) (err error) {
	defer damaged(&err)
	info, err := bucket.Stat(ctx, key)
	if err != nil {
		return err
	}
	var content io.ReaderAt = &rangeReader{ctx: ctx, bucket: bucket, key: key, size: info.Size}
	if info.Size <= readBuffer {
		whole := make([]byte, info.Size)
		if _, err := content.ReadAt(whole, 0); err != nil {
			return err
		}
		content = bytes.NewReader(whole)
	}
	file, err := parquet.OpenFile(content, info.Size, parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true),
		parquet.ReadBufferSize(readBuffer))
	if err != nil {
		return err
	}
	reader := parquet.NewGenericReader[checkpointAction](file)
	defer reader.Close()
	actions := make([]checkpointAction, checkpointBatch)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		clear(actions)
		count, err := reader.Read(actions)
		for index := range count {
			if err := each(&actions[index]); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
