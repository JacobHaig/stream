package engine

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

	"github.com/uhstray-io/stream/storage"
)

// Checkpoint directories under <checkpoints>/<pipeline>/.
const (
	offsetsDir = "offsets/"
	stateDir   = "state/"
	commitsDir = "commits/"
	eventsDir  = "events/"
	// sourcesDir holds one directory per source, for the state a source
	// keeps beside the offsets it was written with: the read set of a file
	// source is the one there is (see runner.attachSourceAreas). A full
	// refresh drops it with the rest, because the offsets go with it.
	sourcesDir = "sources/"

	// baseKey holds the epoch base: every epoch number used before the
	// last full refresh is at most the base, and new epochs count up from
	// it. clear keeps this file, so epoch numbers are never reused.
	// Sinks are idempotent by epoch number; a reused number would make
	// them skip the new epoch.
	baseKey = "epoch_base.json"

	// markerKey exists while a full refresh is decided but not finished.
	// A pipeline that finds it at start finishes the refresh first.
	markerKey = "refresh_in_progress.json"
)

// baseRecord is the content of baseKey.
type baseRecord struct {
	Base uint64    `json:"base"`
	Time time.Time `json:"time"`
}

// offsetRecord is the plan of one epoch: offsets/<epoch>.json. Once it is
// written, the epoch means exactly these source ranges.
type offsetRecord struct {
	Epoch   uint64                 `json:"epoch"`
	Time    time.Time              `json:"time"`
	Sources map[string]sourceRange `json:"sources"`
	// Definition is the digest of the definition that planned the epoch
	// (program.definition). Only that definition may run it again; any
	// other supersedes it. A record of a dynamic pipeline without one was
	// written before it was kept, and is superseded too.
	Definition string `json:"definition,omitempty"`
	// Recompute is set for a recompute by difference.
	Recompute *recomputePlan `json:"recompute,omitempty"`
}

// sourceRange is the range (From, To] of one source in one epoch. Offsets
// are opaque bytes (base64 in JSON); nil is the beginning of the source.
type sourceRange struct {
	From []byte `json:"from"`
	To   []byte `json:"to"`
}

// ends returns the end offset of every source.
func (r offsetRecord) ends() map[string][]byte {
	m := make(map[string][]byte, len(r.Sources))
	for name, s := range r.Sources {
		m[name] = s.To
	}
	return m
}

// commitRecord marks an epoch done: commits/<epoch>.json.
type commitRecord struct {
	Epoch      uint64                 `json:"epoch"`
	Time       time.Time              `json:"time"`
	DurationMS int64                  `json:"duration_ms"`
	Cause      string                 `json:"cause,omitempty"` // "recompute" or empty
	Tables     map[string]tableCommit `json:"tables,omitempty"`
	// State is the epoch's state manifest. It rides in the commit record,
	// so an epoch writes one object fewer: on a local disk each object
	// costs an fsync of the file and one of its directory. Checkpoints
	// written before this have the manifest in state/<epoch>.json instead,
	// and are still read (see checkpoints.readManifest).
	State *stateManifest `json:"state,omitempty"`
}

// tableCommit is what one table committed in an epoch, and, for a dynamic
// table, its definition fingerprint and schema after the epoch.
type tableCommit struct {
	Rows      int   `json:"rows"`
	Version   int64 `json:"version,omitempty"`
	Committed bool  `json:"committed"`
	tableMeta
}

// epochKey returns the key of an epoch file, such as
// "commits/00000000000000000007.json".
func epochKey(dir string, epoch uint64, ext string) string {
	return fmt.Sprintf("%s%020d%s", dir, epoch, ext)
}

// parseEpochKey returns the epoch of a key made by epochKey.
func parseEpochKey(key, dir, ext string) (uint64, bool) {
	name, ok := strings.CutPrefix(key, dir)
	if !ok {
		return 0, false
	}
	name, ok = strings.CutSuffix(name, ext)
	if !ok || len(name) != 20 {
		return 0, false
	}
	n, err := strconv.ParseUint(name, 10, 64)
	return n, err == nil
}

// checkpoints reads and writes the checkpoint files of one pipeline. Its
// bucket is <checkpoints>/<pipeline>.
type checkpoints struct {
	b storage.Bucket
}

// latestCommit returns the largest epoch with a commit record.
func (c checkpoints) latestCommit(ctx context.Context) (uint64, bool, error) {
	var latest uint64
	found := false
	for info, err := range c.b.List(ctx, commitsDir) {
		if err != nil {
			return 0, false, fmt.Errorf("list commit log: %w", err)
		}
		if e, ok := parseEpochKey(info.Key, commitsDir, ".json"); ok && (!found || e > latest) {
			latest, found = e, true
		}
	}
	return latest, found, nil
}

// readOffsets reads offsets/<epoch>.json. ok is false if it does not exist.
func (c checkpoints) readOffsets(ctx context.Context, epoch uint64) (rec offsetRecord, ok bool, err error) {
	data, err := c.read(ctx, epochKey(offsetsDir, epoch, ".json"))
	if errors.Is(err, storage.ErrNotExist) {
		return offsetRecord{}, false, nil
	}
	if err != nil {
		return offsetRecord{}, false, err
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		return offsetRecord{}, false, permanent(fmt.Errorf("offset log of epoch %d: %w", epoch, err))
	}
	if rec.Epoch != epoch {
		return offsetRecord{}, false, permanent(fmt.Errorf("offset log of epoch %d holds epoch %d", epoch, rec.Epoch))
	}
	return rec, true, nil
}

// writeOffsets writes the plan of an epoch with PutIfAbsent and returns the
// stored plan. If a plan for the epoch exists already (an earlier attempt
// wrote it, or a retried request was applied twice), the stored plan wins.
func (c checkpoints) writeOffsets(ctx context.Context, rec offsetRecord) (offsetRecord, error) {
	data, err := json.Marshal(rec)
	if err != nil {
		return offsetRecord{}, permanent(fmt.Errorf("encode offset log: %w", err))
	}
	key := epochKey(offsetsDir, rec.Epoch, ".json")
	err = c.b.PutIfAbsent(ctx, key, bytes.NewReader(data))
	if errors.Is(err, storage.ErrExists) {
		stored, ok, err := c.readOffsets(ctx, rec.Epoch)
		if err != nil {
			return offsetRecord{}, err
		}
		if !ok {
			return offsetRecord{}, fmt.Errorf("offset log of epoch %d: exists, then vanished", rec.Epoch)
		}
		return stored, nil
	}
	if err != nil {
		return offsetRecord{}, fmt.Errorf("write offset log of epoch %d: %w", rec.Epoch, err)
	}
	return rec, nil
}

// readCommit reads commits/<epoch>.json.
func (c checkpoints) readCommit(ctx context.Context, epoch uint64) (commitRecord, error) {
	data, err := c.read(ctx, epochKey(commitsDir, epoch, ".json"))
	if err != nil {
		return commitRecord{}, err
	}
	var rec commitRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return commitRecord{}, permanent(fmt.Errorf("commit log of epoch %d: %w", epoch, err))
	}
	return rec, nil
}

// writeCommit writes commits/<epoch>.json. If it exists already, the epoch
// is already done and the call succeeds.
func (c checkpoints) writeCommit(ctx context.Context, rec commitRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return permanent(fmt.Errorf("encode commit log: %w", err))
	}
	err = c.b.PutIfAbsent(ctx, epochKey(commitsDir, rec.Epoch, ".json"), bytes.NewReader(data))
	if err != nil && !errors.Is(err, storage.ErrExists) {
		return fmt.Errorf("write commit log of epoch %d: %w", rec.Epoch, err)
	}
	return nil
}

// prune deletes the offset, state and commit files of every epoch before
// keepFrom. Commit records go first, so that an interrupted prune never
// leaves a commit record without its state.
func (c checkpoints) prune(ctx context.Context, keepFrom uint64) error {
	for _, d := range []struct{ dir, ext string }{
		{commitsDir, ".json"}, {offsetsDir, ".json"}, // state: see pruneState
	} {
		var old []string
		for info, err := range c.b.List(ctx, d.dir) {
			if err != nil {
				return err
			}
			if e, ok := parseEpochKey(info.Key, d.dir, d.ext); ok && e < keepFrom {
				old = append(old, info.Key)
			}
		}
		for _, k := range old {
			if err := c.b.Delete(ctx, k); err != nil && !errors.Is(err, storage.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

// base returns the epoch base (0 if no full refresh happened).
func (c checkpoints) base(ctx context.Context) (uint64, error) {
	data, err := c.read(ctx, baseKey)
	if errors.Is(err, storage.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var rec baseRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return 0, permanent(fmt.Errorf("%s: %w", baseKey, err))
	}
	return rec.Base, nil
}

// highest returns the largest epoch number ever used: the epoch base, or
// the largest epoch with an offset or commit file, whichever is larger.
func (c checkpoints) highest(ctx context.Context) (uint64, error) {
	high, err := c.base(ctx)
	if err != nil {
		return 0, err
	}
	for _, dir := range []string{offsetsDir, commitsDir} {
		for info, err := range c.b.List(ctx, dir) {
			if err != nil {
				return 0, err
			}
			if e, ok := parseEpochKey(info.Key, dir, ".json"); ok {
				high = max(high, e)
			}
		}
	}
	return high, nil
}

// writeBase sets the epoch base.
func (c checkpoints) writeBase(ctx context.Context, base uint64) error {
	data, err := json.Marshal(baseRecord{Base: base, Time: time.Now().UTC()})
	if err != nil {
		return permanent(err)
	}
	if err := c.b.Put(ctx, baseKey, bytes.NewReader(data)); err != nil {
		return fmt.Errorf("write %s: %w", baseKey, err)
	}
	return nil
}

// refreshMarker is the content of markerKey: a full refresh that was
// decided and not finished.
type refreshMarker struct {
	// Base is the largest epoch used before the refresh; the epochs after
	// it count on from Base.
	Base uint64 `json:"base"`
	// Cause is "requested" or "upstream <pipeline>".
	Cause string    `json:"cause"`
	Time  time.Time `json:"time"`
}

// readMarker reads the refresh marker. ok is false if there is none.
func (c checkpoints) readMarker(ctx context.Context) (m refreshMarker, ok bool, err error) {
	data, err := c.read(ctx, markerKey)
	if errors.Is(err, storage.ErrNotExist) {
		return refreshMarker{}, false, nil
	}
	if err != nil {
		return refreshMarker{}, false, err
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return refreshMarker{}, false, permanent(fmt.Errorf("%s: %w", markerKey, err))
	}
	return m, true, nil
}

// writeMarker writes the refresh marker if there is none, and returns the
// stored one.
func (c checkpoints) writeMarker(ctx context.Context, m refreshMarker) (refreshMarker, error) {
	data, err := json.Marshal(m)
	if err != nil {
		return refreshMarker{}, permanent(err)
	}
	err = c.b.PutIfAbsent(ctx, markerKey, bytes.NewReader(data))
	if errors.Is(err, storage.ErrExists) {
		stored, ok, err := c.readMarker(ctx)
		if err != nil {
			return refreshMarker{}, err
		}
		if ok {
			return stored, nil
		}
		return refreshMarker{}, fmt.Errorf("%s: exists, then vanished", markerKey)
	}
	if err != nil {
		return refreshMarker{}, fmt.Errorf("write %s: %w", markerKey, err)
	}
	return m, nil
}

// deleteMarker deletes the refresh marker: the refresh is complete.
func (c checkpoints) deleteMarker(ctx context.Context) error {
	if err := c.b.Delete(ctx, markerKey); err != nil && !errors.Is(err, storage.ErrNotExist) {
		return fmt.Errorf("delete %s: %w", markerKey, err)
	}
	return nil
}

// sourceDir is where the source named name keeps its own state. The name
// is reduced to the characters that are plainly safe in a path, with a
// hash of the whole of it, so that any two names give two directories.
func sourceDir(name string) string {
	var safe strings.Builder
	for i := range len(name) {
		switch char := name[i]; {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9', char == '-':
			safe.WriteByte(char)
		default:
			safe.WriteByte('_')
		}
	}
	sum := sha256.Sum256([]byte(name))
	return sourcesDir + safe.String() + "-" + hex.EncodeToString(sum[:8])
}

// clear deletes every offset, state and commit file, and the state every
// source keeps beside them. The event log, the epoch base and the refresh
// marker stay.
// Commit records go first, as in prune.
func (c checkpoints) clear(ctx context.Context) error {
	for _, dir := range []string{commitsDir, stateDir, offsetsDir, sourcesDir} {
		var keys []string
		for info, err := range c.b.List(ctx, dir) {
			if err != nil {
				return err
			}
			keys = append(keys, info.Key)
		}
		for _, k := range keys {
			if err := c.b.Delete(ctx, k); err != nil && !errors.Is(err, storage.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

func (c checkpoints) read(ctx context.Context, key string) ([]byte, error) {
	rc, err := c.b.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", key, err)
	}
	return data, nil
}
