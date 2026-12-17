package partitionexec

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// The epoch protocol is the engine's (ADR-0003, ADR-0011), so that the
// tests of this package cover the replay of an epoch and a restart as the
// engine would do them:
//
//  1. offsets/<epoch>.json says what the epoch reads, before it reads it.
//  2. The epoch runs, and every table commits its delta under the number of
//     the epoch. A table that has the epoch already skips it.
//  3. The state is written, as deferred writes.
//  4. commits/<epoch>.json names the state and makes the epoch done. Then one
//     flush makes it durable.
//
// It is not a second engine: it has no lease, no retries, no recompute after
// a changed definition, and it deletes no old checkpoints.

const (
	offsetsDir      = "offsets/"
	commitsDir      = "commits/"
	manifestVersion = 1
)

// ErrCheckpoint is returned (wrapped) by Open for a checkpoint that this
// pipeline and these settings cannot go on from. It needs a full refresh.
var ErrCheckpoint = errors.New("partitionexec: the checkpoint is of another pipeline or number of slots")

// offsetRange is what an epoch reads of one source: (From, Upto].
type offsetRange struct {
	From []byte `json:"from"`
	Upto []byte `json:"to"`
}

// offsetRecord is offsets/<epoch>.json.
type offsetRecord struct {
	Epoch   uint64                 `json:"epoch"`
	Sources map[string]offsetRange `json:"sources"`
}

// commitRecord is commits/<epoch>.json.
type commitRecord struct {
	Version    int               `json:"version"`
	Epoch      uint64            `json:"epoch"`
	Definition string            `json:"definition"`
	Groups     int               `json:"groups"`
	Slots      int               `json:"slots"`
	Offsets    map[string][]byte `json:"offsets"` // where each source is after the epoch
	State      []nodeState       `json:"state"`
}

// Runner runs a pipeline from its sources into its tables, with checkpoints.
type Runner struct {
	executor    *Executor
	checkpoints storage.Bucket
	writers     map[string]*table.Writer
	definition  string
	epoch       uint64            // the last one committed
	offsets     map[string][]byte // after that epoch
	failed      error
}

// Open starts a pipeline, from its last committed epoch if checkpoints has
// one. The layout may have another number of partitions than the run that
// wrote them, but not another number of slots.
func Open(ctx context.Context, pipeline *plan.Pipeline, checkpoints storage.Bucket, layout Layout) (*Runner, error) {
	executor, err := New(ctx, pipeline, layout)
	if err != nil {
		return nil, err
	}
	runner := &Runner{executor: executor, checkpoints: checkpoints, writers: map[string]*table.Writer{},
		definition: definitionOf(executor.program), offsets: map[string][]byte{}}
	for _, info := range executor.program.Tables() {
		if info.Location == "" {
			return nil, fmt.Errorf("partitionexec: table %s has no location", info.Name)
		}
		writer, err := table.OpenWriter(ctx, info.Location, table.WriterID{Pipeline: pipeline.Name, Table: info.Name})
		if err != nil {
			return nil, err
		}
		runner.writers[info.Name] = writer
	}
	last, found, err := runner.lastCommit(ctx)
	if err != nil || !found {
		return runner, err
	}
	var commit commitRecord
	if err := runner.read(ctx, recordKey(commitsDir, last), &commit); err != nil {
		return nil, err
	}
	if commit.Version != manifestVersion || commit.Definition != runner.definition || commit.Groups != Groups || commit.Slots != layout.Slots {
		return nil, fmt.Errorf("%w: epoch %d was written with version %d, %d key groups and %d slots; this is version %d with %d and %d, and the definition is the same: %t",
			ErrCheckpoint, last, commit.Version, commit.Groups, commit.Slots, manifestVersion, Groups, layout.Slots, commit.Definition == runner.definition)
	}
	if err := executor.restore(ctx, checkpoints, commit.State); err != nil {
		return nil, err
	}
	runner.epoch = last
	for name, offset := range commit.Offsets {
		runner.offsets[name] = offset
	}
	return runner, nil
}

// definitionOf returns a digest of what decides the contents of the tables.
func definitionOf(program *plan.Program) string {
	digest := sha256.New()
	for _, info := range program.Tables() {
		fmt.Fprintf(digest, "%s %s\n", info.Name, info.Fingerprint)
	}
	return hex.EncodeToString(digest.Sum(nil))
}

// Epoch returns the last committed epoch, 0 before the first.
func (runner *Runner) Epoch() uint64 { return runner.epoch }

// Assign changes which partition runs which slots, from the next epoch on.
func (runner *Runner) Assign(layout Layout) error { return runner.executor.Assign(layout) }

// RunEpoch runs one epoch: the one that was planned and not committed, if
// there is one, or else the new data of the sources. It returns nil and no
// error when there is neither. After an error the runner is broken, and the
// pipeline must be opened again.
func (runner *Runner) RunEpoch(ctx context.Context) (*Result, error) {
	if runner.failed != nil {
		return nil, fmt.Errorf("%w: %w", ErrBroken, runner.failed)
	}
	result, err := runner.runEpoch(ctx)
	if err != nil {
		runner.failed = err
		return nil, err
	}
	return result, nil
}

func (runner *Runner) runEpoch(ctx context.Context) (*Result, error) {
	group := storage.NewSyncGroup()
	ctx = group.Ordered(ctx)
	began := time.Now()
	planned, found, err := runner.plan(ctx)
	if err != nil || !found {
		return nil, err
	}
	batches := map[string]plan.Batch{}
	commit := commitRecord{Version: manifestVersion, Epoch: planned.Epoch, Definition: runner.definition,
		Groups: Groups, Slots: runner.executor.layout.Slots, Offsets: map[string][]byte{}}
	for _, source := range runner.executor.slots[0].Sources() {
		span, ok := planned.Sources[source.Name()]
		if !ok {
			return nil, fmt.Errorf("partitionexec: the plan of epoch %d lacks source %s", planned.Epoch, source.Name())
		}
		commit.Offsets[source.Name()] = span.Upto
		if bytes.Equal(span.From, span.Upto) {
			continue
		}
		read, err := source.Read(ctx, span.From, span.Upto)
		if err != nil {
			return nil, err
		}
		batch, ok := read.(dataflow.RowBatch)
		if !ok {
			return nil, fmt.Errorf("partitionexec: source %s gave %T, want rows", source.Name(), read)
		}
		batches[source.Name()] = batch
	}
	reading := time.Since(began)
	result, err := runner.executor.Step(ctx, batches)
	if err != nil {
		return nil, err
	}
	result.Read = reading
	began = time.Now()
	for _, delta := range result.Deltas {
		if _, _, err := runner.writers[delta.Table].CommitRows(ctx, planned.Epoch, delta.Schema, delta.Rows); err != nil {
			return nil, err
		}
	}
	result.Tables = time.Since(began)
	began = time.Now()
	if commit.State, err = runner.executor.save(ctx, runner.checkpoints, planned.Epoch); err != nil {
		return nil, err
	}
	if !storage.JoinsSyncGroups(runner.checkpoints) {
		// The commit record is not ordered after the writes of the group.
		if err := group.Flush(ctx); err != nil {
			return nil, err
		}
	}
	if _, err := runner.claim(ctx, recordKey(commitsDir, planned.Epoch), commit); err != nil {
		return nil, err
	}
	if err := group.Flush(ctx); err != nil {
		return nil, err
	}
	result.State = time.Since(began)
	runner.epoch, runner.offsets = planned.Epoch, commit.Offsets
	return result, nil
}

// plan returns what the next epoch reads. The stored plan of an epoch that
// did not commit comes first, so that its replay reads the same.
func (runner *Runner) plan(ctx context.Context) (offsetRecord, bool, error) {
	key := recordKey(offsetsDir, runner.epoch+1)
	var stored offsetRecord
	err := runner.read(ctx, key, &stored)
	if err == nil {
		return stored, true, nil
	}
	if !errors.Is(err, storage.ErrNotExist) {
		return offsetRecord{}, false, err
	}
	next := offsetRecord{Epoch: runner.epoch + 1, Sources: map[string]offsetRange{}}
	found := false
	for _, source := range runner.executor.slots[0].Sources() {
		from := runner.offsets[source.Name()]
		upto, err := source.Latest(ctx, from)
		if err != nil {
			return offsetRecord{}, false, err
		}
		found = found || !bytes.Equal(from, upto)
		next.Sources[source.Name()] = offsetRange{From: from, Upto: upto}
	}
	if !found {
		return offsetRecord{}, false, nil
	}
	created, err := runner.claim(ctx, key, next)
	if err != nil {
		return offsetRecord{}, false, err
	}
	if !created { // another attempt planned it first, and its plan counts
		next = offsetRecord{}
		if err := runner.read(ctx, key, &next); err != nil {
			return offsetRecord{}, false, err
		}
	}
	return next, true, nil
}

func recordKey(dir string, epoch uint64) string { return fmt.Sprintf("%s%020d.json", dir, epoch) }

// lastCommit returns the last epoch with a commit record.
func (runner *Runner) lastCommit(ctx context.Context) (epoch uint64, found bool, err error) {
	for info, err := range runner.checkpoints.List(ctx, commitsDir) {
		if err != nil {
			return 0, false, err
		}
		name := strings.TrimSuffix(strings.TrimPrefix(info.Key, commitsDir), ".json")
		number, err := strconv.ParseUint(name, 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("partitionexec: unknown commit record %q", info.Key)
		}
		epoch, found = max(epoch, number), true
	}
	return epoch, found, nil
}

func (runner *Runner) read(ctx context.Context, key string, into any) error {
	content, err := readObject(ctx, runner.checkpoints, key)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(content, into); err != nil {
		return fmt.Errorf("partitionexec: %s: %w", key, err)
	}
	return nil
}

// claim stores a record under a key that has none. created is false when the
// key was taken.
func (runner *Runner) claim(ctx context.Context, key string, record any) (created bool, err error) {
	content, err := json.Marshal(record)
	if err != nil {
		return false, err
	}
	err = runner.checkpoints.PutIfAbsent(ctx, key, bytes.NewReader(content))
	if errors.Is(err, storage.ErrExists) {
		return false, nil
	}
	return err == nil, err
}
