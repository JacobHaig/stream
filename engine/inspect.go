package engine

import (
	"context"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

// Checkpoint describes the checkpoints of one pipeline, as ReadCheckpoint
// reads them without running the pipeline.
type Checkpoint struct {
	// Epoch is the last committed epoch, 0 when none.
	Epoch uint64
	// Committed is when Epoch was committed, and DurationMS how long it
	// took. Cause is "recompute" for a recompute by difference.
	Committed  time.Time
	DurationMS int64
	Cause      string
	// Ends are the end offsets of every source at Epoch: what the
	// pipeline has read. A source's offset is opaque, as Source.Latest
	// returned it.
	Ends map[string][]byte
	// Pending is set when an epoch after Epoch was planned (its offsets
	// are written) but not committed: it is in flight, or it was
	// interrupted and the next run replays it first. PendingEpoch is its
	// number, and PendingRecompute says it is a recompute by difference.
	Pending          bool
	PendingEpoch     uint64
	PendingRecompute bool
	// RefreshPending is set when a full refresh was started and not
	// finished; the next run finishes it.
	RefreshPending bool
	// StateBytes is the size of the operator state at Epoch: the files
	// that rebuild it (a full snapshot per node, plus deltas). Nodes has
	// the size of each stateful node.
	StateBytes int64
	Nodes      []NodeState
}

// NodeState is the saved state of one stateful node.
type NodeState struct {
	ID    int
	Label string
	// Table is the table whose computation the node is part of.
	Table string
	// Bytes is the size of its files: Files files, the first one a full
	// snapshot and the others deltas.
	Bytes int64
	Files int
}

// ReadCheckpoint reads the checkpoints of a pipeline under the checkpoint
// location url (the engine's Checkpoints). A pipeline with no checkpoints
// gives a zero Checkpoint and no error. It reads only; it is safe while the
// pipeline runs, and then gives the state as of some recent epoch. It opens
// url with the opener of ctx: for an engine with Opener, pass
// storage.WithOpener(ctx, o).
func ReadCheckpoint(ctx context.Context, url, pipeline string) (Checkpoint, error) {
	var cp Checkpoint
	c, err := openCheckpoints(ctx, url, pipeline)
	if err != nil {
		return cp, err
	}
	if _, ok, err := c.readMarker(ctx); err != nil {
		return cp, err
	} else if ok {
		cp.RefreshPending = true
	}
	epoch, found, err := c.latestCommit(ctx)
	if err != nil {
		return cp, err
	}
	if found {
		cp.Epoch = epoch
		rec, err := c.readCommit(ctx, epoch)
		if err != nil {
			return cp, fmt.Errorf("engine: pipeline %s: %w", pipeline, err)
		}
		cp.Committed, cp.DurationMS, cp.Cause = rec.Time, rec.DurationMS, rec.Cause
		off, ok, err := c.readOffsets(ctx, epoch)
		if err != nil {
			return cp, fmt.Errorf("engine: pipeline %s: %w", pipeline, err)
		}
		if ok {
			cp.Ends = off.ends()
		}
		m, ok, err := c.readManifest(ctx, epoch)
		if err != nil {
			return cp, fmt.Errorf("engine: pipeline %s: %w", pipeline, err)
		}
		if ok {
			for _, nm := range m.Nodes {
				full, deltas := nm.size()
				ns := NodeState{ID: nm.ID, Label: nm.Label, Table: nm.Table, Bytes: int64(full + deltas), Files: len(nm.Files)}
				cp.Nodes = append(cp.Nodes, ns)
				cp.StateBytes += ns.Bytes
			}
		} else if data, err := c.read(ctx, epochKey(stateDir, epoch, ".gob")); err == nil {
			cp.StateBytes = int64(len(data)) // written before state manifests
		}
	}
	base, err := c.base(ctx) // epochs continue after a full refresh's base
	if err != nil {
		return cp, err
	}
	next, ok, err := c.readOffsets(ctx, max(cp.Epoch, base)+1)
	if err != nil {
		return cp, fmt.Errorf("engine: pipeline %s: %w", pipeline, err)
	}
	if ok {
		cp.Pending, cp.PendingEpoch, cp.PendingRecompute = true, next.Epoch, next.Recompute != nil
	}
	return cp, nil
}

func openCheckpoints(ctx context.Context, url, pipeline string) (checkpoints, error) {
	root, err := storage.OpenReadOnly(ctx, url)
	if err != nil {
		return checkpoints{}, err
	}
	bucket, err := storage.Sub(root, pipeline)
	if err != nil {
		return checkpoints{}, err
	}
	return checkpoints{bucket}, nil
}

// PlanChange compares a compiled pipeline with its latest commit under the
// checkpoint location url. It reads through the opener of ctx without running
// the pipeline. Results follow the program's table order, then removed tables
// in name order. A breaking change is a DecisionBreaking result, not an error.
func PlanChange(ctx context.Context, url, pipeline string, prog *plan.Program) ([]TableChange, error) {
	if prog == nil {
		return nil, fmt.Errorf("engine: pipeline %s: missing compiled program", pipeline)
	}
	stored, found, err := storedTables(ctx, url, pipeline)
	if err != nil {
		return nil, err
	}
	// The only error from decide summarizes the breaking changes for Run.
	changes, _, _ := decide(&program{tables: prog.Tables()}, stored, found)
	return changes, nil
}

// PlanRoundTrip plans a run under another definition and the return to the
// pipeline's own: there is the program of the run, back the program of the
// update after it. forward is what PlanChange says of there; backward is
// what the update after the run will decide, given the tables as the run
// leaves them. A table the run widens is narrowed on the way back, which
// is breaking, so a caller can refuse such a run before it starts.
//
// The tables as the run leaves them are an estimate: each takes the
// definition and compiled schema of there, except that a table the run does
// not change keeps its stored schema. A table that grows columns while the
// run reads its input can end wider than estimated.
func PlanRoundTrip(ctx context.Context, url, pipeline string, there, back *plan.Program) (forward, backward []TableChange, err error) {
	if there == nil || back == nil {
		return nil, nil, fmt.Errorf("engine: pipeline %s: missing compiled program", pipeline)
	}
	stored, found, err := storedTables(ctx, url, pipeline)
	if err != nil {
		return nil, nil, err
	}
	forward, _, _ = decide(&program{tables: there.Tables()}, stored, found)
	unchanged := map[string]bool{}
	for _, change := range forward {
		unchanged[change.Table] = change.Decision == DecisionUnchanged
	}
	after := map[string]tableMeta{}
	for _, table := range there.Tables() {
		meta := tableMeta{Fingerprint: table.Fingerprint, Definition: table.Definition, Schema: table.Schema, Shape: table.Shape}
		if previous, ok := stored[table.Name]; ok && unchanged[table.Name] && previous.Schema != nil {
			meta.Schema = previous.Schema
		}
		after[table.Name] = meta
	}
	backward, _, _ = decide(&program{tables: back.Tables()}, after, true)
	return forward, backward, nil
}

// storedTables returns the table metadata of the pipeline's latest commit,
// and whether it has one.
func storedTables(ctx context.Context, url, pipeline string) (map[string]tableMeta, bool, error) {
	log, err := openCheckpoints(ctx, url, pipeline)
	if err != nil {
		return nil, false, err
	}
	epoch, found, err := log.latestCommit(ctx)
	if err != nil || !found {
		return nil, false, err
	}
	commit, err := log.readCommit(ctx, epoch)
	if err != nil {
		return nil, false, fmt.Errorf("engine: pipeline %s: %w", pipeline, err)
	}
	return commit.dynamicTables(), true, nil
}
