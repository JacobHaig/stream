package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/membudget"
	"github.com/uhstray-io/stream/internal/nodemem"
)

// One memory limit for all of an engine's pipelines.
//
// The limit is shared by the two things that grow with the data: the keyed
// state of the operators, held for as long as a pipeline lives, and the
// rows of an epoch, held while it runs. Package membudget divides it and
// adds up what is held; this file says when an epoch asks and what it asks
// for.
//
//	ask -> plan -> read -> graph -> commit -> give back
//
// A pipeline gives back between any two epochs, and before it waits to try
// a failed one again, so a pipeline that keeps failing holds nobody up. It
// asks before it plans, because planning a file source decodes the files.
//
// The order of what a pipeline waits for is always its turn, its slot
// (MaxConcurrentPipelines), then memory. Nothing that holds memory waits
// for either of the others, nor for another pipeline.
//
// None of this is written down. A limit changes how many pieces a file is
// read in and when an epoch starts, and no checkpoint names either, so an
// engine may start with another limit than the one before it.

// MemoryLimit sets how many bytes of memory the pipelines of the engine may
// hold together, for the keyed state of their operators and the rows of
// their running epochs. 0, the default, is no limit: every source then
// reads as if the machine were its own.
//
// Each pipeline gets a share for its state and each epoch a share for its
// rows. The shares depend on the limit, the number of pipelines and
// MaxConcurrentPipelines only, so the output does not depend on what else
// is running. A file that does not fit its share is read in pieces, as with
// files.MemoryBound, and is still one epoch. An epoch there is no room for
// waits its turn, first come, first served. One epoch can always run.
//
// Operator state is in Go maps unless StateOnDisk is given. Maps have no
// bound: the engine measures them, says so in its log when a pipeline is
// over its share, and runs fewer epochs at a time to make room.
//
// It is a target for what the engine holds and not a limit on the process.
// The collector lets the heap grow past what is held, so give the process a
// GOMEMLIMIT as well, above this limit. docs/ARCHITECTURE.md lists what can
// exceed the limit.
//
// The shares change with the number of pipelines. Where the pieces of a
// file matter, which is for damaged input that is skipped by the piece
// (files.SkipBad), keep both as they were for a replay.
//
// A limit too small for the engine's pipelines is an error when it starts.
func MemoryLimit(bytes int64) Option { return func(cfg *config) { cfg.memoryLimit = bytes } }

// StateOnDisk makes the joins keep their state in sorted files under
// scratch, a local directory, instead of in Go maps, so that it may be many
// times larger than memory. It needs a MemoryLimit: each pipeline's joins
// keep within the pipeline's share of it. The other operators stay in memory.
//
// Reading a key then costs a read of the disk where a map costs none. It is
// for state that is many times the memory: a join whose state almost fits
// runs several times slower for little.
//
// Two things change when it is turned on:
//
//   - The order of the rows within one key changes, from the order they
//     arrived in to the order of their encodings. The Z-set is the same, so
//     every table holds the same rows and every query over it gives the same
//     answer; what can differ is the order of the changes inside one emitted
//     delta, and so the byte layout of the data files that delta writes.
//   - A checkpoint written without it is converted on the first restore: the
//     whole state is read once and written to the files. A checkpoint
//     written with it cannot be restored without it, because that state is
//     as large as the disk it is on; the engine says so rather than trying
//     and running out of memory.
//
// The scratch directory holds the state of the running pipelines. It is not
// a checkpoint location, and a pipeline cannot be restored from a
// checkpoint without it.
//
// A share that a pipeline's joins cannot be divided into is an error at its
// start, not a silent fallback.
func StateOnDisk(scratch string) Option { return func(cfg *config) { cfg.stateScratch = scratch } }

// MemoryUsage is what an engine with a MemoryLimit holds.
type MemoryUsage struct {
	Limit int64
	// State and Epochs are what is held now: by the keyed state of the
	// pipelines, as far as it can be measured, and set aside for the
	// running epochs, for their rows and the state they may add.
	State, Epochs int64
	// Running is how many epochs have their memory now, and Waiting how
	// many wait for it.
	Running, Waiting int
	// Peak is the most that was held at once. It is above Limit when state
	// outgrew its share or an epoch needs more than is left.
	Peak int64
	// Waits is how many epochs had to wait, and Waited for how long in all.
	Waits  int64
	Waited time.Duration
}

// MemoryUsage returns what the engine's pipelines hold of its MemoryLimit,
// in the current or the last run. ok is false for an engine without a limit
// or one that has not started.
func (e *Engine) MemoryUsage() (usage MemoryUsage, ok bool) {
	node := e.memory.Load()
	if node == nil {
		return MemoryUsage{}, false
	}
	return MemoryUsage(node.ledger.Usage()), true
}

// readParts is how many times its source bytes an epoch is reckoned to
// hold. The bytes and the rows decoded from them are about two; the rest is
// for what the operators and the tables make of the rows.
// docs/ARCHITECTURE.md has the measurement behind it.
const readParts = 8

// leastPiece is the least a source reads at once. Records have to fit a
// piece, so a pipeline with many sources asks for more memory before its
// pieces get smaller than this.
const leastPiece = 1 << 20

// nodeMemory is the memory limit of an engine that has started.
type nodeMemory struct {
	ledger  *membudget.Ledger
	shares  membudget.Shares
	scratch string // where state goes, empty to keep it in maps
}

// newMemory divides the engine's limit among its pipelines. It returns nil
// for an engine without a limit.
func (e *Engine) newMemory(pipelines int) (*nodeMemory, error) {
	limit, scratch := e.cfg.memoryLimit, e.cfg.stateScratch
	switch {
	case limit == 0 && scratch == "":
		e.memory.Store(nil)
		return nil, nil
	case limit == 0:
		return nil, errors.New("engine: StateOnDisk needs a MemoryLimit, which says how much of the state stays in memory")
	}
	shares, err := membudget.Divide(limit, pipelines, e.cfg.maxConcurrent)
	if err != nil {
		return nil, fmt.Errorf("engine: %w", err)
	}
	node := &nodeMemory{ledger: membudget.New(limit), shares: shares, scratch: scratch}
	e.memory.Store(node)
	return node, nil
}

// pipelineMemory is one pipeline's part of the engine's memory limit. It is
// nil without one, and every method then does nothing. It belongs to
// whoever runs the pipeline, like the runner it is in.
type pipelineMemory struct {
	node    *nodeMemory
	account *membudget.Account
	state   int64 // what the pipeline's state held when it was last measured
	over    bool  // the log says that it is over its share
}

func (node *nodeMemory) pipeline() *pipelineMemory {
	if node == nil {
		return nil
	}
	return &pipelineMemory{node: node, account: node.ledger.Account(node.shares.State)}
}

// need is how many bytes an epoch with that many sources holds, beside the
// room for the state to grow to its share, which every epoch is given. A
// recompute builds the state a second time, so it asks for the room of the
// state that is already there as well.
func (memory *pipelineMemory) need(sources int, recompute bool) int64 {
	if memory == nil {
		return 0
	}
	rows := max(memory.node.shares.Epoch, int64(sources)*readParts*leastPiece)
	if recompute {
		rows += memory.state
	}
	return rows
}

// admit waits until the pipeline may hold that many bytes for an epoch. It
// returns at once if it already may.
func (memory *pipelineMemory) admit(ctx context.Context, bytes int64) error {
	if memory == nil {
		return nil
	}
	_, err := memory.account.Admit(ctx, bytes)
	return err
}

// release gives back what the epoch holds.
func (memory *pipelineMemory) release() {
	if memory != nil {
		memory.account.Release()
	}
}

// sharing returns the context in which an epoch with that many sources
// plans and reads: each may hold its part of the epoch's share. The parts
// are the same whatever was admitted, so that the pieces of a file depend
// on the limit alone.
func (memory *pipelineMemory) sharing(ctx context.Context, sources int) context.Context {
	if memory == nil {
		return ctx
	}
	sources = max(sources, 1)
	return nodemem.WithShare(ctx, memory.need(sources, false)/int64(readParts*sources))
}

// merging is how many bytes of rows the tables of an epoch may hold
// together while what they staged is added up, 0 for what the node allows.
// The last piece is gone by then, so it is the epoch's share again, half of
// it for the merged rows on their way to a file.
func (memory *pipelineMemory) merging() int64 {
	if memory == nil {
		return 0
	}
	return memory.node.shares.Epoch / 2
}

// equip puts the state of a new graph on disk if the engine is to.
func (memory *pipelineMemory) equip(graph *dataflow.Graph, pipeline string) error {
	if memory == nil || memory.node.scratch == "" {
		return nil
	}
	return graph.UseSpine(filepath.Join(memory.node.scratch, sanitizePath(pipeline)), memory.node.shares.State)
}

// measureState counts what the state of the pipeline holds now. The state
// is there already, so nothing is refused; when it is over the pipeline's
// share, the log says so once, until it fits again.
//
// building is the graph of a running epoch, else nil. For a recompute it is
// a second graph beside the pipeline's own: the epoch has set aside the
// state of the old one, so the larger of the two is counted here.
func (run *runner) measureState(building *dataflow.Graph) {
	memory := run.memory
	if memory == nil {
		return
	}
	memory.state = 0
	if run.g != nil {
		memory.state = run.g.StateMemory()
	}
	if building != nil && building != run.g {
		memory.state = max(memory.state, building.StateMemory())
	}
	memory.account.SetState(memory.state)
	share := memory.node.shares.State
	if over := memory.state > share; over != memory.over {
		memory.over = over
		if over {
			run.log.Warn("engine: the operator state of a pipeline is over its share of the memory limit, so fewer epochs run at a time",
				"pipeline", run.def.name, "state", memory.state, "share", share, "limit", memory.node.ledger.Usage().Limit)
		}
	}
}

// epochNeed is what the next epoch asks for, as far as is known before it
// is planned. Planning may still find that a source widened a column, which
// makes it a recompute.
func (run *runner) epochNeed() int64 {
	return run.memory.need(len(run.g.Sources()), run.recompute != nil || (run.pending != nil && run.pending.Recompute != nil))
}

// sharing is pipelineMemory.sharing for the pipeline's graph.
func (run *runner) sharing(ctx context.Context) context.Context {
	if run.memory == nil {
		return ctx
	}
	return run.memory.sharing(ctx, len(run.g.Sources()))
}
