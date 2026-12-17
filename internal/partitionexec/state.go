package partitionexec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/storage"
)

// State is saved as the engine saves it (engine/state.go), with a slot added
// to the name of each file: a full snapshot of one operator of one slot, then
// the changes of later epochs. Only what changed is written, and a manifest
// in the commit record lists the files. So the files are named by (epoch,
// node, slot), and who ran a slot is not recorded anywhere.

const (
	stateDir = "state/"
	// maxDeltas is how many changes may follow a full snapshot.
	maxDeltas = 32
	// minFullForDeltas is how large the changes may be together when the
	// full snapshot is smaller than that.
	minFullForDeltas = 64 << 10
)

// piece is one file of a chain.
type piece struct {
	Epoch uint64 `json:"epoch"` // the epoch that wrote it
	Size  int    `json:"size"`
	Delta bool   `json:"delta,omitempty"`
}

// chain is the files of one node of one slot: a full snapshot, then changes.
type chain []piece

// nodeState is the state of one node of one slot in a manifest. A node that
// has had no rows has none.
type nodeState struct {
	Node  int    `json:"node"`
	Slot  int    `json:"slot"`
	Label string `json:"label"`
	Files chain  `json:"files"`
}

func stateKey(epoch uint64, node dataflow.NodeID, slot int, delta bool) string {
	kind := "full"
	if delta {
		kind = "delta"
	}
	return fmt.Sprintf("%s%020d-n%d-s%d.%s", stateDir, epoch, int(node), slot, kind)
}

// takesDelta reports whether a chain may grow by a change of that size.
func (files chain) takesDelta(size int) bool {
	if len(files) == 0 || len(files) > maxDeltas {
		return false
	}
	for _, file := range files[1:] {
		size += file.Size
	}
	return size <= max(files[0].Size, minFullForDeltas)
}

// save writes the state that changed since the last save and returns the
// manifest of all of it. Every partition writes its own slots. The files are
// deferred writes: nothing reads them before the commit record names them.
func (executor *Executor) save(ctx context.Context, bucket storage.Bucket, epoch uint64) ([]nodeState, error) {
	if executor.failed != nil {
		return nil, fmt.Errorf("%w: %w", ErrBroken, executor.failed)
	}
	failed := make([]error, len(executor.layout.Owners))
	var group sync.WaitGroup
	for partition, owned := range executor.layout.Owners {
		group.Go(func() {
			for _, slot := range owned {
				if err := executor.saveSlot(storage.Defer(ctx), bucket, epoch, slot); err != nil {
					failed[partition] = err
					return
				}
			}
		})
	}
	group.Wait()
	if err := errors.Join(failed...); err != nil {
		executor.failed = err // some changes are written and forgotten
		return nil, err
	}
	var manifest []nodeState
	for _, next := range executor.steps {
		for slot := range executor.slots {
			if files := executor.chains[slot][next.node]; len(files) > 0 {
				manifest = append(manifest, nodeState{Node: int(next.node), Slot: slot, Label: next.label, Files: files})
			}
		}
	}
	return manifest, nil
}

func (executor *Executor) saveSlot(ctx context.Context, bucket storage.Bucket, epoch uint64, slot int) error {
	graph := executor.slots[slot]
	for _, next := range executor.steps {
		if !executor.changed[slot][next.node] {
			continue
		}
		files := executor.chains[slot][next.node]
		var content bytes.Buffer
		delta := false
		if len(files) > 0 && len(files) <= maxDeltas && graph.CanDelta(next.node) {
			if err := graph.SnapshotNode(next.node, &content, true); err != nil {
				return err
			}
			delta = files.takesDelta(content.Len())
		}
		if !delta {
			content.Reset()
			if err := graph.SnapshotNode(next.node, &content, false); err != nil {
				return err
			}
			files = nil
		}
		size := content.Len()
		if err := bucket.Put(ctx, stateKey(epoch, next.node, slot, delta), &content); err != nil {
			return fmt.Errorf("write the state of %s in slot %d: %w", next.label, slot, err)
		}
		executor.chains[slot][next.node] = append(slices.Clone(files), piece{Epoch: epoch, Size: size, Delta: delta})
		graph.Snapshotted(next.node)
		executor.changed[slot][next.node] = false
	}
	return nil
}

// restore loads the state a manifest names into a new executor.
func (executor *Executor) restore(ctx context.Context, bucket storage.Bucket, manifest []nodeState) error {
	bySlot := make([][]nodeState, len(executor.slots))
	for _, saved := range manifest {
		if saved.Slot < 0 || saved.Slot >= len(bySlot) || saved.Node < 0 || saved.Node >= len(executor.steps) {
			return fmt.Errorf("partitionexec: the checkpoint has state of node %d in slot %d, which the pipeline does not have", saved.Node, saved.Slot)
		}
		bySlot[saved.Slot] = append(bySlot[saved.Slot], saved)
	}
	failed := make([]error, len(executor.layout.Owners))
	var group sync.WaitGroup
	for partition, owned := range executor.layout.Owners {
		group.Go(func() {
			for _, slot := range owned {
				for _, saved := range bySlot[slot] {
					if err := executor.restoreNode(ctx, bucket, saved); err != nil {
						failed[partition] = err
						return
					}
				}
			}
		})
	}
	group.Wait()
	return errors.Join(failed...)
}

func (executor *Executor) restoreNode(ctx context.Context, bucket storage.Bucket, saved nodeState) error {
	node := dataflow.NodeID(saved.Node)
	contents := make([][]byte, len(saved.Files))
	for index, file := range saved.Files {
		if file.Delta != (index > 0) {
			return fmt.Errorf("partitionexec: the state of %s in slot %d does not start with a full snapshot", saved.Label, saved.Slot)
		}
		content, err := readObject(ctx, bucket, stateKey(file.Epoch, node, saved.Slot, file.Delta))
		if err != nil {
			return fmt.Errorf("read the state of %s in slot %d: %w", saved.Label, saved.Slot, err)
		}
		if len(content) != file.Size {
			return fmt.Errorf("partitionexec: the state of %s in slot %d is %d bytes, want %d", saved.Label, saved.Slot, len(content), file.Size)
		}
		contents[index] = content
	}
	if len(contents) == 0 {
		return nil
	}
	if err := executor.slots[saved.Slot].RestoreNode(node, saved.Label, contents[0], contents[1:]...); err != nil {
		return fmt.Errorf("slot %d: %w", saved.Slot, err)
	}
	executor.chains[saved.Slot][node] = saved.Files
	return nil
}

func readObject(ctx context.Context, bucket storage.Bucket, key string) ([]byte, error) {
	reader, err := bucket.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return io.ReadAll(reader)
}
