package dataflow

import (
	"fmt"
	"io"
)

// Incremental snapshots. Besides Snapshot and Restore of the whole graph, a
// graph can save and load its state one node at a time, and a node that
// implements deltaNode can save only the change of its state since it was
// last saved (a delta). A caller (the engine) then writes, per epoch, only
// the nodes whose state changed, most of them as deltas, so the cost of a
// snapshot follows the size of the epoch rather than the size of the state.
//
// The protocol: after an epoch, for each stateful node with Changed true,
// call SnapshotNode (delta when CanDelta and the caller keeps the node's
// earlier snapshots), store the result, and once all are stored call
// Snapshotted for each node written. To load, call RestoreNode with the
// node's last full snapshot and the deltas written after it, in order.

// deltaNode is implemented by stateful nodes that can write the change of
// their state since their last snapshot or restore.
type deltaNode interface {
	// snapshotDelta writes the change since the last snapshot or restore.
	snapshotDelta(w io.Writer) error
	// restoreDelta applies a change written by snapshotDelta to the
	// current state.
	restoreDelta(r io.Reader) error
	// clearDelta forgets the change: the state was saved.
	clearDelta()
}

// multiDeltaNode is implemented by delta nodes that apply a chain of
// deltas faster at once than one by one. The bytes are the node's to keep
// (see ownedBytes).
type multiDeltaNode interface {
	restoreDeltas(bs [][]byte) error
}

// deltaOf returns n as a deltaNode, looking through wrappers.
func deltaOf(n Node) (deltaNode, bool) {
	switch w := n.(type) {
	case *RowTable:
		n = w.inner
	case *RowNode:
		n = w.inner
	}
	d, ok := n.(deltaNode)
	if c, can := n.(interface{ canDelta() bool }); ok && can && !c.canDelta() {
		return nil, false
	}
	return d, ok
}

// Changed reports whether the state of node id may differ from its last
// snapshot or restore. A node of a new graph is changed; a node that
// stepped over empty inputs and produced nothing is not.
func (g *Graph) Changed(id NodeID) bool { return g.changed[id] }

// deltaCapable is implemented by a deltaNode that cannot always write a
// delta. A spine-backed operator is the case it exists for: its runs
// already are the change since the last checkpoint, so its snapshot is a
// small manifest and a delta on top of it would mean nothing.
type deltaCapable interface{ canDelta() bool }

// checkpointNode is implemented by nodes whose state is a set of files
// named by the epoch that wrote them. SnapshotNode makes those files
// durable before it writes the state that names them, so that a manifest
// in a commit record never names a file the disk does not hold.
type checkpointNode interface{ checkpointSpine(epoch uint64) error }

// CanDelta reports whether node id can write deltas (SnapshotNode with
// delta set).
func (g *Graph) CanDelta(id NodeID) bool {
	node := g.nodes[id]
	if capable, ok := node.(deltaCapable); ok && !capable.canDelta() {
		return false
	}
	_, ok := deltaOf(node)
	return ok
}

// SaveAt names the epoch the next full SnapshotNode writes for. A node
// whose state is a set of files names them by it, so that a file written
// for an epoch that never commits is told apart from the state the
// previous epoch left. Nodes whose state is a byte blob ignore it.
func (g *Graph) SaveAt(epoch uint64) { g.saveEpoch = epoch }

// SnapshotNode writes the state of node id to w: all of it, or with delta
// only its change since its last snapshot or restore (CanDelta must be
// true). It does not reset Changed; call Snapshotted once the snapshot is
// stored.
func (g *Graph) SnapshotNode(id NodeID, w io.Writer, delta bool) error {
	n := g.nodes[id]
	if !delta {
		if backed, ok := n.(checkpointNode); ok {
			if err := backed.checkpointSpine(g.saveEpoch); err != nil {
				return fmt.Errorf("dataflow: checkpoint %s: %w", n.Label(), err)
			}
		}
		if err := n.Snapshot(w); err != nil {
			return fmt.Errorf("dataflow: snapshot %s: %w", n.Label(), err)
		}
		return nil
	}
	d, ok := deltaOf(n)
	if !ok {
		return fmt.Errorf("dataflow: snapshot %s: the node cannot write deltas", n.Label())
	}
	if err := d.snapshotDelta(w); err != nil {
		return fmt.Errorf("dataflow: snapshot %s: %w", n.Label(), err)
	}
	return nil
}

// Snapshotted records that the state of node id was saved: Changed becomes
// false and the node starts recording its change afresh.
func (g *Graph) Snapshotted(id NodeID) {
	g.changed[id] = false
	if d, ok := deltaOf(g.nodes[id]); ok {
		d.clearDelta()
	}
}

// RestoreNode replaces the state of node id with a full snapshot followed by
// deltas, applied in order. label must be the label the node had when it
// was saved; a different one gives an error wrapping ErrSnapshotMismatch.
func (g *Graph) RestoreNode(id NodeID, label string, full []byte, deltas ...[]byte) error {
	if int(id) < 0 || int(id) >= len(g.nodes) {
		return fmt.Errorf("%w: unknown node %d (%s)", ErrSnapshotMismatch, id, label)
	}
	n := g.nodes[id]
	if n.Label() != label || !n.Stateful() {
		return fmt.Errorf("%w: node %d is %q, snapshot has %q", ErrSnapshotMismatch, id, n.Label(), label)
	}
	if err := n.Restore(&ownedBytes{b: full}); err != nil {
		return fmt.Errorf("dataflow: restore %s: %w", n.Label(), err)
	}
	if len(deltas) > 0 {
		d, ok := deltaOf(n)
		if !ok {
			return fmt.Errorf("%w: node %d (%s) cannot read deltas", ErrSnapshotMismatch, id, label)
		}
		if m, ok := d.(multiDeltaNode); ok {
			if err := m.restoreDeltas(deltas); err != nil {
				return fmt.Errorf("dataflow: restore %s: %w", n.Label(), err)
			}
		} else {
			for i, b := range deltas {
				if err := d.restoreDelta(&ownedBytes{b: b}); err != nil {
					return fmt.Errorf("dataflow: restore %s: delta %d: %w", n.Label(), i+1, err)
				}
			}
		}
		d.clearDelta()
	}
	g.changed[id] = false
	return nil
}

// stepped records that node n stepped: a stateful node whose inputs or
// output were not empty may have changed its state.
func (g *Graph) stepped(n Node, inputs []any, out any) {
	if !n.Stateful() || g.changed[n.ID()] {
		return
	}
	if nonEmpty(out) {
		g.changed[n.ID()] = true
		return
	}
	for _, in := range inputs {
		if nonEmpty(in) {
			g.changed[n.ID()] = true
			return
		}
	}
}

// nonEmpty reports whether a boxed batch may hold changes. A value whose
// size is unknown counts as not empty.
func nonEmpty(v any) bool {
	if v == nil {
		return false
	}
	if l, ok := v.(interface{ Len() int }); ok {
		return l.Len() > 0
	}
	return true
}
