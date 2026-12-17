package dataflow

import (
	"bufio"
	"context"
	"encoding/gob"
	"fmt"
	"io"

	"github.com/uhstray-io/stream/zset"
)

// NodeID identifies a node inside one Graph. IDs are dense: the n-th node
// added to a graph has ID n, starting at 0.
type NodeID int

// Kind is the role of a node in the graph.
type Kind int

// The node kinds.
const (
	// KindSource is a node that implements Source. Its output is the batch
	// that the engine read from the source for this epoch.
	KindSource Kind = iota + 1
	// KindOperator is a node that transforms its input batches.
	KindOperator
	// KindTable is a node that implements Table: a stored dataset.
	KindTable
)

// String returns "source", "operator" or "table".
func (k Kind) String() string {
	switch k {
	case KindSource:
		return "source"
	case KindOperator:
		return "operator"
	case KindTable:
		return "table"
	}
	return fmt.Sprintf("Kind(%d)", int(k))
}

// Node is one step of the erased graph.
type Node interface {
	// ID is the node's position in its graph.
	ID() NodeID
	// Kind tells whether the node is a source, an operator or a table.
	Kind() Kind
	// Label is a short human-readable description, such as "join" or
	// "table orders". It is used in errors, event logs and snapshots.
	Label() string
	// Inputs lists the nodes whose outputs this node reads, in the order
	// that Step receives them. A source node has no inputs.
	Inputs() []NodeID
	// Step processes one epoch. inputs[i] is the output of Inputs()[i], a
	// zset.Batch[X] boxed in `any` (nil means an empty batch). For a source
	// node, inputs has one element: the batch read from the source. The
	// result is a zset.Batch[Y] boxed in `any`.
	Step(ctx context.Context, inputs []any) (any, error)
	// Stateful reports whether the node keeps state between epochs.
	Stateful() bool
	// Snapshot writes the node's state: in the binary state format when
	// its state is over row.Row (see state.go), else with encoding/gob.
	// Stateless nodes write nothing.
	Snapshot(w io.Writer) error
	// Restore replaces the node's state with one written by Snapshot, in
	// either format.
	Restore(r io.Reader) error
}

// nodeBase holds the fields that every node has.
type nodeBase struct {
	id     NodeID
	label  string
	inputs []NodeID
}

// ID implements Node.
func (b *nodeBase) ID() NodeID { return b.id }

// Label implements Node.
func (b *nodeBase) Label() string { return b.label }

// Inputs implements Node.
func (b *nodeBase) Inputs() []NodeID { return b.inputs }

// Kind implements Node; source and table nodes override it.
func (b *nodeBase) Kind() Kind { return KindOperator }

func (b *nodeBase) setID(id NodeID) { b.id = id }
func (b *nodeBase) base() *nodeBase { return b }

func newBase(label string, in ...NodeID) nodeBase {
	return nodeBase{id: -1, label: label, inputs: in}
}

// stateless gives a node no-op Snapshot and Restore methods.
type stateless struct{}

// Stateful implements Node: false.
func (stateless) Stateful() bool { return false }

// Snapshot implements Node: it writes nothing.
func (stateless) Snapshot(io.Writer) error { return nil }

// Restore implements Node: it reads nothing.
func (stateless) Restore(io.Reader) error { return nil }

// batchOf unboxes an input batch. A nil input is an empty batch.
func batchOf[T any](v any) (zset.Batch[T], error) {
	switch b := v.(type) {
	case nil:
		return nil, nil
	case zset.Batch[T]:
		return b, nil
	}
	var want zset.Batch[T]
	return nil, fmt.Errorf("dataflow: input is %T, want %T", v, want)
}

// encodeState writes v with encoding/gob.
func encodeState(w io.Writer, v any) error {
	if err := gob.NewEncoder(w).Encode(v); err != nil {
		return fmt.Errorf("dataflow: encode state: %w", err)
	}
	return nil
}

// decodeState reads a value written by encodeState into v. Bytes that carry
// the mark of another format give ErrStateFormat.
func decodeState(r io.Reader, v any) error {
	buffered := bufio.NewReader(r)
	if first, err := buffered.Peek(1); err == nil && unknownMark(first[0]) {
		return fmt.Errorf("dataflow: %w: it starts with byte %#x", ErrStateFormat, first[0])
	}
	if err := gob.NewDecoder(buffered).Decode(v); err != nil {
		return fmt.Errorf("dataflow: decode state: %w", err)
	}
	return nil
}
