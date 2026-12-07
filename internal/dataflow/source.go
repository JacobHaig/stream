package dataflow

import (
	"context"
	"fmt"

	"github.com/uhstray-io/stream/zset"
)

// SourceNode is the node of a typed source. It implements Source.
type SourceNode[T any] struct {
	nodeBase
	stateless
	name   string
	origin any
	latest func(ctx context.Context, from []byte) ([]byte, error)
	read   func(ctx context.Context, from, to []byte) (zset.Batch[T], error)
}

// NewSource returns a source node. latest and read are the source's Latest
// and Read methods with offsets as plain bytes.
func NewSource[T any](
	name string,
	latest func(ctx context.Context, from []byte) ([]byte, error),
	read func(ctx context.Context, from, to []byte) (zset.Batch[T], error),
) *SourceNode[T] {
	return &SourceNode[T]{nodeBase: newBase("source " + name), name: name, latest: latest, read: read}
}

// WithOrigin records the typed source value (the stream.Source[T] given to
// Pipeline.Read) and returns n.
func (n *SourceNode[T]) WithOrigin(src any) *SourceNode[T] {
	n.origin = src
	return n
}

// Origin implements Source.
func (n *SourceNode[T]) Origin() any { return n.origin }

// Kind returns KindSource.
func (n *SourceNode[T]) Kind() Kind { return KindSource }

// Name returns the source name.
func (n *SourceNode[T]) Name() string { return n.name }

// Latest calls the source's Latest method.
func (n *SourceNode[T]) Latest(ctx context.Context, from []byte) ([]byte, error) {
	to, err := n.latest(ctx, from)
	if err != nil {
		return nil, fmt.Errorf("source %s: latest: %w", n.name, err)
	}
	return to, nil
}

// Read calls the source's Read method and boxes the batch.
func (n *SourceNode[T]) Read(ctx context.Context, from, to []byte) (any, error) {
	b, err := n.read(ctx, from, to)
	if err != nil {
		return nil, fmt.Errorf("source %s: read: %w", n.name, err)
	}
	return b, nil
}

// Step returns the batch read for this epoch (inputs[0]).
func (n *SourceNode[T]) Step(_ context.Context, inputs []any) (any, error) {
	if len(inputs) == 0 {
		return zset.Batch[T](nil), nil
	}
	b, err := batchOf[T](inputs[0])
	return b, err
}
