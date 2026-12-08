package typedtest

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"

	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// Source is an in-memory, replayable typed.Source. Each Push adds one entry
// to its log; an offset is the number of entries read. A harness Step reads
// every entry pushed since the previous Step, so one Push per Step gives one
// batch per epoch. Several harnesses (or engines) can read the same Source
// independently. It is safe for concurrent use.
type Source[T any] struct {
	name     string
	retracts bool

	mu      sync.Mutex
	entries []zset.Batch[T]
}

var _ typed.Source[int] = (*Source[int])(nil)

// NewSource returns an empty, append-only source.
func NewSource[T any](name string) *Source[T] {
	return &Source[T]{name: name}
}

// AllowRetractions marks the source as one whose batches can contain
// negative weights (see typed.AppendOnlySource), so that Build lets it feed
// only materialized views. It returns s.
func (s *Source[T]) AllowRetractions() *Source[T] {
	s.retracts = true
	return s
}

// AppendOnly implements typed.AppendOnlySource.
func (s *Source[T]) AppendOnly() bool { return !s.retracts }

// Push appends a batch to the log. The batch is copied. Pushing negative
// weights into an append-only source is allowed: it is how tests check the
// run-time append-only rule.
func (s *Source[T]) Push(b zset.Batch[T]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, slices.Clone(b))
}

// Insert pushes a batch that adds each row once.
func (s *Source[T]) Insert(rows ...T) { s.Push(zset.Insert(rows...)) }

// Delete pushes a batch that removes each row once.
func (s *Source[T]) Delete(rows ...T) { s.Push(zset.Delete(rows...)) }

// Len returns the number of entries pushed so far.
func (s *Source[T]) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

// Name implements typed.Source.
func (s *Source[T]) Name() string { return s.name }

// Latest implements typed.Source: everything pushed so far.
func (s *Source[T]) Latest(_ context.Context, from typed.Offset) (typed.Offset, error) {
	n, err := decodeOffset(from)
	if err != nil {
		return nil, err
	}
	if l := uint64(s.Len()); l > n {
		return encodeOffset(l), nil
	}
	return from, nil
}

// Read implements typed.Source: the entries in (from, to], concatenated.
func (s *Source[T]) Read(_ context.Context, from, to typed.Offset) (zset.Batch[T], error) {
	lo, err := decodeOffset(from)
	if err != nil {
		return nil, err
	}
	hi, err := decodeOffset(to)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if lo > hi || hi > uint64(len(s.entries)) {
		return nil, fmt.Errorf("typedtest: source %s: bad range (%d, %d] of %d entries", s.name, lo, hi, len(s.entries))
	}
	return zset.Concat(s.entries[lo:hi]...), nil
}

func encodeOffset(n uint64) typed.Offset { return binary.BigEndian.AppendUint64(nil, n) }

func decodeOffset(o typed.Offset) (uint64, error) {
	switch len(o) {
	case 0:
		return 0, nil
	case 8:
		return binary.BigEndian.Uint64(o), nil
	}
	return 0, fmt.Errorf("typedtest: bad offset %x", []byte(o))
}

// Sink is an in-memory typed.Sink that records every committed epoch. Use
// it with typed.ExportTo. It is safe for concurrent use.
type Sink[T comparable] struct {
	name string

	mu      sync.Mutex
	epochs  []uint64
	commits map[uint64]zset.Batch[T]
}

var (
	_ typed.Sink[int]      = (*Sink[int])(nil)
	_ typed.ResettableSink = (*Sink[int])(nil)
)

// NewSink returns an empty sink.
func NewSink[T comparable](name string) *Sink[T] {
	return &Sink[T]{name: name, commits: map[uint64]zset.Batch[T]{}}
}

// Name implements typed.Sink.
func (s *Sink[T]) Name() string { return s.name }

// Commit implements typed.Sink. Committing an epoch twice is a no-op.
func (s *Sink[T]) Commit(_ context.Context, epoch uint64, delta zset.Batch[T]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.commits[epoch]; ok {
		return nil
	}
	s.epochs = append(s.epochs, epoch)
	s.commits[epoch] = slices.Clone(delta)
	return nil
}

// Reset implements typed.ResettableSink: it forgets every commit.
func (s *Sink[T]) Reset(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.epochs = nil
	s.commits = map[uint64]zset.Batch[T]{}
	return nil
}

// Epochs returns the committed epochs in commit order.
func (s *Sink[T]) Epochs() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.epochs)
}

// Delta returns the delta committed for epoch.
func (s *Sink[T]) Delta(epoch uint64) zset.Batch[T] {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commits[epoch]
}

// Contents returns the sum of all committed deltas.
func (s *Sink[T]) Contents() map[T]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := map[T]int64{}
	for _, e := range s.epochs {
		zset.Integrate(m, s.commits[e])
	}
	return m
}
