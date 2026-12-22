package typed

import (
	"context"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/zset"
)

// Read attaches a source to the pipeline. The stream is not stored: use it
// in a table. Source names must be unique inside a pipeline.
func (p *Pipeline) Read[T comparable](src Source[T]) Stream[T] {
	if src == nil {
		p.errorf("Read: nil source")
		return newStream[T](p, nodeDef{build: func(*graphBuild) dataflow.Node {
			return dataflow.NewSource[T]("", nil, nil)
		}})
	}
	name := src.Name()
	if err := checkName(name); err != nil {
		p.errorf("source %q: %v", name, err)
	}
	if p.sources[name] {
		p.errorf("source %q: a source with this name is already read; read it once and reuse the stream", name)
	}
	p.sources[name] = true
	retracts := ""
	if a, ok := src.(AppendOnlySource); ok && !a.AppendOnly() {
		retracts = "source " + name + " can contain retractions"
	}
	latest := func(ctx context.Context, from []byte) ([]byte, error) {
		to, err := src.Latest(ctx, Offset(from))
		return []byte(to), err
	}
	read := func(ctx context.Context, from, upto []byte) (zset.Batch[T], error) {
		return src.Read(ctx, Offset(from), Offset(upto))
	}
	return newStream[T](p, nodeDef{
		build: func(*graphBuild) dataflow.Node {
			node := dataflow.NewSource(name, latest, read).WithOrigin(src)
			if chunked, ok := src.(ChunkedSource[T]); ok {
				node = node.WithChunks(
					func(ctx context.Context, from, upto []byte) (bool, error) {
						return chunked.ReadsInPieces(ctx, Offset(from), Offset(upto))
					},
					func(ctx context.Context, from, upto []byte, each func(zset.Batch[T]) error) error {
						return chunked.ReadChunked(ctx, Offset(from), Offset(upto), each)
					})
			}
			return node
		},
		retracts: retracts,
	})
}

// StreamingTable stores s, which must be append-only: each new row is
// appended once. The rule is checked by Build (s must not come from an
// operator that retracts, such as an aggregate or an outer join) and again
// at run time on every delta. Options: Expect, Location, ExportTo.
func (p *Pipeline) StreamingTable[T comparable](name string, s Stream[T], opts ...Option) Stream[T] {
	spec := parseTable[T, T](p, dataflow.StreamingTable, name, opts)
	owns(p, "streaming table "+name, s)
	if why := p.retracts(s.id); why != "" && s.p == p {
		p.errorf("streaming table %q: its input is not append-only (%s); use MaterializedView, or LookupJoin for a stream-static join", name, why)
	}
	in := s.id
	return p.table[T](name, spec.cfg.Location, nodeDef{build: func(*graphBuild) dataflow.Node {
		return dataflow.NewStreamingTable(spec.cfg, in, spec.expects)
	}})
}

// MaterializedView stores s and keeps it up to date incrementally: the
// stored table always equals the query over all input so far. Any stream is
// allowed. Options: Expect, Location, ExportTo.
func (p *Pipeline) MaterializedView[T comparable](name string, s Stream[T], opts ...Option) Stream[T] {
	spec := parseTable[T, T](p, dataflow.MaterializedView, name, opts)
	owns(p, "materialized view "+name, s)
	in := s.id
	return p.table[T](name, spec.cfg.Location, nodeDef{
		build:    func(*graphBuild) dataflow.Node { return dataflow.NewMaterializedView(spec.cfg, in, spec.expects) },
		retracts: p.retracts(in),
	})
}

// AutoCDC applies the change events of s to a keyed table that holds one
// current row per key (SCD type 1). The stored row is the event itself; use
// AutoCDCAs to store a projection of it.
//
// Events are ordered per key by SequenceBy, not by arrival. An event whose
// sequence is not greater than the one stored for its key is ignored. A
// delete (DeleteWhen) removes the row but keeps a tombstone with its
// sequence, so a late, older update cannot bring the row back.
//
// Options: Key and SequenceBy (required), DeleteWhen, OnUpdate,
// SequenceWatermark, Expect (applied to the events), Location, ExportTo.
// s must be append-only.
func (p *Pipeline) AutoCDC[T comparable](name string, s Stream[T], opts ...Option) Stream[T] {
	return p.AutoCDCAs(name, s, identity[T], opts...)
}

// AutoCDCAs is AutoCDC that stores project(event) instead of the whole
// event, for example to leave out the operation and sequence columns (like
// except_column_list in Databricks). Key, SequenceBy, DeleteWhen and Expect
// still see the whole event; ExportTo takes a Sink[U].
//
// When a newer event for a key has the same projection as the stored row,
// the table does not change.
func (p *Pipeline) AutoCDCAs[T, U comparable](name string, s Stream[T], project func(T) U, opts ...Option) Stream[U] {
	spec := parseTable[T, U](p, dataflow.AutoCDC, name, opts)
	p.checkEvents(name, s)
	need(p, project != nil, "AUTO CDC table "+name, "the projection")
	in := sequenceWatermark(p, name, s.id, spec)
	return p.table[U](name, spec.cfg.Location, nodeDef{
		build: func(graph *graphBuild) dataflow.Node {
			floor := spec.floor(graph, name)
			stage := spec.key.scd1(spec.seq, spec.del, floor)
			if spec.merge != nil {
				stage = spec.key.scd1Merge(spec.seq, spec.del, spec.merge, floor)
			}
			return dataflow.NewCDCTable(dataflow.AutoCDC, spec.cfg, in, spec.expects, dataflow.Project(stage, project))
		},
		retracts: "AUTO CDC table " + name + " updates rows",
	})
}

// AutoCDCHistory applies the change events of s to a keyed table that keeps
// every version of every key (SCD type 2). Each version has ValidFrom and
// ValidTo sequence values and a Current flag. The stored row is the event
// itself; use AutoCDCHistoryAs to store a projection of it.
//
// A late event is inserted into the history at its place, and the versions
// next to it are fixed. A delete closes the current version.
//
// Options: Key and SequenceBy (required), DeleteWhen, OnUpdate,
// SequenceWatermark, Expect (applied to the events), Location, ExportTo
// (with a Sink[Versioned[T]]). s must be append-only.
func (p *Pipeline) AutoCDCHistory[T comparable](name string, s Stream[T], opts ...Option) Stream[Versioned[T]] {
	return p.AutoCDCHistoryAs(name, s, identity[T], opts...)
}

// AutoCDCHistoryAs is AutoCDCHistory that stores project(event) as the Row
// of each version instead of the whole event. ValidFrom and ValidTo still
// come from SequenceBy. Key, SequenceBy, DeleteWhen and Expect see the
// whole event; ExportTo takes a Sink[Versioned[U]].
func (p *Pipeline) AutoCDCHistoryAs[T, U comparable](name string, s Stream[T], project func(T) U, opts ...Option) Stream[Versioned[U]] {
	spec := parseTable[T, Versioned[U]](p, dataflow.AutoCDCHistory, name, opts)
	p.checkEvents(name, s)
	need(p, project != nil, "AUTO CDC history table "+name, "the projection")
	in := sequenceWatermark(p, name, s.id, spec)
	projectVersion := func(v Versioned[T]) Versioned[U] {
		return Versioned[U]{Row: project(v.Row), ValidFrom: v.ValidFrom, ValidTo: v.ValidTo, Current: v.Current}
	}
	return p.table[Versioned[U]](name, spec.cfg.Location, nodeDef{
		build: func(graph *graphBuild) dataflow.Node {
			floor := spec.floor(graph, name)
			stage := spec.key.scd2(spec.seq, spec.del, floor)
			if spec.merge != nil {
				stage = spec.key.scd2Merge(spec.seq, spec.del, spec.merge, floor)
			}
			return dataflow.NewCDCTable(dataflow.AutoCDCHistory, spec.cfg, in, spec.expects, dataflow.Project(stage, projectVersion))
		},
		retracts: "AUTO CDC history table " + name + " updates versions",
	})
}

func identity[T any](t T) T { return t }

// sequenceWatermark puts the watermark node of an AUTO CDC table that
// declares a watermark on its sequence (SequenceWatermark) between its
// events and the table, and returns the stream the table reads. The node
// drops and counts the late events and moves the watermark at the end of
// each epoch, as the one of a SQL table does (ADR-0029, ADR-0056).
func sequenceWatermark[I, O comparable](pipeline *Pipeline, name string, events dataflow.NodeID, spec tableSpec[I, O]) dataflow.NodeID {
	if !spec.marked || spec.seq == nil {
		return events
	}
	seq, delay := spec.seq, spec.delay
	sequenceOf := func(event I) (int64, bool) { return seq(event), true }
	return pipeline.add(nodeDef{
		build: func(graph *graphBuild) dataflow.Node {
			return dataflow.NewWatermark(events, graph.watermark(name), sequenceOf, delay)
		},
		retracts: pipeline.retracts(events),
	})
}

// floor returns the watermark on the sequence that the stage of an AUTO
// CDC table reads in a graph, nil when the table declares none.
func (spec tableSpec[I, O]) floor(graph *graphBuild, name string) func() (int64, bool) {
	if !spec.marked {
		return nil
	}
	return graph.watermark(name).Load
}

// checkEvents checks the input stream of an AUTO CDC table.
func (p *Pipeline) checkEvents[T comparable](name string, s Stream[T]) {
	owns(p, "AUTO CDC table "+name, s)
	if why := p.retracts(s.id); why != "" && s.p == p {
		p.errorf("AUTO CDC table %q: its input is not append-only (%s); change events cannot be retracted", name, why)
	}
}

// table adds a table node and returns its output stream.
func (p *Pipeline) table[T comparable](name, location string, d nodeDef) Stream[T] {
	s := newStream[T](p, d)
	s.table, s.location = name, location
	return s
}
