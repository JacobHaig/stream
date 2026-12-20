package plan

import (
	"github.com/uhstray-io/stream/row"
)

// A watermark from a table of another pipeline (ADR-0041).
//
// A pipeline reads a table of another pipeline through its change feed, a
// source. When the table declares a watermark, the feed says so
// (WatermarkedSource), and the planner floors the column of the source as
// it floors the column of a watermark table of the pipeline itself. The
// value travels with the table's commits, and the source node keeps it in
// the graph (dataflow.RowSourceNode.WithWatermark).

// WatermarkSource is a watermark that reaches a table: its own, that of a
// table of its pipeline that it reads, or that of a table of another
// pipeline whose change feed it reads. TableInfo.Watermarks lists them, so
// that validate and the dashboard can say where each comes from.
type WatermarkSource struct {
	// Name is how BoundBy and TTL name it: "clicks.event_time", or
	// "ingest.clicks.event_time" for a table of pipeline ingest.
	Name   string `json:"name"`
	Table  string `json:"table"`
	Column string `json:"column"`
	// Pipeline is the pipeline that declares it when that is another one,
	// and Source the change feed it comes through. Both are empty for a
	// watermark of the pipeline itself.
	Pipeline string `json:"pipeline,omitempty"`
	Source   string `json:"source,omitempty"`
}

// sourceMark is the watermark a source carries in the plan.
type sourceMark struct {
	declared DeclaredWatermark
	position int // of the column in the source's schema
	part     floorPart
}

// markOf returns the watermark of a source with schema, or nil when it has
// none: it declares none, or its schema has no TIMESTAMP or DATE column of
// that name (yet: the table may not have its columns before its first
// commit).
func markOf(name string, src Source, schema *row.Schema) *sourceMark {
	marked, ok := src.(WatermarkedSource)
	if !ok || schema == nil {
		return nil
	}
	declared, declares := marked.DeclaredWatermark()
	if !declares || declared.Column == "" {
		return nil
	}
	position, found := schema.IndexFold(declared.Column)
	if !found {
		return nil
	}
	if kind := schema.Column(position).Kind; kind != row.KindTimestamp && kind != row.KindDate {
		return nil
	}
	label := declared.Table + "." + declared.Column
	if declared.Pipeline != "" {
		label = declared.Pipeline + "." + label
	}
	part := floorPart{table: "source " + name, column: label,
		origin: WatermarkSource{Name: label, Table: declared.Table, Column: declared.Column, Pipeline: declared.Pipeline, Source: name},
		lowest: func(watermark int64) row.Value { return row.TimestampMicros(watermark) }}
	return &sourceMark{declared: declared, position: position, part: part}
}

// sourceRefs returns the sources a query reads, each once.
func sourceRefs(node Node) []Source {
	var out []Source
	seen := map[string]bool{}
	walkNodes(node, func(node Node) {
		if scan, ok := node.(Scan); ok && scan.Source != nil && !seen[scan.Source.Name()] {
			seen[scan.Source.Name()] = true
			out = append(out, scan.Source)
		}
	})
	return out
}

// watermarksOf lists the watermarks a table's clock is made of: every
// watermark that reaches it.
func watermarksOf(clock *timeFloor) []WatermarkSource {
	if clock == nil {
		return nil
	}
	out := make([]WatermarkSource, 0, len(clock.parts))
	for _, part := range clock.parts {
		out = append(out, part.origin)
	}
	return out
}
