package engine

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// Lineage is written once per epoch, beside each table that reads a source
// directly, as an ordered write in the epoch's sync group.
//
// It goes with the table and not with the pipeline's checkpoints because
// the checkpoints are pruned after a few epochs while a table keeps its
// versions for the retention period, seven days by default (ADR-0017).
// The table expires the records with its own log cleanup, off the commit
// path, so retention follows the table's.
//
// It is an ordered write placed before any table commits, so in every
// crash image a table's log entry for a version implies the records of the
// epochs behind it. A replay of the epoch writes the same bytes, because
// the offset range the epoch reads was fixed before it ran.
//
// It cannot fail an epoch. A source that cannot name what it read leaves a
// note saying why, and an error writing the record is logged and the epoch
// goes on: lineage is observability, and the rule that comes first is that
// it never changes what a pipeline commits.

// capturingPipeline is implemented by a pipeline definition that says whether
// its epochs record what they read (stream.CaptureLineage).
type capturingPipeline interface {
	LineageCapture() (capture, declared bool)
}

// WithLineage turns the recording of file lineage on or off for one
// pipeline, over what its definition says and over the engine's default
// (CaptureLineage).
func WithLineage(capture bool) PipelineOption {
	return func(def *pipelineDef) { def.lineage, def.lineageSet = capture, true }
}

// lineageOf returns whether a pipeline's epochs record what they read: the
// option if one was given, else what the definition says, else the
// engine's default.
func lineageOf(pipeline Pipeline, def *pipelineDef, engineDefault bool) bool {
	if def.lineageSet {
		return def.lineage
	}
	if declaring, ok := pipeline.(capturingPipeline); ok {
		if capture, declared := declaring.LineageCapture(); declared {
			return capture
		}
	}
	return engineDefault
}

// recordLineage writes what this epoch reads, per table.
//
// It runs before the tables commit, from the plan alone: which sources
// each table reads, and the offset range the epoch fixed for each of them.
// A table that reads no source directly gets no record; what it rests on
// is the versions of the tables it reads, which lineage.Graph follows.
func (run *runner) recordLineage(ctx context.Context, rec offsetRecord) {
	if !run.def.lineage {
		// Off by default: an epoch of a pipeline that does not ask for
		// runtime lineage writes exactly what it wrote before.
		return
	}
	if run.prog == nil || len(run.prog.tables) == 0 {
		// A typed pipeline has no plan to read the column lineage from,
		// so there is nothing to say about which source fed which table.
		return
	}
	sources := map[string]dataflow.Source{}
	for _, source := range run.g.Sources() {
		sources[source.Name()] = source
	}
	now := time.Now().UTC()
	for _, info := range run.prog.tables {
		if info.Location == "" || info.Lineage == nil {
			continue
		}
		record := lineage.EpochRead{Epoch: rec.Epoch, Time: now, Pipeline: run.def.name,
			Table: info.Name, DefinitionFingerprint: info.Fingerprint, Cause: run.causeOf(rec, info.Name)}
		for _, ref := range info.Lineage.Inputs {
			if ref.Kind != lineage.KindSource {
				continue
			}
			span, planned := rec.Sources[ref.Name]
			if !planned {
				continue
			}
			record.Reads = append(record.Reads, readOf(ctx, sources[ref.Name], ref.Name, span,
				record.Cause == lineage.CauseRecompute))
		}
		slices.SortFunc(record.Reads, func(left, right lineage.Read) int {
			return strings.Compare(left.Source, right.Source)
		})
		if record.Empty() {
			continue // the epoch read nothing for this table
		}
		data, err := json.Marshal(record)
		if err == nil {
			err = table.WriteLineage(ctx, info.Location, rec.Epoch, append(data, '\n'))
		}
		if err != nil {
			run.log.Warn("lineage: the epoch's reads were not recorded",
				"pipeline", run.def.name, "table", info.Name, "epoch", rec.Epoch, "error", err)
		}
	}
}

// causeOf says why this epoch ran for one table: a recompute by
// difference, the replay a full refresh starts with, or neither.
func (run *runner) causeOf(rec offsetRecord, name string) string {
	if rec.Recompute == nil {
		// A full refresh clears the checkpoints and the tables and
		// records the epoch they restart after, so the epoch just above
		// that base is the one that replayed the sources.
		if run.refreshedAt > 0 && rec.Epoch == run.refreshedAt+1 {
			return lineage.CauseRefresh
		}
		return ""
	}
	if _, recomputed := rec.Recompute.Reasons[name]; !recomputed {
		// Another table of the pipeline is being recomputed; this one
		// runs on the epoch's new data as it always does.
		return ""
	}
	if slices.Contains(rec.Recompute.NewDataOnly, name) {
		return ""
	}
	return lineage.CauseRecompute
}

// readOf names what one source gave one table in this epoch.
//
// A recomputed table runs over the whole history of its sources, not over
// the epoch's new data, so its range starts at the beginning of the source
// however far the epoch's own range reaches back.
func readOf(ctx context.Context, source dataflow.Source, name string, span sourceRange, recomputed bool) lineage.Read {
	from := span.From
	if recomputed {
		from = nil
	}
	read := lineage.Read{Source: name, FromStart: from == nil}
	if source == nil {
		read.Note = "the source is not in the graph, so its inputs cannot be named"
		return read
	}
	namer, canName := source.Origin().(plan.InputNamer)
	if !canName {
		read.Note = "this kind of source cannot name the inputs it read"
		return read
	}
	files, err := namer.Inputs(ctx, from, span.To)
	if err != nil {
		read.Note = err.Error()
		return read
	}
	read.Files = files
	return read
}
