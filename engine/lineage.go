package engine

import (
	"context"
	"fmt"
	"slices"

	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// Runtime lineage is derived, not captured.
//
// A pipeline already writes, before every epoch, the exact offset range of
// every source in it (offsets/<epoch>.json), and a table's own log already
// records which epoch wrote each of its versions. Those two answer the
// question "what did version N of table T read" without one extra byte
// being written while the pipeline runs, so lineage cannot change what a
// pipeline commits and needs no crash case of its own.
//
// The table log is the authority on versions, not the pipeline's commit
// record. A crash between the two leaves a version in the log whose epoch
// has no commit record; the epoch's offset range is there, because it is
// written first, so the version's files are still exact.
//
// A version is produced by the epoch that wrote it and by every epoch since
// the version before it: their rows were in the operator state when the
// commit happened.
//
// Retention follows the checkpoints. Vacuum prunes old offset and commit
// records, and the runtime lineage of a version goes with them, which is
// what issue #4 asks for: lineage that cannot be verified does not outlive
// what proves it.

// LineageOptions says which table's versions ReadLineage returns, where to
// read them from, and how to name the inputs each epoch read.
type LineageOptions struct {
	// Checkpoints is the engine's checkpoint location, and Pipeline the
	// pipeline whose area under it holds the epochs. Both are required.
	Checkpoints string
	Pipeline    string
	// Location is where the table is stored. Its log says which epoch
	// wrote each version. Required.
	Location string
	// Table is the table's name, for the records returned. It defaults to
	// the name its own log gives.
	Table string
	// Version, when it is not zero, keeps only that version.
	Version int64
	// Sources are the pipeline's sources, by name. One that implements
	// plan.InputNamer names the files of every epoch it was read in; for
	// any other source the read says only the offset range it covers.
	Sources map[string]plan.Source
}

// ReadLineage returns the runtime lineage of a table's committed versions,
// oldest first. It reads only, so it is safe while the pipeline runs, and
// then gives the versions committed so far.
//
// A table with no commits gives no versions and no error.
func ReadLineage(ctx context.Context, opts LineageOptions) ([]lineage.Version, error) {
	if opts.Location == "" || opts.Pipeline == "" || opts.Checkpoints == "" {
		return nil, fmt.Errorf("engine: lineage needs a checkpoint location, a pipeline and a table location")
	}
	commits, err := table.Log(ctx, opts.Location)
	if err != nil {
		return nil, fmt.Errorf("engine: read the log of %s: %w", opts.Location, err)
	}
	if len(commits) == 0 {
		return nil, nil
	}
	root, err := storage.Open(ctx, opts.Checkpoints)
	if err != nil {
		return nil, err
	}
	area, err := storage.Sub(root, opts.Pipeline)
	if err != nil {
		return nil, err
	}
	points := checkpoints{area}
	planned, err := plannedEpochs(ctx, points)
	if err != nil {
		return nil, err
	}
	base, err := points.base(ctx)
	if err != nil {
		return nil, err
	}
	var out []lineage.Version
	previous := uint64(0)
	for _, commit := range commits {
		name := opts.Table
		if name == "" && commit.Writer != nil {
			name = commit.Writer.Table
		}
		version := lineage.Version{Schema: opts.Pipeline, Table: name, Version: commit.Version}
		if commit.Epoch == 0 {
			// A commit with no epoch rewrote files without reading
			// anything: a compaction or a checkpoint.
			if opts.Version == 0 || opts.Version == commit.Version {
				out = append(out, version)
			}
			continue
		}
		version.Fingerprint = fingerprintAt(ctx, points, commit.Epoch, name)
		for _, epoch := range planned {
			if epoch <= previous || epoch > commit.Epoch {
				continue
			}
			// An epoch that was planned and never committed contributed
			// nothing: it was replayed, or a recompute took its place.
			// The epoch the log names for this version is always in,
			// even when the crash that followed left no commit record.
			if epoch != commit.Epoch && !committed(ctx, points, epoch) {
				continue
			}
			read, err := epochLineage(ctx, points, epoch, base, opts.Sources)
			if err != nil {
				return nil, fmt.Errorf("engine: pipeline %s: %w", opts.Pipeline, err)
			}
			version.Epochs = append(version.Epochs, read)
		}
		previous = commit.Epoch
		if opts.Version == 0 || opts.Version == commit.Version {
			out = append(out, version)
		}
	}
	return out, nil
}

// SourcesOf returns a pipeline's sources by name, which is what
// LineageOptions.Sources wants. A source that can name the inputs it read
// (plan.InputNamer, which the file sources implement) is what turns an
// epoch's offset range into the list of files it read.
//
// It returns nil for a pipeline that is not defined as a plan, such as a
// typed dataflow graph: runtime lineage then gives the offset ranges and
// no file names.
func SourcesOf(pipeline Pipeline) (map[string]plan.Source, error) {
	planned, ok := pipeline.(interface {
		Plan() (*plan.Pipeline, error)
	})
	if !ok {
		return nil, nil
	}
	built, err := planned.Plan()
	if err != nil {
		return nil, err
	}
	out := map[string]plan.Source{}
	for _, table := range built.Tables {
		walkSources(table.Query, func(source plan.Source) { out[source.Name()] = source })
	}
	return out, nil
}

// plannedEpochs returns the epochs that have an offset record, in order.
// An epoch's offsets are written before it runs and before anything it
// commits, so an epoch that wrote a table version always has them, even
// when the crash that followed left no commit record.
func plannedEpochs(ctx context.Context, points checkpoints) ([]uint64, error) {
	var out []uint64
	for info, err := range points.b.List(ctx, offsetsDir) {
		if err != nil {
			return nil, fmt.Errorf("list the offset log: %w", err)
		}
		if number, ok := parseEpochKey(info.Key, offsetsDir, ".json"); ok {
			out = append(out, number)
		}
	}
	slices.Sort(out)
	return out, nil
}

// committed reports whether an epoch has a commit record.
func committed(ctx context.Context, points checkpoints, epoch uint64) bool {
	_, err := points.readCommit(ctx, epoch)
	return err == nil
}

// fingerprintAt returns the definition a table was written under in an
// epoch, or "" when the epoch's commit record is gone or does not name it.
func fingerprintAt(ctx context.Context, points checkpoints, epoch uint64, name string) string {
	commit, err := points.readCommit(ctx, epoch)
	if err != nil {
		return ""
	}
	return commit.Tables[name].Fingerprint
}

// epochLineage returns what one epoch read, from its offset record.
func epochLineage(ctx context.Context, points checkpoints, epoch uint64, base uint64,
	sources map[string]plan.Source) (lineage.Epoch, error) {
	out := lineage.Epoch{Epoch: epoch}
	if commit, err := points.readCommit(ctx, epoch); err == nil {
		out.Time, out.Cause = commit.Time, commit.Cause
	}
	// A full refresh clears the commit and offset logs and records the
	// epoch they restart after, so the first epoch above that base is the
	// one the refresh replayed the sources in.
	if out.Cause == "" && base > 0 && epoch == base+1 {
		out.Cause = lineage.CauseRefresh
	}
	record, ok, err := points.readOffsets(ctx, epoch)
	if err != nil {
		return out, err
	}
	if !ok {
		// Vacuum pruned the plan of this epoch.
		return out, nil
	}
	for _, name := range slices.Sorted(keysOf(record.Sources)) {
		span := record.Sources[name]
		read := lineage.Read{Source: name, From: span.From, Upto: span.To}
		namer, canName := sources[name].(plan.InputNamer)
		switch {
		case sources[name] == nil:
			read.Note = "the source is not loaded, so its inputs cannot be named"
		case !canName:
			read.Note = "this kind of source cannot name the inputs it read"
		default:
			files, err := namer.Inputs(ctx, span.From, span.To)
			if err != nil {
				read.Note = err.Error()
			} else {
				read.Files = files
			}
		}
		out.Reads = append(out.Reads, read)
	}
	return out, nil
}

// keysOf returns the keys of a map as a sequence, for slices.Sorted.
func keysOf[V any](from map[string]V) func(func(string) bool) {
	return func(yield func(string) bool) {
		for key := range from {
			if !yield(key) {
				return
			}
		}
	}
}
