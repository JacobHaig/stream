package engine

import (
	"context"
	"slices"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// Every guarantee of the engine ends in a sync of the drive under the
// checkpoints and the tables. Where that sync may not keep what it promises
// (see storage.DurabilityOf) the engine says so once, and runs all the same:
// whether a weaker drive will do is for its user to decide.
//
// Looking at a drive can take long, as a share whose server is gone answers
// late. So what to look at is gathered first, and the look itself is never
// taken with Engine.mu or a pipeline's turn held. It creates no folder. An
// error in it is not reported: the run opens the same locations, and reports
// it where it matters.

// driveUse is a location to look at, and what the engine stores there.
type driveUse struct {
	stores string
	open   func() (storage.Bucket, error)
}

// checkpointUse is the engine's use of its checkpoint location.
func checkpointUse(root storage.Bucket) driveUse {
	return driveUse{stores: "checkpoints", open: func() (storage.Bucket, error) { return root, nil }}
}

// tableUse is a pipeline's use of the location of one of its tables.
func (engine *Engine) tableUse(ctx context.Context, def *pipelineDef, name, location string) driveUse {
	return driveUse{stores: def.name + "." + name, open: func() (storage.Bucket, error) {
		return storage.OpenReadOnly(engine.pipelineContext(ctx, def), location)
	}}
}

// driveUses returns all that an engine of defs stores. The caller holds
// Engine.mu, or has not started a pipeline yet.
func (engine *Engine) driveUses(ctx context.Context, root storage.Bucket, defs []*pipelineDef) []driveUse {
	uses := []driveUse{checkpointUse(root)}
	for _, def := range defs {
		for _, written := range def.status.Tables {
			uses = append(uses, engine.tableUse(ctx, def, written.Name, written.Location))
		}
	}
	return uses
}

// newTableUses returns the uses of the locations that next has and old,
// which it replaces, has not.
func (engine *Engine) newTableUses(ctx context.Context, old, next *pipelineDef) []driveUse {
	before, err := shapeOf(old.p)
	if err != nil {
		return nil
	}
	after, err := shapeOf(next.p)
	if err != nil {
		return nil
	}
	var uses []driveUse
	for _, added := range after.tables {
		location := table.NormalizeLocation(added.location)
		if slices.ContainsFunc(before.tables, func(known shapeTable) bool {
			return table.NormalizeLocation(known.location) == location
		}) {
			continue
		}
		uses = append(uses, engine.tableUse(ctx, next, added.name, added.location))
	}
	return uses
}

// warnedDrive is a warning that an engine has given.
type warnedDrive struct {
	path string
	kind storage.Drive
}

// warnOfDrives logs a warning for each kind of drive under uses that may
// lose a committed epoch in a power loss. A lake on one share gives one
// warning, however many tables it has, and an engine never repeats one for
// the same location: not for an epoch, an update, or another try at a lease.
// The caller does not hold Engine.mu.
func (engine *Engine) warnOfDrives(ctx context.Context, uses []driveUse) {
	type drive struct {
		fileSystem string
		kind       storage.Drive
		sync       storage.SyncSupport
	}
	type warning struct {
		text, location string
		stores         []string
	}
	var order []drive
	warnings := map[drive]*warning{}
	for _, use := range uses {
		bucket, err := use.open()
		if err != nil {
			continue
		}
		report, isLocal := storage.DurabilityOf(bucket)
		if !isLocal {
			continue
		}
		text := report.Warning()
		if text == "" {
			continue
		}
		if _, given := engine.warnedDrives.LoadOrStore(warnedDrive{report.Path, report.Drive}, true); given {
			continue
		}
		under := drive{report.FileSystem, report.Drive, report.Sync}
		if warnings[under] == nil {
			order = append(order, under)
			warnings[under] = &warning{text: text, location: report.Path}
		}
		warnings[under].stores = append(warnings[under].stores, use.stores)
	}
	for _, under := range order {
		found := warnings[under]
		engine.cfg.log.WarnContext(ctx, "engine: "+found.text,
			"location", found.location, "file_system", under.fileSystem,
			"drive", string(under.kind), "sync", string(under.sync), "stores", found.stores)
	}
}
