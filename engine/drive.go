package engine

import (
	"context"

	"github.com/uhstray-io/stream/storage"
)

// Every guarantee of the engine ends in a sync of the drive under the
// checkpoints and the tables. Where that sync may not keep what it promises
// (see storage.DurabilityOf) the engine says so when it starts, and runs all
// the same: whether a weaker drive will do is for its user to decide.

// driveWarning is one thing to say about a drive, and what is stored there.
type driveWarning struct {
	text     string
	location string
	uses     []string
}

// warnOfDrives logs a warning for each kind of drive under the checkpoints
// or the tables of defs that may lose a committed epoch in a power loss. A
// lake on one share gives one warning, however many tables it has. It is
// called once, when a run or a service starts, and not for each epoch.
//
// It creates no folder, and an error here is not reported: the run opens
// the same locations next, and reports it where it matters.
func (engine *Engine) warnOfDrives(ctx context.Context, checkpoints storage.Bucket, defs []*pipelineDef) {
	type drive struct {
		fileSystem string
		kind       storage.Drive
		sync       storage.SyncSupport
	}
	var order []drive
	warnings := map[drive]*driveWarning{}
	look := func(bucket storage.Bucket, use string) {
		report, isLocal := storage.DurabilityOf(bucket)
		if !isLocal {
			return
		}
		text := report.Warning()
		if text == "" {
			return
		}
		under := drive{report.FileSystem, report.Drive, report.Sync}
		if warnings[under] == nil {
			order = append(order, under)
			warnings[under] = &driveWarning{text: text, location: report.Path}
		}
		warnings[under].uses = append(warnings[under].uses, use)
	}

	look(checkpoints, "checkpoints")
	for _, def := range defs {
		pipelineCtx := engine.pipelineContext(ctx, def)
		// Add filled in the tables, and no update has begun to change them.
		for _, table := range def.status.Tables {
			bucket, err := storage.OpenReadOnly(pipelineCtx, table.Location)
			if err != nil {
				continue
			}
			look(bucket, def.name+"."+table.Name)
		}
	}
	for _, under := range order {
		warning := warnings[under]
		engine.cfg.log.WarnContext(ctx, "engine: "+warning.text,
			"location", warning.location, "file_system", under.fileSystem,
			"drive", string(under.kind), "sync", string(under.sync), "stores", warning.uses)
	}
}
