package sales

import (
	"log/slog"

	"github.com/uhstray-io/stream/engine"
)

// NewEngine returns an engine with the three pipelines added.
//
// Every pipeline is Triggered: when the engine runs, it processes the files
// that are there now, then stops. (The other trigger, engine.Continuous,
// keeps checking for new files until it is stopped.)
//
// The engine works out the order by itself: "analytics" reads tables of
// "ingest", so it waits for "ingest". "audit" depends on nothing, so it runs
// at the same time as "ingest".
//
// logger receives the engine's event log. opts apply to every pipeline; the
// tests use them for engine.FullRefresh.
func NewEngine(loc Locations, logger *slog.Logger, opts ...engine.PipelineOption) (*engine.Engine, error) {
	e := engine.New(
		engine.Checkpoints(loc.Checkpoints),
		engine.Logger(logger),
	)
	if err := e.Add(Ingest(loc), engine.Triggered(), opts...); err != nil {
		return nil, err
	}
	if err := e.Add(Analytics(loc), engine.Triggered(), opts...); err != nil {
		return nil, err
	}
	if err := e.Add(Audit(loc), engine.Triggered(), opts...); err != nil {
		return nil, err
	}
	return e, nil
}
