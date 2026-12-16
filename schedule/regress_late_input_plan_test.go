package schedule_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// onRunStarted is a log handler that calls act once, when the engine logs
// that a run started. The service has described the pipeline by then and
// the engine has not compiled it yet.
type onRunStarted struct {
	slog.Handler
	once *sync.Once
	act  func()
}

func (handler onRunStarted) Handle(_ context.Context, record slog.Record) error {
	if strings.Contains(record.Message, "run_started") {
		handler.once.Do(handler.act)
	}
	return nil
}

// WithAttrs keeps the handler: the engine logs through a derived logger.
func (handler onRunStarted) WithAttrs([]slog.Attr) slog.Handler { return handler }

// TestAnUpdateShowsItsPlanWhenInputArrivesAsItStarts: the service compiles
// a pipeline for its plan just before it opens an update, and the engine
// compiles it again when the update runs. Input that arrives between the
// two makes the second compile work where the first did not, and the
// update that then completes must still show the plan it ran, with the
// rows each operator read.
func TestAnUpdateShowsItsPlanWhenInputArrivesAsItStarts(t *testing.T) {
	landing := newLake(t)
	handler := onRunStarted{Handler: slog.NewTextHandler(io.Discard, nil), once: &sync.Once{},
		act: func() { landing.drop(t, 4) }}
	// The query names a column, so it cannot compile with no input.
	pipeline := stream.NewPipeline("ingest", stream.Storage(landing.storage))
	raw := pipeline.ReadFiles("view_files", landing.landing+"/", stream.JSON)
	pipeline.StreamingTable("views", raw.Select("user_id"))
	harness := start(t, landing, func(ctx context.Context, service *schedule.Service) {
		if err := service.Add(ctx, pipeline, schedule.Manual()); err != nil {
			t.Fatal(err)
		}
	}, schedule.EngineOptions(engine.Logger(slog.New(handler))))

	if info, _ := harness.svc.Info("ingest"); info.CompileError == "" {
		t.Fatal("setup: the pipeline must not compile before its input arrives")
	}
	if err := harness.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "an update to finish", func() bool { _, found := harness.rec.Last("ingest"); return found })
	update, _ := harness.rec.Last("ingest")
	if update.State != observe.UpdateCompleted || update.Rows != 4 {
		t.Fatalf("setup: update is %s with %d rows, want it completed with the 4 that arrived", update.State, update.Rows)
	}
	for _, flow := range update.Flows {
		if len(flow.Operators) == 0 || flow.Plan == "" || flow.SQL == "" {
			t.Errorf("flow %s: %d operators, plan %q, definition %q; want the plan it ran",
				flow.Table, len(flow.Operators), flow.Plan, flow.SQL)
		}
		if flow.RowsRead != 4 {
			t.Errorf("flow %s read %d rows, want 4", flow.Table, flow.RowsRead)
		}
	}
}
