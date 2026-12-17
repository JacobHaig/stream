package schedule_test

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

func ingestNamed(t testing.TB, l *lake, name string) *stream.Pipeline {
	dir := filepath.Join(l.landing, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.json"), []byte(`{"user_id": 1, "page": "p"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	p := stream.NewPipeline(name, stream.Storage(l.storage))
	p.StreamingTable(name+"_t", p.ReadFiles(name+"_files", dir+"/", stream.JSON))
	return p
}

// Hold z's refresh so that a is still queued when canceled. The refresh
// already queued for b must then proceed without another request.
func TestReviewCanceledRefreshStrandsDownstream(t *testing.T) {
	lake := newLake(t)
	release := make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	handler := onRunStarted{Handler: quiet().Handler(), once: &sync.Once{}, act: func() { <-release }}
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, ingestNamed(t, lake, "z"), schedule.Manual())
		mustAdd(t, ctx, service, ingestNamed(t, lake, "a"), schedule.Manual(), schedule.DependsOn("z"))
		mustAdd(t, ctx, service, ingestNamed(t, lake, "b"), schedule.Manual(), schedule.DependsOn("a"))
	}, schedule.EngineOptions(engine.Logger(slog.New(handler))))
	service := harness.svc
	if err := service.FullRefresh("z"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "both downstream refreshes to queue", func() bool {
		middle, _ := service.Snapshot("a")
		last, _ := service.Snapshot("b")
		return middle.Queued != nil && last.Queued != nil
	})
	if _, err := service.Cancel("a"); err != nil {
		t.Fatal(err)
	}
	resume()
	for _, name := range []string{"z", "b"} {
		update := harness.waitUpdate(name, func(update *observe.Update) bool { return update.FullRefresh }, "full refresh")
		if update.State != observe.UpdateCompleted {
			t.Fatalf("%s refresh ended %s: %s", name, update.State, update.Error)
		}
	}
}
