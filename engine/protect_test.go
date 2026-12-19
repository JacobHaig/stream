package engine

import (
	"errors"
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
)

// protectedPipeline is a pipeline whose history table can be protected
// from a full refresh with pipelines.reset.allowed.
func protectedPipeline(lake *lake, allowed string) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("orders", dyn.Storage(lake.storage))
	var opts []dyn.TableOption
	if allowed != "" {
		opts = append(opts, dyn.Property(plan.ResetAllowedProperty, allowed))
	}
	pipeline.StreamingTable("history", pipeline.ReadFiles("raw", lake.landing, dyn.JSON), opts...)
	return pipeline
}

func refreshOnce(t *testing.T, lake *lake, pipelines ...Pipeline) error {
	t.Helper()
	engine := New(testOpts(lake.ckpt)...)
	for _, pipeline := range pipelines {
		if err := engine.Add(pipeline, Triggered(), FullRefresh()); err != nil {
			t.Fatal(err)
		}
	}
	return engine.Run(t.Context())
}

// A full refresh that would drop a table with pipelines.reset.allowed =
// false is refused before anything is dropped, and allowed once the
// property is gone.
func TestProtectedTableRefusesAFullRefresh(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1}`, `{"id":2}`)
	lake.mustRun(protectedPipeline(lake, "false"))
	before, _ := lake.rows("history")

	err := refreshOnce(t, lake, protectedPipeline(lake, "false"))
	if !errors.Is(err, ErrRefreshRefused) {
		t.Fatalf("full refresh error %v, want ErrRefreshRefused", err)
	}
	for _, want := range []string{"table history", plan.ResetAllowedProperty, "remove the property"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
	if after, _ := lake.rows("history"); !maps.Equal(after, before) {
		t.Errorf("rows after the refused refresh %v, want %v", after, before)
	}

	// No refresh marker was left behind: a normal run goes on.
	lake.drop(`{"id":3}`)
	lake.mustRun(protectedPipeline(lake, "false"))
	if rows, _ := lake.rows("history"); len(rows) != 3 {
		t.Errorf("rows after a normal run %v, want 3", rows)
	}

	// TRUE (in any case) and no property both allow it.
	for _, allowed := range []string{"TRUE", ""} {
		if err := refreshOnce(t, lake, protectedPipeline(lake, allowed)); err != nil {
			t.Fatalf("full refresh with %q: %v", allowed, err)
		}
	}
}

// A protected table downstream refuses the cascade of an upstream's
// refresh, so the upstream keeps its tables too.
func TestProtectedDownstreamRefusesTheCascade(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1}`)
	upstream := dyn.NewPipeline("bronze", dyn.Storage(lake.storage))
	upstream.StreamingTable("events", upstream.ReadFiles("raw", lake.landing, dyn.JSON))
	downstream := dyn.NewPipeline("gold", dyn.Storage(lake.storage+"/gold"))
	downstream.MaterializedView("kept", downstream.ReadTable(plan.TableLocation(lake.storage, "events")),
		dyn.Property(plan.ResetAllowedProperty, "false"))

	engine := New(testOpts(lake.ckpt)...)
	for _, pipeline := range []Pipeline{upstream, downstream} {
		if err := engine.Add(pipeline, Triggered()); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.Run(t.Context()); err != nil {
		t.Fatal(err)
	}

	engine = New(testOpts(lake.ckpt)...)
	if err := engine.Add(upstream, Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Add(downstream, Triggered()); err != nil {
		t.Fatal(err)
	}
	err := engine.Run(t.Context())
	if !errors.Is(err, ErrRefreshRefused) || !strings.Contains(err.Error(), "upstream bronze") {
		t.Fatalf("error %v, want a refusal caused by upstream bronze", err)
	}
	if rows, _ := lake.rows("events"); len(rows) != 1 {
		t.Errorf("upstream rows %v, want them kept", rows)
	}
}

// A value other than true or false is refused when the pipeline is added.
func TestResetAllowedMustBeABoolean(t *testing.T) {
	lake := newLake(t)
	engine := New(testOpts(lake.ckpt)...)
	err := engine.Add(protectedPipeline(lake, "maybe"), Triggered())
	if err == nil || !strings.Contains(err.Error(), "want true or false") {
		t.Fatalf("Add error %v, want one about true or false", err)
	}
}
