package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/typedtest"
)

var errCorrupt = errors.New("the table is corrupt")

// TestFailureDuringShutdownIsReported: an error that arrives while the
// engine is being stopped used to be filed as a stop, whatever it said,
// because the only test was whether the context had ended. A run that
// failed for a reason of its own then returned the context's error, or
// nothing at all for a continuous pipeline, and the operator was told the
// shutdown was clean.
func TestFailureDuringShutdownIsReported(t *testing.T) {
	for _, testCase := range []struct {
		name    string
		trigger Trigger
	}{
		{"triggered", Triggered()},
		{"continuous", Continuous(time.Millisecond)},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ckpt := memURL("ckpt")
			src := typedtest.NewSource[Item]("in")
			src.Insert(Item{SKU: "a", Qty: 1})
			pipeline := typed.NewPipeline("p", typed.Storage(memURL("p")))
			pipeline.StreamingTable("t", pipeline.Read[Item](src))

			ctx, cancel := context.WithCancel(t.Context())
			// The epoch fails for a reason of its own, and the engine is
			// stopped at the same moment: a real shutdown race.
			fail := withHook(func(_ string, point hookPoint, _ uint64) error {
				if point != hookAfterExec {
					return nil
				}
				cancel()
				return permanent(errCorrupt)
			})
			engine := New(append(testOpts(ckpt), fail)...)
			engine.Add(pipeline, testCase.trigger)
			err := engine.Run(ctx)
			if !errors.Is(err, errCorrupt) {
				t.Fatalf("Run = %v, want the pipeline's own error (%v) and not a clean stop", err, errCorrupt)
			}
			if !strings.Contains(err.Error(), "p") {
				t.Errorf("error does not name the pipeline: %v", err)
			}
		})
	}
}

// TestCleanStopStaysClean: stopping a run that has nothing wrong with it
// still reports the context's cause and no failure of its own.
func TestCleanStopStaysClean(t *testing.T) {
	ckpt := memURL("ckpt")
	src := typedtest.NewSource[Item]("in")
	src.Insert(Item{SKU: "a", Qty: 1})
	pipeline := typed.NewPipeline("p", typed.Storage(memURL("p")))
	pipeline.StreamingTable("t", pipeline.Read[Item](src))

	ctx, cancel := context.WithCancel(t.Context())
	stop := withHook(func(_ string, point hookPoint, _ uint64) error {
		if point == hookAfterExec {
			cancel()
		}
		return nil
	})
	engine := New(append(testOpts(ckpt), stop)...)
	engine.Add(pipeline, Continuous(time.Millisecond))
	if err := engine.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Run after a clean stop = %v, want nil or the context's error", err)
	}
}
