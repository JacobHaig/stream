package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

type previewBucket struct{ storage.Bucket }

func (previewBucket) Put(_ context.Context, key string, _ io.Reader) error {
	return fmt.Errorf("unexpected write to %s", key)
}

func (previewBucket) PutIfAbsent(_ context.Context, key string, _ io.Reader) error {
	return fmt.Errorf("unexpected conditional write to %s", key)
}

func (previewBucket) Delete(_ context.Context, key string) error {
	return fmt.Errorf("unexpected delete of %s", key)
}

func TestPlanChange(t *testing.T) {
	for _, test := range []struct {
		name           string
		extra          string
		filter         string
		projection     string
		policy         []dyn.TableOption
		bronze, silver Decision
		reason         string
	}{
		{name: "append", extra: `{"id":2,"amount":20,"seq":1}`, bronze: DecisionSchemaGrew, silver: DecisionUnchanged, reason: "seq"},
		{name: "widen", extra: `{"id":2,"amount":20.5}`, bronze: DecisionRecompute, silver: DecisionRecompute, reason: "amount"},
		{name: "drop", projection: "id", bronze: DecisionUnchanged, silver: DecisionBreaking, reason: "amount"},
		{name: "filter", filter: "amount > 3", bronze: DecisionUnchanged, silver: DecisionRecompute, reason: "definition changed"},
		{name: "policy", filter: "amount > 3", policy: []dyn.TableOption{dyn.RefreshPolicy(dyn.RefreshNewDataOnly)}, bronze: DecisionUnchanged, silver: DecisionNewDataOnly, reason: "new_data_only"},
	} {
		t.Run(test.name, func(t *testing.T) {
			lake := newLake(t)
			lake.drop(`{"id":1,"amount":10}`)
			lake.mustRun(tiers(lake, ""))
			if test.extra != "" {
				lake.drop(test.extra)
			}
			edit := tiers(lake, test.filter, test.policy...)
			if test.projection != "" {
				edit = dyn.NewPipeline("tiers", dyn.Storage(lake.storage))
				edit.StreamingTable("bronze", edit.ReadFiles("raw", lake.landing, dyn.JSON))
				edit.StreamingTable("silver", edit.ReadTable("bronze").Select(test.projection))
			}
			prog, err := edit.Compile(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			ctx := storage.WithOpener(t.Context(), func(ctx context.Context, url string) (storage.Bucket, error) {
				if url != lake.ckpt {
					return nil, fmt.Errorf("unexpected open of %s", url)
				}
				bucket, err := storage.Open(ctx, url)
				return previewBucket{bucket}, err
			})
			changes, err := PlanChange(ctx, lake.ckpt, "tiers", prog)
			if err != nil {
				t.Fatal(err)
			}
			if len(changes) != 2 || changes[0].Table != "bronze" || changes[0].Decision != test.bronze ||
				changes[1].Table != "silver" || changes[1].Decision != test.silver {
				t.Fatalf("got %+v, want bronze %s, silver %s", changes, test.bronze, test.silver)
			}
			if !strings.Contains(changes[0].Reason, test.reason) && !strings.Contains(changes[1].Reason, test.reason) {
				t.Errorf("missing reason %q in %+v", test.reason, changes)
			}
		})
	}
}

func TestPlanChangeLatestCommit(t *testing.T) {
	ctx := t.Context()
	lake := newLake(t)
	lake.drop(`{"id":1,"amount":10}`)
	edited := tiers(lake, "amount > 3")
	prog, err := edited.Compile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	check := func(want Decision) {
		t.Helper()
		changes, err := PlanChange(ctx, lake.ckpt, "tiers", prog)
		if err != nil {
			t.Fatal(err)
		}
		if len(changes) != 2 || changes[1].Decision != want {
			t.Fatalf("got %+v, want silver %s", changes, want)
		}
	}
	check(DecisionNew)
	lake.mustRun(tiers(lake, ""))
	check(DecisionRecompute)
	lake.mustRun(edited)
	check(DecisionUnchanged)

	// An unreadable latest commit must not produce a preview from an older one.
	bucket, err := storage.Open(ctx, lake.ckpt)
	if err != nil {
		t.Fatal(err)
	}
	epoch := lastCommit(t, lake.ckpt, "tiers").Epoch
	key := "tiers/" + epochKey(commitsDir, epoch, ".json")
	if err := bucket.Put(ctx, key, strings.NewReader("{")); err != nil {
		t.Fatal(err)
	}
	if _, err := PlanChange(ctx, lake.ckpt, "tiers", prog); err == nil || !strings.Contains(err.Error(), "commit log") {
		t.Fatalf("want commit log error, got %v", err)
	}
}

func TestCheckpointInspectionLeavesLocalStorageAlone(t *testing.T) {
	ctx := t.Context()
	lake := newLake(t)
	lake.ckpt = filepath.Join(t.TempDir(), "checkpoints")
	lake.drop(`{"id":1,"amount":10}`)
	pipeline := tiers(lake, "")
	prog, err := pipeline.Compile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	check := func(want Decision, epoch uint64) {
		t.Helper()
		changes, err := PlanChange(ctx, lake.ckpt, "tiers", prog)
		if err != nil || len(changes) != 2 || changes[0].Decision != want {
			t.Fatalf("PlanChange = %+v, %v, want bronze %s", changes, err, want)
		}
		checkpoint, err := ReadCheckpoint(ctx, lake.ckpt, "tiers")
		if err != nil || checkpoint.Epoch != epoch {
			t.Fatalf("ReadCheckpoint epoch = %d, %v, want %d", checkpoint.Epoch, err, epoch)
		}
	}
	check(DecisionNew, 0)
	if _, err := os.Stat(lake.ckpt); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("inspection should leave the directory absent, stat returned %v", err)
	}
	lake.mustRun(pipeline)
	// Creating and deleting a probe file changes the directory's mtime.
	scratch := filepath.Join(lake.ckpt, ".storage-tmp")
	before := time.Unix(1000000000, 0)
	if err := os.Chtimes(scratch, before, before); err != nil {
		t.Fatal(err)
	}
	check(DecisionUnchanged, 1)
	info, err := os.Stat(scratch)
	if err != nil {
		t.Fatal(err)
	}
	if !info.ModTime().Equal(before) {
		t.Error("inspection changed the temporary directory")
	}
}

// A run under another definition is planned both ways: a filter change
// recomputes going in and coming back, while a column the run widens is
// narrowed on the way back, which is breaking.
func TestPlanRoundTrip(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"amount":10}`)
	lake.mustRun(tiers(lake, ""))
	compile := func(pipeline *dyn.Pipeline) *plan.Program {
		t.Helper()
		prog, err := pipeline.Compile(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return prog
	}
	own := compile(tiers(lake, ""))

	forward, backward, err := PlanRoundTrip(t.Context(), lake.ckpt, "tiers", compile(tiers(lake, "amount > 3")), own)
	if err != nil {
		t.Fatal(err)
	}
	if forward[1].Decision != DecisionRecompute || backward[1].Decision != DecisionRecompute || backward[0].Decision != DecisionUnchanged {
		t.Errorf("filter: forward %+v, backward %+v; want silver recomputed both ways", forward, backward)
	}

	widened := dyn.NewPipeline("tiers", dyn.Storage(lake.storage))
	widened.StreamingTable("bronze", widened.ReadFiles("raw", lake.landing, dyn.JSON))
	widened.StreamingTable("silver", widened.ReadTable("bronze").SelectExpr("id", "CAST(amount AS DOUBLE) * 1.5 AS amount"))
	forward, backward, err = PlanRoundTrip(t.Context(), lake.ckpt, "tiers", compile(widened), own)
	if err != nil {
		t.Fatal(err)
	}
	if forward[1].Decision != DecisionRecompute || backward[1].Decision != DecisionBreaking || !strings.Contains(backward[1].Reason, "amount") {
		t.Errorf("widen: forward %+v, backward %+v; want silver recomputed going in and breaking coming back", forward, backward)
	}
}
