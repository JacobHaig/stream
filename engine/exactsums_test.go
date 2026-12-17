package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/dataflow"
)

// balances sums the current rows of an AUTO CDC table, so a later record
// of an account takes its old amount out of the sum and adds the new one.
func balances(lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("balances", dyn.Storage(lake.storage))
	changes := pipeline.ReadFiles("changes", lake.landing, dyn.JSON)
	accounts := pipeline.AutoCDC("accounts", changes, dyn.Keys("id"), dyn.SequenceBy("seq"))
	pipeline.MaterializedView("totals", accounts.GroupBy("team").Agg(dyn.Sum("amount").As("total"), dyn.Avg("amount").As("mean")))
	return pipeline
}

// TestSumsFollowUpdatesExactly: the sums and means over a table that rows
// are replaced in are those of its rows, as a full refresh computes them,
// over restarts too. The first two teams are the ones that went wrong when
// a sum was a running float64.
func TestSumsFollowUpdatesExactly(t *testing.T) {
	lake := newLake(t)
	lake.drop(
		`{"id":1,"seq":1,"team":"small","amount":0.1}`, `{"id":2,"seq":1,"team":"small","amount":0.2}`,
		`{"id":3,"seq":1,"team":"big","amount":1e16}`, `{"id":4,"seq":1,"team":"big","amount":1.25}`,
		`{"id":5,"seq":1,"team":"over","amount":1e308}`, `{"id":6,"seq":1,"team":"over","amount":1e308}`)
	lake.mustRun(balances(lake))
	if got, _ := lake.rows("totals"); got["team=over:string total=Infinity:float mean=1e+308:float"] != 1 {
		t.Errorf("a sum out of range gives %v", got)
	}
	lake.drop(`{"id":1,"seq":2,"team":"small","amount":0.0}`, `{"id":3,"seq":2,"team":"big","amount":0.5}`,
		`{"id":6,"seq":2,"team":"over","amount":5.0}`)
	lake.mustRun(balances(lake))
	want := map[string]int64{
		"team=small:string total=0.2:float mean=0.1:float":      1,
		"team=big:string total=1.75:float mean=0.875:float":     1,
		"team=over:string total=1e+308:float mean=5e+307:float": 1,
	}
	if got, _ := lake.rows("totals"); !maps.Equal(got, want) {
		t.Errorf("totals = %v, want %v", got, want)
	}
	sameAs(t, lake, balances, "accounts", "totals")

	// A row that moves to another team, and one that comes late.
	lake.drop(`{"id":4,"seq":3,"team":"small","amount":1e-9}`, `{"id":3,"seq":1,"team":"big","amount":7.7}`)
	lake.mustRun(balances(lake))
	sameAs(t, lake, balances, "accounts", "totals")
}

// TestOlderSumStateAsksForAFullRefresh: the sums an older build saved are
// refused, the tables stay as they are, and a full refresh makes them exact.
func TestOlderSumStateAsksForAFullRefresh(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"seq":1,"team":"small","amount":0.1}`, `{"id":2,"seq":1,"team":"small","amount":0.2}`)
	lake.mustRun(balances(lake))

	// An older build wrote the groups with no mark before them.
	bucket := ckptBucket(t, lake.ckpt, "balances")
	commitKey := epochKey(commitsDir, latestManifest(t, lake.ckpt, "balances").Epoch, ".json")
	var record commitRecord
	if err := json.Unmarshal(readKey(t, bucket, commitKey), &record); err != nil {
		t.Fatal(err)
	}
	changed := 0
	for _, node := range record.State.Nodes {
		if node.Label != "group" {
			continue
		}
		for place := range node.Files {
			file := &node.Files[place]
			if file.Data != nil {
				file.Data = file.Data[2:]
			} else if err := bucket.Put(t.Context(), nodeKey(file.Epoch, node.ID), bytes.NewReader(readKey(t, bucket, nodeKey(file.Epoch, node.ID))[2:])); err != nil {
				t.Fatal(err)
			}
			file.Size -= 2
			changed++
		}
	}
	if changed == 0 {
		t.Fatal("the checkpoint holds no state of an aggregate")
	}
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Put(t.Context(), commitKey, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}

	before, _ := lake.rows("totals")
	lake.drop(`{"id":1,"seq":2,"team":"small","amount":0.0}`)
	if _, err := lake.run(balances(lake)); !errors.Is(err, dataflow.ErrStateFormat) || !strings.Contains(err.Error(), "full refresh") {
		t.Fatalf("older sums gave %v, want ErrStateFormat and a request for a full refresh", err)
	}
	if after, _ := lake.rows("totals"); !maps.Equal(after, before) {
		t.Errorf("the refused run changed the table from %v to %v", before, after)
	}
	refreshed := New(testOpts(lake.ckpt)...)
	if err := refreshed.Add(balances(lake), Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	if err := refreshed.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got, _ := lake.rows("totals"); got["team=small:string total=0.2:float mean=0.1:float"] != 1 {
		t.Errorf("after the full refresh the totals are %v", got)
	}
}

// TestIntegerSumOverflowStopsThePipeline: a sum that BIGINT cannot hold
// fails its epoch at once, names the group and the sum, and leaves the
// table at the last good version. The way out the error names works.
func TestIntegerSumOverflowStopsThePipeline(t *testing.T) {
	lake := newLake(t)
	totals := func(sum dyn.Agg) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("balances", dyn.Storage(lake.storage))
		changes := pipeline.ReadFiles("changes", lake.landing, dyn.JSON)
		pipeline.MaterializedView("totals", changes.GroupBy("team").Agg(sum.As("total")))
		return pipeline
	}
	lake.drop(`{"team":"a","amount":9000000000000000000}`, `{"team":"b","amount":1}`)
	lake.mustRun(totals(dyn.Sum("amount")))
	before, _ := lake.rows("totals")

	lake.drop(`{"team":"a","amount":9000000000000000000}`)
	_, err := lake.run(totals(dyn.Sum("amount")), Retries(3))
	if !errors.Is(err, dataflow.ErrSumOverflow) || retryable(err) {
		t.Fatalf("the run gave %v, want an overflow that is not retried", err)
	}
	for _, part := range []string{"sum(amount)", "18000000000000000000", "DOUBLE"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("the error %q does not say %q", err, part)
		}
	}
	if after, _ := lake.rows("totals"); !maps.Equal(after, before) {
		t.Errorf("the failed run changed the table from %v to %v", before, after)
	}

	lake.mustRun(totals(dyn.Sum(dyn.Col("amount").Cast(dyn.Float))))
	if got, _ := lake.rows("totals"); got["team=a:string total=1.8e+19:float"] != 1 {
		t.Errorf("the rounded sum is %v", got)
	}
}
