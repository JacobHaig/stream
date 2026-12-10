package engine

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/typedtest"
)

var shopRows = []Item{{SKU: "a", Qty: 1}, {SKU: "b", Qty: 2}, {SKU: "c", Qty: 3}}

// runShop runs one pipeline called name over shopRows, into the same lake
// and the same checkpoints root every time. A pipeline's offsets are keyed
// by its name, so a run under a new name reads the rows from the start
// again: that is what used to duplicate them in the table.
func runShop(t *testing.T, storage, ckpt, name string, opts ...PipelineOption) error {
	t.Helper()
	src := typedtest.NewSource[Item]("items")
	for _, it := range shopRows {
		src.Insert(it)
	}
	p := typed.NewPipeline(name, typed.Storage(storage))
	p.StreamingTable("t", p.Read[Item](src))
	e := New(testOpts(ckpt)...)
	e.Add(p, Triggered(), opts...)
	return e.Run(t.Context())
}

func wantShopRows(t *testing.T, storage, what string, copies int64) {
	t.Helper()
	want := map[Item]int64{}
	for _, it := range shopRows {
		want[it] = copies
	}
	equalMaps(t, what, contents[Item](t, loc(storage, "t")), want)
}

// TestRenamedPipelineIsRefused: the same lake and checkpoints root with the
// pipeline renamed used to take the table from 3 rows to 6 with no error.
// Now the run fails with a ForeignTableError and the table is untouched.
func TestRenamedPipelineIsRefused(t *testing.T) {
	storage, ckpt := memURL("s"), memURL("ckpt")
	if err := runShop(t, storage, ckpt, "shop"); err != nil {
		t.Fatalf("first run: %v", err)
	}
	wantShopRows(t, storage, "after shop", 1)

	err := runShop(t, storage, ckpt, "shop_renamed")
	var fe *ForeignTableError
	if !errors.As(err, &fe) {
		t.Fatalf("renamed run = %v, want a *ForeignTableError", err)
	}
	if fe.Pipeline != "shop_renamed" || fe.Owner != "shop" || fe.Table != "t" || fe.Location != loc(storage, "t") {
		t.Errorf("error fields = %+v", fe)
	}
	for _, want := range []string{"shop_renamed", "shop", "AdoptTables", "FullRefresh"} {
		if !strings.Contains(fe.Error(), want) {
			t.Errorf("message does not name %q: %s", want, fe.Error())
		}
	}
	wantShopRows(t, storage, "after the refused run", 1)
}

// TestAdoptTablesTakesOver: AdoptTables is the way out for a rename that is
// meant. The run proceeds, and from its first commit the table is the new
// pipeline's, so later runs need the option no more.
func TestAdoptTablesTakesOver(t *testing.T) {
	storage, ckpt := memURL("s"), memURL("ckpt")
	if err := runShop(t, storage, ckpt, "shop"); err != nil {
		t.Fatalf("first run: %v", err)
	}
	// The adopting run reads its own source, which holds the same rows.
	// Taking the table over is not a reset, so those rows land again: what
	// AdoptTables promises is that the run proceeds, not that it dedupes.
	if err := runShop(t, storage, ckpt, "shop_renamed", AdoptTables()); err != nil {
		t.Fatalf("adopting run: %v", err)
	}
	// With no new data, a plain run under the new name now works, and adds
	// nothing: the table is the renamed pipeline's own.
	src := typedtest.NewSource[Item]("items")
	p := typed.NewPipeline("shop_renamed", typed.Storage(storage))
	p.StreamingTable("t", p.Read[Item](src))
	e := New(testOpts(ckpt)...)
	e.Add(p, Triggered())
	if err := e.Run(t.Context()); err != nil {
		t.Fatalf("run after adopting: %v", err)
	}
	wantShopRows(t, storage, "after adopting", 2)
}

// TestFullRefreshAfterRename: the other way out. The refresh drops the
// table before anything is written, so the rename has nothing to clash
// with and the data is rebuilt once.
func TestFullRefreshAfterRename(t *testing.T) {
	storage, ckpt := memURL("s"), memURL("ckpt")
	if err := runShop(t, storage, ckpt, "shop"); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if err := runShop(t, storage, ckpt, "shop_renamed", FullRefresh()); err != nil {
		t.Fatalf("refreshed run: %v", err)
	}
	wantShopRows(t, storage, "after a full refresh", 1)
}

// TestTableWithoutPipelineIsAdopted: a table written before commits
// recorded a pipeline name still loads, and is written without complaint.
// The check only refuses a name that is there and differs.
func TestTableWithoutPipelineIsAdopted(t *testing.T) {
	st, ckpt := memURL("s"), memURL("ckpt")
	if err := runShop(t, st, ckpt, "shop"); err != nil {
		t.Fatalf("first run: %v", err)
	}
	dropPipelineField(t, loc(st, "t"))
	if err := runShop(t, st, ckpt, "shop_renamed"); err != nil {
		t.Fatalf("run over a table with no pipeline name: %v", err)
	}
	wantShopRows(t, st, "after the run", 2)
}

// dropPipelineField rewrites a table's commit log the way a table written
// by an older version looks: the writer id has no "pipeline".
func dropPipelineField(t *testing.T, location string) {
	t.Helper()
	b, err := storage.Open(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	for info, err := range b.List(t.Context(), "_log/") {
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasSuffix(info.Key, ".json") {
			continue
		}
		rc, err := b.Open(t.Context(), info.Key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		var c map[string]any
		if err := json.Unmarshal(data, &c); err != nil {
			t.Fatal(err)
		}
		w, ok := c["writer"].(map[string]any)
		if !ok {
			continue
		}
		delete(w, "pipeline")
		out, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Put(t.Context(), info.Key, strings.NewReader(string(out))); err != nil {
			t.Fatal(err)
		}
	}
}
