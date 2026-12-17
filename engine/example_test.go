package engine_test

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/typedtest"
)

type sale struct {
	Shop   string `json:"shop"`
	Amount int64  `json:"amount"`
}

func shopOf(s sale) string                     { return s.Shop }
func amountOf(s sale) int64                    { return s.Amount }
func totalOf(kv typed.KV[string, int64]) int64 { return kv.Value }

func Example() {
	ctx := context.Background()
	sales := typedtest.NewSource[sale]("sales")
	sales.Insert(sale{"north", 10}, sale{"south", 5}, sale{"north", 7})

	// Pipeline "shops": a streaming table and a materialized view.
	shops := typed.NewPipeline("shops", typed.Storage("mem://example/shops"))
	all := shops.StreamingTable("sales", shops.Read(sales))
	shops.MaterializedView("per_shop", all.GroupBy(shopOf).Sum(amountOf))

	// Pipeline "report" reads the per_shop table of "shops", so the engine
	// runs it after "shops".
	report := typed.NewPipeline("report", typed.Storage("mem://example/report"))
	perShop := report.Read(table.Source[typed.KV[string, int64]]("per_shop", "mem://example/shops/per_shop"))
	report.MaterializedView("total", perShop.GroupBy(func(typed.KV[string, int64]) string { return "all" }).Sum(totalOf))

	e := engine.New(engine.Checkpoints("mem://example/_checkpoints"), engine.Logger(slog.New(slog.DiscardHandler)))
	e.Add(shops, engine.Triggered())
	e.Add(report, engine.Triggered())
	if err := e.Run(ctx); err != nil {
		fmt.Println(err)
		return
	}
	total, _ := table.ReadTyped[typed.KV[string, int64]](ctx, "mem://example/report/total")
	for value, copies := range total.Rows() {
		for range copies {
			fmt.Printf("%+v\n", value)
		}
	}
	for _, s := range e.Status() {
		fmt.Println(s.Pipeline, s.State, s.LastEpoch, s.Upstreams)
	}
	// Output:
	// {Key:all Value:22}
	// shops completed 1 []
	// report completed 1 [shops]
}
