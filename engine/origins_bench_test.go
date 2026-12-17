package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/storage"
)

// BenchmarkFileEpoch is one epoch over a new file. With a rule that drops
// rows nothing needs their places, and the epoch has to cost what it did
// before places were kept. With one that quarantines them it pays for them.
func BenchmarkFileEpoch(b *testing.B) {
	const rows = 20_000
	var content strings.Builder
	for index := range rows {
		fmt.Fprintf(&content, `{"id":%d,"user":"u%d","amount":%d}`+"\n", index, index%100, index%50)
	}
	for _, rule := range []struct {
		name   string
		policy dyn.Policy
	}{{"drop", dyn.Drop}, {"quarantine", dyn.Quarantine}} {
		b.Run(rule.name, func(b *testing.B) {
			b.SetBytes(int64(content.Len()))
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				ctx := context.Background()
				landing, lake := memURL("landing"), memURL("lake")
				bucket, err := storage.Open(ctx, landing)
				if err != nil {
					b.Fatal(err)
				}
				if err := bucket.Put(ctx, "one.json", strings.NewReader(content.String())); err != nil {
					b.Fatal(err)
				}
				pipeline := dyn.NewPipeline("bench", dyn.Storage(lake))
				orders := pipeline.ReadFiles("raw", landing, dyn.JSON).Where("id >= 0").Select("id", "user", "amount")
				pipeline.StreamingTable("orders", orders, dyn.Expect("has_amount", "amount > 0", rule.policy))
				engine := New(testOpts(memURL("ckpt"))...)
				if err := engine.Add(pipeline, Triggered()); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				if err := engine.Run(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
