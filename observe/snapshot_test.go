package observe

import (
	"testing"
	"time"
)

func TestTableMetricsWindow(t *testing.T) {
	sampler := NewSampler(nil, time.Second, 3)
	now := time.Now()
	for index, offset := range []time.Duration{0, -time.Second, time.Second} {
		sampler.SampleTable(now.Add(offset), "shop", "orders", TableStats{Versions: int64(index + 1)})
	}
	points := sampler.Snapshot(now, now).Tables[0].Points
	if len(points) != 2 || points[0].Version != 1 || points[1].Version != 3 {
		t.Fatalf("window = %+v", points)
	}
	points[0].Version = 42
	if sampler.Snapshot(now, now).Tables[0].Points[0].Version != 1 {
		t.Fatal("snapshot changed sampler history")
	}
	if empty := sampler.Snapshot(now, now.Add(time.Hour)).Tables[0].Points; empty == nil || len(empty) != 0 {
		t.Fatalf("empty window = %#v", empty)
	}
}
