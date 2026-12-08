package dataflow

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// joinRows builds n rows (user, value) over users distinct users, as the
// left side of the medallion's join holds them.
func joinRows(rng *rand.Rand, n, users int) zset.Batch[row.Row] {
	b := make(zset.Batch[row.Row], n)
	for i := range b {
		u := rng.IntN(users)
		b[i] = zset.Change[row.Row]{Row: row.Make(row.String(fmt.Sprintf("user-%07d", u)), row.Int(int64(i)), row.String("desktop")), Weight: 1}
	}
	return b
}

// savedJoin returns the label, full snapshot and deltas of a join whose
// left side got full rows and then deltas batches of delta rows each.
func savedJoin(tb testing.TB, full, deltas, delta, users int) (string, []byte, [][]byte) {
	rng := rand.New(rand.NewPCG(1, 2))
	key := func(r row.Row) row.Row { return row.Make(r.Get(0)) }
	g := NewGraph("bench", 1)
	l := g.Add(NewSource[row.Row]("l", nil, nil))
	r := g.Add(NewSource[row.Row]("r", nil, nil))
	j := g.Add(NewJoin(InnerJoin, l, r, key, key, func(a, b row.Row) row.Row { return a }, nil, nil))
	ctx := context.Background()
	if _, err := g.Exec(ctx, map[NodeID]any{l: joinRows(rng, full, users)}); err != nil {
		tb.Fatal(err)
	}
	var buf bytes.Buffer
	if err := g.SnapshotNode(j, &buf, false); err != nil {
		tb.Fatal(err)
	}
	g.Snapshotted(j)
	fullB := bytes.Clone(buf.Bytes())
	var ds [][]byte
	for range deltas {
		if _, err := g.Exec(ctx, map[NodeID]any{l: joinRows(rng, delta, users)}); err != nil {
			tb.Fatal(err)
		}
		buf.Reset()
		if err := g.SnapshotNode(j, &buf, true); err != nil {
			tb.Fatal(err)
		}
		g.Snapshotted(j)
		ds = append(ds, bytes.Clone(buf.Bytes()))
	}
	return g.Node(j).Label(), fullB, ds
}

// BenchmarkRestoreJoin restores the left index of a join as large as the
// medallion's (850k rows over 100k keys) from a full snapshot and a chain
// of 16 deltas of 8.5k rows.
func BenchmarkRestoreJoin(b *testing.B) {
	label, full, deltas := savedJoin(b, 850_000, 16, 8_500, 100_000)
	key := func(r row.Row) row.Row { return row.Make(r.Get(0)) }
	b.ReportAllocs()
	for b.Loop() {
		g := NewGraph("bench", 1)
		l := g.Add(NewSource[row.Row]("l", nil, nil))
		r := g.Add(NewSource[row.Row]("r", nil, nil))
		j := g.Add(NewJoin(InnerJoin, l, r, key, key, func(a, b row.Row) row.Row { return a }, nil, nil))
		if err := g.RestoreNode(j, label, bytes.Clone(full), deltas...); err != nil {
			b.Fatal(err)
		}
	}
}
