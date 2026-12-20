package dataflow

import (
	"context"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// cmpRows orders rows by their values, column by column.
func cmpRows(first, second row.Row) int {
	for index := range min(first.Len(), second.Len()) {
		if order := row.Compare(first.Get(index), second.Get(index)); order != 0 {
			return order
		}
	}
	return first.Len() - second.Len()
}

// TestTopOneMatchesReference feeds a top-one node random inserts and
// removals and checks, after every epoch, that the rows it has emitted
// add up to the row that sorts first for each key in what is present.
func TestTopOneMatchesReference(t *testing.T) {
	for _, onlyInserts := range []bool{false, true} {
		for seed := range uint64(10) {
			rng := rand.New(rand.NewPCG(seed, 3))
			graph := NewGraph("top", 1)
			source := graph.Add(NewSource[row.Row]("in", nil, nil))
			key := func(value row.Row) row.Row { return row.Make(value.Get(0)) }
			// The largest second value first, then the smallest third.
			order := func(first, second row.Row) int {
				if byValue := row.Compare(second.Get(1), first.Get(1)); byValue != 0 {
					return byValue
				}
				return cmpRows(first, second)
			}
			node := NewTopOne(source, key, order)
			if onlyInserts {
				node.OnlyInserts()
			}
			top := graph.Add(node)
			present := map[row.Row]int64{}
			emitted := map[row.Row]int64{}
			for epoch := range 30 {
				var batch zset.Batch[row.Row]
				for range rng.IntN(6) {
					value := row.Make(row.Int(rng.Int64N(4)), row.Int(rng.Int64N(5)), row.Int(rng.Int64N(3)))
					batch = append(batch, zset.Change[row.Row]{Row: value, Weight: 1})
					present[value]++
				}
				if !onlyInserts {
					for value, weight := range present {
						if weight > 0 && rng.IntN(4) == 0 {
							batch = append(batch, zset.Change[row.Row]{Row: value, Weight: -1})
							present[value]--
						}
					}
				}
				result, err := graph.Exec(context.Background(), map[NodeID]any{source: batch})
				if err != nil {
					t.Fatal(err)
				}
				out, _ := result.Output(top).(zset.Batch[row.Row])
				for _, change := range out {
					emitted[change.Row] += change.Weight
				}
				want := map[row.Row]int64{}
				best := map[row.Row]row.Row{}
				for value, weight := range present {
					if weight <= 0 {
						continue
					}
					if kept, found := best[key(value)]; !found || order(value, kept) < 0 {
						best[key(value)] = value
					}
				}
				for _, value := range best {
					want[value] = 1
				}
				for value, weight := range emitted {
					if weight == 0 {
						delete(emitted, value)
					}
				}
				if !sameBag(emitted, want) {
					t.Fatalf("only inserts %v, seed %d, epoch %d:\n got  %v\n want %v", onlyInserts, seed, epoch, emitted, want)
				}
			}
			if onlyInserts && node.StateSize() > 4 {
				t.Errorf("only inserts: %d keys kept", node.StateSize())
			}
			if onlyInserts {
				for _, group := range node.state {
					if len(group.rows.rows) != 1 {
						t.Fatalf("only inserts: a key keeps %d rows, want 1", len(group.rows.rows))
					}
				}
			}
		}
	}
}

func sameBag(got, want map[row.Row]int64) bool {
	if len(got) != len(want) {
		return false
	}
	for value, weight := range want {
		if got[value] != weight {
			return false
		}
	}
	return true
}

// TestTopOneOnlyInsertsRefusesARemoval checks that a node told that its
// input only inserts says so when a row is removed, rather than keeping a
// wrong row.
func TestTopOneOnlyInsertsRefusesARemoval(t *testing.T) {
	graph := NewGraph("top", 1)
	source := graph.Add(NewSource[row.Row]("in", nil, nil))
	whole := func(value row.Row) row.Row { return value }
	graph.Add(NewTopOne(source, whole, cmpRows).OnlyInserts())
	removal := zset.Batch[row.Row]{{Row: row.Make(row.Int(1)), Weight: -1}}
	_, err := graph.Exec(context.Background(), map[NodeID]any{source: removal})
	if err == nil || !strings.Contains(err.Error(), "only inserts") {
		t.Fatalf("got %v, want an error about an input that only inserts", err)
	}
}
