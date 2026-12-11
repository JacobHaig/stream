package dataflow

import (
	"io"
	"testing"

	"github.com/uhstray-io/stream/row"
)

// TestSnapshotAllocationsDoNotGrowWithKeys: writing a state snapshot must
// cost a few allocations whatever the number of keys. A codec's put takes
// a pointer through a function value, so anything whose address is taken
// at a call site escapes to the heap; a key or an entry of the loop would
// escape once per key, and these states hold millions of keys.
//
// The check is a slope: four times the keys must not cost anything like
// four times the allocations.
func TestSnapshotAllocationsDoNotGrowWithKeys(t *testing.T) {
	perKey := func(keys int) float64 {
		operator := newSCD1(func(incoming row.Row) row.Row { return incoming }, func(row.Row) int64 { return 1 }, func(row.Row) bool { return false })
		operator.reset(keys)
		var builder row.Builder
		for i := range keys {
			builder.Reset()
			builder.SetInt(0, int64(i))
			builder.SetString(1, "a name long enough not to be free")
			built := builder.Row()
			operator.state[operator.shardOf(built)][built] = scd1Entry[row.Row]{Row: built, Seq: int64(i)}
		}
		allocs := testing.AllocsPerRun(3, func() {
			if err := operator.snapshot(io.Discard); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("%6d keys: %.0f allocations, %.4f per key", keys, allocs, allocs/float64(keys))
		return allocs
	}
	small, large := perKey(2_000), perKey(8_000)
	// Six thousand more keys may cost a few hundred more allocations
	// (the write buffer grows), never thousands.
	if large-small > 1_000 {
		t.Errorf("2,000 keys cost %.0f allocations and 8,000 cost %.0f: the snapshot allocates per key", small, large)
	}
}
