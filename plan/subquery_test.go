package plan

import (
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Compare across several resets of the scratch index. Each key loses
// one of its two copies, and the next occurrence can cancel it entirely.
func TestNarrowSubqueryChanges(t *testing.T) {
	var batch, want zset.Batch[row.Row]
	for index := range 12000 {
		key := row.Int(int64(index))
		batch = append(batch, zset.Change[row.Row]{Row: row.Make(key, row.Int(1)), Weight: 2}, zset.Change[row.Row]{Row: row.Make(key, row.Int(2)), Weight: -1})
		if index%2 == 0 {
			batch = append(batch, zset.Change[row.Row]{Row: row.Make(key, row.Int(3)), Weight: -1})
		} else {
			want = append(want, zset.Change[row.Row]{Row: row.Make(key), Weight: 1})
		}
	}
	got := narrowChanges(batch, []int{0, absent})
	if !slices.Equal(got, want) {
		t.Fatalf("projected weights or order changed: got %d rows, want %d", len(got), len(want))
	}
}
