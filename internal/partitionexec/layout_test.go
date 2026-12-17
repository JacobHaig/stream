package partitionexec

import (
	"errors"
	"testing"

	"github.com/uhstray-io/stream/row"
)

// TestEvenCoversEverySlot checks the even layouts, and that the slots of all
// partitions are consecutive ranges of key groups without a gap.
func TestEvenCoversEverySlot(t *testing.T) {
	for _, slots := range []int{1, 3, 7, 16, 100, Groups} {
		for partitions := 1; partitions <= 17; partitions++ {
			layout, err := Even(slots, partitions)
			if err != nil {
				t.Fatal(err)
			}
			next := 0
			for partition, owned := range layout.Owners {
				if len(owned) < slots/partitions || len(owned) > slots/partitions+1 {
					t.Errorf("%d slots on %d partitions: partition %d owns %d", slots, partitions, partition, len(owned))
				}
				for _, slot := range owned {
					if slot != next {
						t.Fatalf("%d slots on %d partitions: slot %d follows %d", slots, partitions, slot, next-1)
					}
					next++
				}
			}
		}
		sizes := make([]int, slots)
		last := 0
		for group := range Groups {
			slot := slotOf(uint16(group), slots)
			if slot < last || slot > last+1 || slot >= slots {
				t.Fatalf("%d slots: group %d is in slot %d, after slot %d", slots, group, slot, last)
			}
			// The first group of a slot is its bound, rounded up.
			if first := (slot*Groups + slots - 1) / slots; group < first {
				t.Fatalf("%d slots: group %d is in slot %d, which starts at %d", slots, group, slot, first)
			}
			sizes[slot]++
			last = slot
		}
		for slot, size := range sizes {
			if size < Groups/slots || size > Groups/slots+1 {
				t.Errorf("%d slots: slot %d has %d groups", slots, slot, size)
			}
		}
	}
}

func TestLayoutsThatAreWrong(t *testing.T) {
	wrong := map[string]Layout{
		"no slots":      {},
		"too many":      {Slots: Groups + 1},
		"no owner":      {Slots: 3, Owners: [][]int{{0}, {2}}},
		"two owners":    {Slots: 2, Owners: [][]int{{0, 1}, {1}}},
		"twice":         {Slots: 2, Owners: [][]int{{0, 1, 1}}},
		"past the end":  {Slots: 2, Owners: [][]int{{0, 1, 2}}},
		"below nothing": {Slots: 2, Owners: [][]int{{-1, 0, 1}}},
	}
	for name, layout := range wrong {
		if err := layout.check(); !errors.Is(err, ErrLayout) {
			t.Errorf("%s: check gave %v", name, err)
		}
	}
	for _, partitions := range []int{0, -1} {
		if _, err := Even(4, partitions); !errors.Is(err, ErrLayout) {
			t.Errorf("%d partitions gave %v", partitions, err)
		}
	}
	if _, err := Even(-1, 2); !errors.Is(err, ErrLayout) {
		t.Errorf("-1 slots gave %v", err)
	}
	if layout, err := Even(0, 3); err != nil || layout.Slots != DefaultSlots {
		t.Errorf("no slots gave %v, %v", layout, err)
	}
}

// TestGroupsAreStable holds the key groups of some keys. State on disk is
// split by them, so they must be the same in every process and on every
// architecture, for ever. The wanted numbers were worked out by another program: FNV-1a 64
// of the row's encoding, modulo Groups.
func TestGroupsAreStable(t *testing.T) {
	keys := map[string]struct {
		key  row.Row
		want uint16
	}{
		"nothing": {row.Row{}, 805},
		"one":     {rowOf(1), 3249},
		"two":     {rowOf(nil, "a"), 3344},
		"text":    {rowOf("person-7"), 1642},
	}
	for name, sample := range keys {
		if got := groupOf(sample.key); got != sample.want {
			t.Errorf("%s is in group %d, want %d", name, got, sample.want)
		}
	}
}
