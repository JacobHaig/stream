package partitionexec

import (
	"errors"
	"fmt"

	"github.com/uhstray-io/stream/internal/spine"
	"github.com/uhstray-io/stream/row"
)

// Groups is the number of key groups. It is the number the spine orders its
// runs by, so that a run covers whole slots.
const Groups = spine.DefaultGroups

// DefaultSlots is the number of slots of a pipeline that does not name one.
const DefaultSlots = 16

// ErrLayout is returned (wrapped) for a layout that does not give every slot
// exactly one owner.
var ErrLayout = errors.New("partitionexec: invalid layout")

// Layout says which partition runs which slots.
type Layout struct {
	// Slots is the number of slots. It is fixed for the life of a
	// checkpoint.
	Slots int
	// Owners lists the slots of each partition. The slots of a partition
	// need not be next to each other, and it may have none.
	Owners [][]int
}

// Even returns the layout that gives each partition an equal share of the
// slots, or one slot more or less. No slots means DefaultSlots.
func Even(slots, partitions int) (Layout, error) {
	if slots == 0 {
		slots = DefaultSlots
	}
	if partitions < 1 {
		return Layout{}, fmt.Errorf("%w: %d partitions", ErrLayout, partitions)
	}
	layout := Layout{Slots: slots, Owners: make([][]int, partitions)}
	for slot := range max(slots, 0) {
		owner := slot * partitions / slots
		layout.Owners[owner] = append(layout.Owners[owner], slot)
	}
	return layout, layout.check()
}

// check returns an error unless every slot has exactly one owner.
func (layout Layout) check() error {
	if layout.Slots < 1 || layout.Slots > Groups {
		return fmt.Errorf("%w: %d slots, want 1 to %d", ErrLayout, layout.Slots, Groups)
	}
	owned := make([]bool, layout.Slots)
	left := layout.Slots
	for partition, slots := range layout.Owners {
		for _, slot := range slots {
			if slot < 0 || slot >= layout.Slots {
				return fmt.Errorf("%w: partition %d owns slot %d of %d", ErrLayout, partition, slot, layout.Slots)
			}
			if owned[slot] {
				return fmt.Errorf("%w: slot %d has two owners", ErrLayout, slot)
			}
			owned[slot] = true
			left--
		}
	}
	if left > 0 {
		return fmt.Errorf("%w: %d slots have no owner", ErrLayout, left)
	}
	return nil
}

// groupOf returns the key group of a key.
func groupOf(key row.Row) uint16 { return spine.GroupOf(key.Encoding(), Groups) }

// slotOf returns the slot that a key group belongs to. Slot number slot owns
// the groups from ceil(slot*Groups/slots) up to the first of the next one.
func slotOf(group uint16, slots int) int { return int(group) * slots / Groups }
