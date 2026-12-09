package replay

import "testing"

// TestScheduleHasEveryCase checks that the small schedule has each kind of
// disorder.
func TestScheduleHasEveryCase(t *testing.T) {
	g := NewGen(Small, 1)
	at := map[Delivery]int{}
	empty := 0
	for b, batch := range g.Schedule() {
		if len(batch) == 0 {
			empty++
		}
		for _, d := range batch {
			if _, dup := at[d]; dup {
				t.Errorf("%s delivered twice", d.Name())
			}
			at[d] = b
		}
	}
	var late, swapped, resent, fixFirst, lateUsers bool
	for d, b := range at {
		switch {
		case d.Kind == Views && d.Copy == 0 && b > d.Slot+1:
			late = true
		case d.Kind == Views && d.Copy == 0 && b < d.Slot:
			swapped = true
		case d.Copy > 0:
			resent = true
		case d.Kind == Fixes && b < at[Delivery{Views, d.Slot, 0}]:
			fixFirst = true
		case d.Kind == Users && b > d.Slot:
			lateUsers = true
		}
	}
	for s := range Small.Slots {
		for _, k := range []Kind{Views, Fixes, Users} {
			if _, ok := at[Delivery{k, s, 0}]; !ok {
				t.Errorf("slot %d: %s never delivered", s, k)
			}
		}
	}
	if !late || !swapped || !resent || !fixFirst || !lateUsers || empty < 2 {
		t.Errorf("late %v, swapped %v, resent %v, fix first %v, late users %v, empty batches %d", late, swapped, resent, fixFirst, lateUsers, empty)
	}
}
