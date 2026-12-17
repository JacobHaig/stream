package swarm

import "slices"

// layout is an assignment while it is being balanced. Workers are indices
// into a sorted list.
type layout struct {
	slots []Slot
	owner []int // by slot
	// fresh marks the slots that had no owner to begin with. Moving one of
	// them costs nothing.
	fresh []bool
	total []int            // slots by worker
	count map[string][]int // slots by pipeline and worker
}

// balance says which worker each slot belongs on. Slots must be sorted by
// compareSlots and workers must be sorted. current holds where each slot is
// now; a slot whose worker is not in workers counts as free.
//
// In the result, the numbers of slots any two workers have differ by at most
// one, in total and for each pipeline. Within that it leaves slots where
// they are, because the new worker of a slot has to load the slot's state.
// A balanced assignment comes back unchanged. The result depends on nothing
// but the arguments.
func balance(slots []Slot, current map[Slot]WorkerID, workers []WorkerID) map[Slot]WorkerID {
	wanted := make(map[Slot]WorkerID, len(slots))
	if len(workers) == 0 {
		return wanted
	}
	plan := &layout{slots: slots, owner: make([]int, len(slots)), fresh: make([]bool, len(slots)),
		total: make([]int, len(workers)), count: map[string][]int{}}
	for index, slot := range slots {
		if plan.count[slot.Pipeline] == nil {
			plan.count[slot.Pipeline] = make([]int, len(workers))
		}
		worker, found := slices.BinarySearch(workers, current[slot])
		if !found {
			plan.fresh[index] = true
			continue
		}
		plan.put(index, worker)
	}
	for index := range slots {
		if plan.fresh[index] {
			plan.put(index, plan.emptiest(slots[index].Pipeline))
		}
	}
	for first := 0; first < len(slots); {
		pipeline := slots[first].Pipeline
		plan.spread(pipeline)
		for first < len(slots) && slots[first].Pipeline == pipeline {
			first++
		}
	}
	plan.level()
	for index, slot := range slots {
		wanted[slot] = workers[plan.owner[index]]
	}
	return wanted
}

func (plan *layout) put(index, worker int) {
	plan.owner[index] = worker
	plan.total[worker]++
	plan.count[plan.slots[index].Pipeline][worker]++
}

func (plan *layout) move(index, worker int) {
	from := plan.owner[index]
	plan.total[from]--
	plan.count[plan.slots[index].Pipeline][from]--
	plan.put(index, worker)
}

// emptiest returns the worker with the fewest slots of a pipeline, and of
// those the one with the fewest slots in all.
func (plan *layout) emptiest(pipeline string) int {
	count, best := plan.count[pipeline], 0
	for worker := range count {
		if count[worker] < count[best] || count[worker] == count[best] && plan.total[worker] < plan.total[best] {
			best = worker
		}
	}
	return best
}

// fullest is the opposite of emptiest.
func (plan *layout) fullest(pipeline string) int {
	count, best := plan.count[pipeline], 0
	for worker := range count {
		if count[worker] > count[best] || count[worker] == count[best] && plan.total[worker] > plan.total[best] {
			best = worker
		}
	}
	return best
}

// spread evens out one pipeline over the workers.
func (plan *layout) spread(pipeline string) {
	count := plan.count[pipeline]
	for {
		from, onto := plan.fullest(pipeline), plan.emptiest(pipeline)
		if count[from]-count[onto] <= 1 {
			return
		}
		plan.move(plan.pick(from, func(slot Slot) bool { return slot.Pipeline == pipeline }), onto)
	}
}

// level evens out the totals. It moves a slot only of a pipeline that the
// fuller worker has more of, so a pipeline that was spread evenly stays so.
// There always is one, because the fuller worker has more slots in all.
func (plan *layout) level() {
	for {
		from, onto := 0, 0
		for worker, total := range plan.total {
			if total > plan.total[from] {
				from = worker
			}
			if total < plan.total[onto] {
				onto = worker
			}
		}
		if plan.total[from]-plan.total[onto] <= 1 {
			return
		}
		plan.move(plan.pick(from, func(slot Slot) bool {
			count := plan.count[slot.Pipeline]
			return count[from] > count[onto]
		}), onto)
	}
}

// pick returns a slot of a worker that may be moved, a fresh one if it can.
func (plan *layout) pick(worker int, movable func(Slot) bool) int {
	found := -1
	for index, slot := range plan.slots {
		if plan.owner[index] != worker || !movable(slot) {
			continue
		}
		if plan.fresh[index] {
			return index
		}
		if found < 0 {
			found = index
		}
	}
	return found
}
