package swarm

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
)

func slotsOf(pipelines map[string]int) []Slot {
	var slots []Slot
	for pipeline, count := range pipelines {
		for number := range count {
			slots = append(slots, Slot{Pipeline: pipeline, Number: number})
		}
	}
	slices.SortFunc(slots, compareSlots)
	return slots
}

func workerNames(count int) []WorkerID {
	var workers []WorkerID
	for index := range count {
		workers = append(workers, WorkerID(fmt.Sprintf("worker-%02d", index)))
	}
	return workers
}

// unevenness returns why an assignment is not balanced, or "".
func unevenness(slots []Slot, owners map[Slot]WorkerID, workers []WorkerID) string {
	counts := map[string]map[WorkerID]int{"": {}} // "" holds the totals
	for _, slot := range slots {
		if !slices.Contains(workers, owners[slot]) {
			return fmt.Sprintf("%v is on %q, which is not a worker", slot, owners[slot])
		}
		if counts[slot.Pipeline] == nil {
			counts[slot.Pipeline] = map[WorkerID]int{}
		}
		counts[slot.Pipeline][owners[slot]]++
		counts[""][owners[slot]]++
	}
	for pipeline, count := range counts {
		least, most := len(slots), 0
		for _, worker := range workers {
			least, most = min(least, count[worker]), max(most, count[worker])
		}
		if most-least > 1 {
			return fmt.Sprintf("pipeline %q: between %d and %d slots on a worker", pipeline, least, most)
		}
	}
	return ""
}

func moved(slots []Slot, before, after map[Slot]WorkerID) (count int) {
	for _, slot := range slots {
		if before[slot] != after[slot] {
			count++
		}
	}
	return count
}

func TestBalanceIsEvenAndStable(t *testing.T) {
	for seed := range uint64(400) {
		random := rand.New(rand.NewPCG(seed, 1))
		pipelines := map[string]int{}
		for number := range 1 + random.IntN(6) {
			pipelines[fmt.Sprintf("pipeline-%d", number)] = 1 + random.IntN(20)
		}
		slots, all := slotsOf(pipelines), workerNames(10)
		owners := map[Slot]WorkerID{}
		// Any set of workers may follow any other.
		for range 10 {
			var workers []WorkerID
			for _, worker := range all {
				if random.IntN(2) == 0 {
					workers = append(workers, worker)
				}
			}
			if len(workers) == 0 {
				continue
			}
			owners = balance(slots, owners, workers)
			if problem := unevenness(slots, owners, workers); problem != "" {
				t.Fatalf("seed %d: %s", seed, problem)
			}
			if again := balance(slots, owners, workers); !maps.Equal(again, owners) {
				t.Fatalf("seed %d: a balanced assignment was changed", seed)
			}
		}
	}
}

// Both shapes that matter: one pipeline in many slots (E3), and many whole
// pipelines (F5).
func TestBalanceMovesNoMoreThanItMust(t *testing.T) {
	single := map[string]int{}
	for number := range 64 {
		single[fmt.Sprintf("pipeline-%02d", number)] = 1
	}
	for name, pipelines := range map[string]map[string]int{"one pipeline": {"orders": 64}, "whole pipelines": single} {
		slots := slotsOf(pipelines)
		for count := 2; count <= 20; count++ {
			workers := workerNames(count)
			before := balance(slots, nil, workers)

			lost := slices.Delete(slices.Clone(workers), count/2, count/2+1)
			after := balance(slots, before, lost)
			for _, slot := range slots {
				if before[slot] != workers[count/2] && before[slot] != after[slot] {
					t.Errorf("%s, %d workers: losing one moved %v off a worker that is still there", name, count, slot)
				}
			}

			more := workerNames(count + 1)
			if got, want := moved(slots, before, balance(slots, before, more)), len(slots)/(count+1); got != want {
				t.Errorf("%s, %d workers: adding one moved %d slots, want %d", name, count, got, want)
			}
		}
	}
}

func TestBalanceWithoutWorkers(t *testing.T) {
	if wanted := balance(slotsOf(map[string]int{"orders": 3}), nil, nil); len(wanted) != 0 {
		t.Fatalf("got %v, want nothing", wanted)
	}
}

func BenchmarkBalance(b *testing.B) {
	slots, workers := slotsOf(map[string]int{"orders": 4096}), workerNames(100)
	owners := balance(slots, nil, workers)
	b.Run("unchanged", func(b *testing.B) {
		for b.Loop() {
			balance(slots, owners, workers)
		}
	})
	b.Run("one lost", func(b *testing.B) {
		for b.Loop() {
			balance(slots, owners, workers[1:])
		}
	})
}
