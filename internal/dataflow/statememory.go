package dataflow

import (
	"reflect"
	"unsafe"
)

// What the operators' keyed state costs in memory.
//
// State in a spine is bounded, so its cost is what the spine was given.
// State in Go maps has no bound, and the only honest figure is a
// measurement. Counting every entry would cost a pass over the whole state
// each epoch, so a map is measured by a sample: its length is exact, and
// what one entry costs is the mean of a few. Go starts ranging over a map
// at a random place and spreads keys by their hash, so the first entries of
// a range are a fair sample.
//
// The figure is an estimate and may differ a little from one call to the
// next. It decides when an epoch may start (package membudget) and what a
// report says, and never what an epoch computes.

// memoryHolder is implemented by stateful nodes and stages that can say
// what their keyed state costs in memory, in bytes.
type memoryHolder interface {
	stateMemory() int64
}

// StateMemory returns about how many bytes of memory the keyed state of the
// graph's operators holds, with what they remember of the changes for the
// next checkpoint. Call it while no node steps: between epochs, or between two
// rounds of one. It costs a sample of each operator's state, whatever the
// state's size.
func (graph *Graph) StateMemory() int64 {
	var total int64
	for _, node := range graph.nodes {
		if holder, ok := innerOf(node).(memoryHolder); ok {
			total += holder.stateMemory()
		}
	}
	return total
}

func (join *JoinNode[L, R, K, O]) stateMemory() int64 {
	return join.left.memory() + join.right.memory() + join.log.memory()
}

// memory is what the log holds beside the state: the changes and their
// keys. The bytes they refer to are those of the rows in the state, and are
// counted there.
func (lg *joinLog[K, L, R]) memory() int64 {
	total := sliceBytes(lg.lkeys) + sliceBytes(lg.rkeys)
	for _, keys := range lg.lkeys {
		total += sliceBytes(keys)
	}
	for _, keys := range lg.rkeys {
		total += sliceBytes(keys)
	}
	for _, batch := range lg.left {
		total += sliceBytes(batch)
	}
	for _, batch := range lg.right {
		total += sliceBytes(batch)
	}
	return total
}

// sliceBytes is what the array of a slice holds, without what its elements
// refer to.
func sliceBytes[T any](list []T) int64 {
	var element T
	return int64(cap(list)) * int64(unsafe.Sizeof(element))
}

func (join *LookupJoinNode[L, R, K, O]) stateMemory() int64 {
	return join.right.memory() + join.log.memory()
}

func (semi *SemiJoinNode[T, U, K]) stateMemory() int64 {
	return semi.left.memory() + mapMemory(semi.right) + semi.rightRows.memory()
}

func (group *GroupNode[T, K, A, R, O]) stateMemory() int64 {
	return mapMemory(group.state) + keySetBytes(group.dirty.keys)
}

func (distinct *DistinctNode[T, K]) stateMemory() int64 {
	return mapMemory(distinct.state) + keySetBytes(distinct.dirty)
}

func (table *TableNode[I, O]) stateMemory() int64 {
	total := table.gates.memory()
	if holder, ok := table.stage.(memoryHolder); ok {
		total += holder.stateMemory()
	}
	return total
}

func (stage projectStage[I, M, O]) stateMemory() int64 {
	if holder, ok := stage.inner.(memoryHolder); ok {
		return holder.stateMemory()
	}
	return 0
}

func (stage *scd1[T, K]) stateMemory() int64 {
	total := sliceBytes(stage.dirty.keys)
	for index := range stage.state {
		total += stage.state[index].memory() + sliceBytes(stage.due[index].items)
	}
	return total
}

func (stage *scd2[T, K, O]) stateMemory() int64 {
	return stage.state.memory() + sliceBytes(stage.dirty.keys) + sliceBytes(stage.due.items)
}

func (state *gateState[T]) memory() int64 {
	if state == nil {
		return 0
	}
	var total int64
	for _, keys := range state.keys {
		total += mapMemory(keys)
	}
	return total
}

// memory implements keyIndex.
func (mapped index[K, T]) memory() int64 { return mapMemory(mapped) }

// memorySample is how many entries of a map, or elements of a slice, are
// looked at. A state smaller than that is measured whole.
const memorySample = 128

// mapMemory returns about what a map and all it refers to hold.
func mapMemory[K comparable, V any](entries map[K]V) int64 {
	if len(entries) == 0 {
		return 0
	}
	var looked, referred int64
	for key, value := range entries {
		referred += referredBytes(reflect.ValueOf(&key).Elem(), 0) + referredBytes(reflect.ValueOf(&value).Elem(), 0)
		if looked++; looked == memorySample {
			break
		}
	}
	var key K
	var value V
	return mapSlots(len(entries), int64(unsafe.Sizeof(key)+unsafe.Sizeof(value))) + int64(len(entries))*referred/looked
}

// keySetBytes is what a set of keys holds beside the state that has the
// same keys.
func keySetBytes[K comparable](keys map[K]struct{}) int64 {
	var key K
	return mapSlots(len(keys), int64(unsafe.Sizeof(key)))
}

// mapSlots is what the table of a Go map of that many entries costs. A map
// keeps a control byte beside each slot. It grows by doubling when seven
// slots of eight are taken, so on average about two thirds are.
func mapSlots(entries int, slot int64) int64 { return int64(entries) * (slot + 1) * 3 / 2 }

// referredDepth ends the walk of a value that refers to itself. The deepest
// state there is, the digits of an exact sum in an aggregate of a compiled
// plan, is ten steps down.
const referredDepth = 12

// referredBytes returns about what a value holds outside itself: the bytes
// of its strings and slices and of what it points to. It reads unexported
// fields too, so it works for every row and accumulator type.
func referredBytes(value reflect.Value, depth int) int64 {
	if depth > referredDepth {
		return 0
	}
	switch value.Kind() {
	case reflect.String:
		return allocated(int64(value.Len()))
	case reflect.Pointer:
		if value.IsNil() {
			return 0
		}
		return allocated(int64(value.Type().Elem().Size())) + referredBytes(value.Elem(), depth+1)
	case reflect.Interface:
		if value.IsNil() {
			return 0
		}
		held := value.Elem()
		if held.Kind() == reflect.Pointer {
			return referredBytes(held, depth+1) // the interface holds the pointer itself
		}
		return allocated(int64(held.Type().Size())) + referredBytes(held, depth+1)
	case reflect.Slice:
		return allocated(int64(value.Cap())*int64(value.Type().Elem().Size())) + elementBytes(value, depth)
	case reflect.Array:
		return elementBytes(value, depth)
	case reflect.Struct:
		var total int64
		for field := range value.NumField() {
			total += referredBytes(value.Field(field), depth+1)
		}
		return total
	case reflect.Map:
		// The maps inside a state find the rows that a slice beside them
		// holds, so what their keys refer to is counted there.
		kind := value.Type()
		return mapSlots(value.Len(), int64(kind.Key().Size()+kind.Elem().Size()))
	}
	return 0
}

// elementBytes is referredBytes for the elements of a slice or an array.
func elementBytes(value reflect.Value, depth int) int64 {
	count := value.Len()
	if count == 0 || !refers(value.Type().Elem()) {
		return 0
	}
	looked := min(count, memorySample)
	var total int64
	for place := range looked {
		// Spread over the slice: its ends may hold rows of another size.
		total += referredBytes(value.Index(place*count/looked), depth+1)
	}
	return total * int64(count) / int64(looked)
}

// refers reports whether a value of the type can hold memory outside
// itself.
func refers(kind reflect.Type) bool {
	switch kind.Kind() {
	case reflect.String, reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map, reflect.Struct, reflect.Array:
		return true
	}
	return false
}

// allocated is what the runtime sets aside for an object of that size: its
// size classes are 16 bytes apart for most small objects.
func allocated(size int64) int64 { return (size + 15) &^ 15 }
