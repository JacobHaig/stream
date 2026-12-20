package dataflow

import (
	"bytes"
	"cmp"
	"fmt"
	"io"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// An AUTO CDC table of SCD type 1 whose merge rules do not depend on the
// order of the events keeps one row per key, not the key's events
// (ADR-0048). The rules are: keep the value of the row (target.c), the
// greatest or the least of the row's value and the event's (GREATEST or
// LEAST of target.c and source.c), and, for a column with no rule, the
// value of the newest event. Over a set of events, each such column is a
// function of the set alone: the value of its first event, the value of
// its last event, or the greatest or least of all. So a late event can be
// put in its place without the events around it:
//
//   - after the last event: merge(row, event), as in sequence order;
//   - before the first event: merge(event, row), since the event's value
//     is now the first and the row keeps the last and the extreme;
//   - between them: merge(merge(row, event), row), which takes the
//     extreme with the event and keeps every other column of the row.
//
// Two things a set of events alone does not give are left out, and the
// planner uses the stage only without them: a delete (a late delete in
// the middle of a row would need the events after it) and a rule of
// another kind. The order of events is their sequence, then their content
// (order): two different events with one sequence both count, in the
// order of their content, and an event equal to one already taken in
// changes nothing. So the row is a function of the set of events, however
// they are split into updates.

// SCD1FoldStage returns the stage of an SCD type 1 table with merge rules
// that do not depend on the order of the events, and no delete rule: one
// row per key, the fold of its events. order sorts events with the same
// sequence; it must be a total order on T. merge must be a pure function
// whose rules are of the kinds above. current builds an output row from
// a folded row.
func SCD1FoldStage[T, K, O comparable](key func(T) K, seq func(T) int64, order func(left, right T) int, merge func(target, source T) T, current func(T) O) Stage[T, O] {
	return &cdcFold[T, K, O]{key: key, seq: seq, order: order, merge: merge, current: current, hash: hasher[K]()}
}

// foldKey is the state of one key: the folded row of its events, and
// the first and the last of them, which say where a new event goes.
type foldKey[T any] struct {
	Row, First, Last T
}

type cdcFold[T, K, O comparable] struct {
	key     func(T) K
	seq     func(T) int64
	order   func(left, right T) int
	merge   func(target, source T) T
	current func(T) O
	hash    func(K) uint64
	state   keyTable[K, foldKey[T]]
	store   keyStore[K]  // the keys the state took from a batch
	dirty   dirtyKeys[K] // keys changed since the last snapshot
	counts  stateCount   // what the last step did to the keys
}

// compare orders two events: by sequence, then by content.
func (stage *cdcFold[T, K, O]) compare(left, right T) int {
	if bySeq := cmp.Compare(stage.seq(left), stage.seq(right)); bySeq != 0 {
		return bySeq
	}
	return stage.order(left, right)
}

// add folds one event into a key's state. It returns false when the
// event changes nothing: it is the first or the last event already.
func (stage *cdcFold[T, K, O]) add(state *foldKey[T], event T) bool {
	afterLast := stage.compare(event, state.Last)
	beforeFirst := stage.compare(event, state.First)
	switch {
	case afterLast == 0 || beforeFirst == 0:
		return false
	case afterLast > 0:
		state.Row, state.Last = stage.merge(state.Row, event), event
	case beforeFirst < 0:
		state.Row, state.First = stage.merge(event, state.Row), event
	default:
		state.Row = stage.merge(stage.merge(state.Row, event), state.Row)
	}
	return true
}

func (stage *cdcFold[T, K, O]) step(in zset.Batch[T]) (zset.Batch[O], error) {
	stage.counts.begin()
	keys, events := groupEvents(in, stage.key)
	var out zset.Batch[O]
	for _, key := range keys {
		hash := stage.hash(key)
		place := stage.state.find(hash, key)
		var next foldKey[T]
		fresh := events[key]
		start := 0
		if place >= 0 {
			next = stage.state.at(place).value
		} else {
			next = foldKey[T]{Row: fresh[0], First: fresh[0], Last: fresh[0]}
			start = 1
		}
		changed := place < 0
		for _, event := range fresh[start:] {
			if stage.add(&next, event) {
				changed = true
			}
		}
		if !changed {
			continue
		}
		if place >= 0 {
			old := stage.state.at(place).value.Row
			if old == next.Row {
				stage.state.at(place).value = next
				stage.counts.changed()
				stage.dirty.add(stage.state.at(place).key, stage.state.size())
				continue
			}
			out = append(out, zset.Change[O]{Row: stage.current(old), Weight: -1})
		} else {
			place = stage.state.add(hash, stage.store.add(key), foldKey[T]{})
		}
		out = append(out, zset.Change[O]{Row: stage.current(next.Row), Weight: 1})
		entry := stage.state.at(place)
		entry.value = next
		stage.counts.changed()
		stage.dirty.add(entry.key, stage.state.size())
	}
	return zset.Consolidate(out), nil
}

func (stage *cdcFold[T, K, O]) stateful() bool { return true }
func (stage *cdcFold[T, K, O]) stateSize() int { return stage.state.size() }

// stateChanges returns the keys the last step changed, new keys included.
// No delete is possible, so a key is never taken out.
func (stage *cdcFold[T, K, O]) stateChanges() (updated, removed int64) {
	return stage.counts.changes()
}

func (stage *cdcFold[T, K, O]) stateMemory() int64 {
	return stage.state.memory() + sliceBytes(stage.dirty.keys)
}

func (stage *cdcFold[T, K, O]) rowKeys() []func(row.Row) row.Row { return rowKeyFuncs(stage.key) }

// foldStateVersion is the first state version that has this layout. A
// state of an earlier version is that of the stage that keeps every
// event (cdcMerge), which the same table had before ADR-0048: it is
// refused, never read as rows.
const foldStateVersion = 4

// snapshot writes, per key, the folded row, the first event and the last.
func (stage *cdcFold[T, K, O]) snapshot(writer io.Writer) error {
	keyCodec, ok1 := codecOf[K]()
	rowCodec, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		all := make(map[K]foldKey[T], stage.state.size())
		for entry := range stage.state.entries() {
			all[entry.key] = entry.value
		}
		return encodeState(writer, all)
	}
	state := newStateWriter(writer)
	state.count(stage.state.size())
	for entry := range stage.state.entries() {
		putFold(state, &entry.key, &entry.value, keyCodec, rowCodec)
	}
	return state.close()
}

func putFold[T, K any](writer *stateWriter, key *K, value *foldKey[T], keyCodec codec[K], rowCodec codec[T]) {
	keyCodec.put(writer, key)
	rowCodec.put(writer, &value.Row)
	rowCodec.put(writer, &value.First)
	rowCodec.put(writer, &value.Last)
}

func (stage *cdcFold[T, K, O]) restore(reader io.Reader) error {
	saved, err := readState(reader)
	if err != nil {
		return err
	}
	if isBinaryState(saved) {
		stage.reset(0)
		err = stage.read(saved)
	} else {
		var all map[K]foldKey[T]
		if err = decodeState(bytes.NewReader(saved), &all); err == nil {
			stage.reset(len(all))
			for key, value := range all {
				stage.state.put(stage.hash(key), key, value)
			}
		}
	}
	if err != nil {
		return err
	}
	stage.dirty.clear()
	return nil
}

// reset empties the state, with room for about count keys.
func (stage *cdcFold[T, K, O]) reset(count int) {
	stage.state, stage.store = keyTable[K, foldKey[T]]{}, keyStore[K]{}
	if count > 0 {
		stage.state.reserve(count)
	}
}

// read reads a binary state or delta into the state.
func (stage *cdcFold[T, K, O]) read(saved []byte) error {
	keyCodec, ok1 := codecOf[K]()
	rowCodec, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return fmt.Errorf("%w: binary state for AUTO CDC of %T", ErrStateFormat, *new(T))
	}
	reader, err := newStateReader(saved)
	if err != nil {
		return err
	}
	if reader.version < foldStateVersion {
		return fmt.Errorf("%w: version %d holds the events of each key, and this table now keeps one row per key (version %d)",
			ErrStateFormat, reader.version, foldStateVersion)
	}
	count := reader.count()
	if stage.state.size() == 0 {
		stage.reset(count)
	}
	for range count {
		key := keyCodec.get(reader)
		value := foldKey[T]{Row: rowCodec.get(reader), First: rowCodec.get(reader), Last: rowCodec.get(reader)}
		if reader.err != nil {
			break
		}
		stage.state.put(stage.hash(key), key, value)
	}
	return reader.done()
}

// deltas implements deltaStage: the stage saves deltas when its types
// have a binary codec.
func (stage *cdcFold[T, K, O]) deltas() deltaNode {
	if !hasCodecs[K, T]() {
		return nil
	}
	return stage
}

// snapshotDelta writes the keys changed since the last snapshot, in the
// form of a full snapshot: restoreDelta sets them.
func (stage *cdcFold[T, K, O]) snapshotDelta(writer io.Writer) error {
	if stage.dirty.all {
		return stage.snapshot(writer)
	}
	keyCodec, _ := codecOf[K]()
	rowCodec, _ := codecOf[T]()
	keys := stage.dirty.unique()
	state := newStateWriter(writer)
	state.count(len(keys))
	for index := range keys {
		place := stage.state.find(stage.hash(keys[index]), keys[index])
		putFold(state, &keys[index], &stage.state.at(place).value, keyCodec, rowCodec)
	}
	return state.close()
}

func (stage *cdcFold[T, K, O]) restoreDelta(reader io.Reader) error {
	saved, err := readState(reader)
	if err != nil {
		return err
	}
	return stage.read(saved)
}

func (stage *cdcFold[T, K, O]) clearDelta() { stage.dirty.clear() }

// CompareRows is a total order on rows, for SCD1FoldStage: column by
// column with row.Compare, then the shorter row first, then by text for
// two rows that row.Compare cannot tell apart (such as 0.0 and -0.0).
func CompareRows(left, right row.Row) int {
	for index := range min(left.Len(), right.Len()) {
		if order := row.Compare(left.Get(index), right.Get(index)); order != 0 {
			return order
		}
	}
	if order := cmp.Compare(left.Len(), right.Len()); order != 0 || left == right {
		return order
	}
	return cmp.Compare(left.String(), right.String())
}
