package dataflow

import (
	"fmt"
	"slices"
	"strings"
	"unsafe"

	"github.com/uhstray-io/stream/internal/spine"
	"github.com/uhstray-io/stream/zset"
)

// A spine-backed index keeps the rows of every key in sorted immutable runs
// on local disk (internal/spine) and holds in memory only the write buffer,
// the block cache, and the bags of the keys it has read lately. The state
// may therefore be far larger than the memory the process may use, which is
// what phase 0 of the distributed compute plan is for.
//
// Reading a key costs a lookup in each run, so a key read many times in one
// epoch is read from disk once and kept in a bounded cache of bags. The
// cache never changes what the index answers: a bag it drops is read again
// from the spine, which holds every change, so the answer is the same
// whether the bag was cached or not. That is what lets the cache be sized
// from a memory budget without the output depending on the size.

// diskBag is the rows of one key of a spine-backed backend. The rows are in
// row-encoding order, which is the order a run holds them in, so that a
// bag's order depends on the rows alone: the same key holds the same rows
// in the same order whether the bag was just built from a batch or read
// back from disk after a restart.
type diskBag[T comparable] struct {
	rows  []zset.Change[T]
	encs  []string // encs[i] is the encoding of rows[i].Row
	total int64
	seen  uint64 // the Step that last wrote this bag; see stateCount
	// sorted is false while rows and encs are in the order changes
	// arrived. apply sets it again once it has reordered them, so that a
	// key touched many times in one epoch is sorted once, not once a row.
	sorted bool
	// pos finds a row while the bag is unsorted. It is built by apply and
	// dropped by sort, so a bag that is only read costs no map.
	pos map[string]int
	// charged is what the cache last counted the bag as.
	charged int64
}

// bagOverhead is what a cached bag costs beside its key and its rows: the
// bag itself and its place in the cache's map.
const bagOverhead = 192

// memory is what the bag holds, with a key of keyBytes bytes. A row and its
// encoding share their bytes, or the row is a number that fits its slot.
func (bag *diskBag[T]) memory(keyBytes int) int64 {
	total := bagOverhead + allocated(int64(keyBytes)) +
		int64(cap(bag.rows))*int64(unsafe.Sizeof(zset.Change[T]{})) + int64(cap(bag.encs))*16
	for _, encoded := range bag.encs {
		total += allocated(int64(len(encoded)))
	}
	return total
}

// find returns the place of the row with encoding enc, or -1.
func (bag *diskBag[T]) find(enc string) int {
	if bag.pos != nil {
		if place, ok := bag.pos[enc]; ok {
			return place
		}
		return -1
	}
	place, found := slices.BinarySearch(bag.encs, enc)
	if found {
		return place
	}
	return -1
}

// add changes the weight of the row with encoding enc by weight, and drops
// the row when its weight reaches zero. It leaves the bag unsorted.
func (bag *diskBag[T]) add(value T, enc string, weight int64) {
	if weight == 0 {
		return
	}
	if bag.pos == nil {
		bag.pos = make(map[string]int, len(bag.encs)+1)
		for place, held := range bag.encs {
			bag.pos[held] = place
		}
		bag.sorted = false
	}
	bag.total += weight
	place := bag.find(enc)
	if place < 0 {
		bag.rows = append(bag.rows, zset.Change[T]{Row: value, Weight: weight})
		bag.encs = append(bag.encs, enc)
		bag.pos[enc] = len(bag.encs) - 1
		return
	}
	bag.rows[place].Weight += weight
	if bag.rows[place].Weight != 0 {
		return
	}
	// Remove by moving the last row into the hole. The bag is sorted
	// again before it is read, so the hole does not show.
	last := len(bag.encs) - 1
	delete(bag.pos, enc)
	if place != last {
		bag.pos[bag.encs[last]] = place
	}
	bag.rows[place], bag.encs[place] = bag.rows[last], bag.encs[last]
	var zero zset.Change[T]
	bag.rows[last], bag.encs[last] = zero, ""
	bag.rows, bag.encs = bag.rows[:last], bag.encs[:last]
}

// sort puts the rows back into row-encoding order and drops the position
// map. Every read goes through it, so a bag is never seen out of order.
func (bag *diskBag[T]) sort() {
	if bag.sorted {
		return
	}
	order := make([]int, len(bag.encs))
	for place := range order {
		order[place] = place
	}
	slices.SortFunc(order, func(left, right int) int {
		switch {
		case bag.encs[left] < bag.encs[right]:
			return -1
		case bag.encs[left] > bag.encs[right]:
			return 1
		}
		return 0
	})
	sortedRows := make([]zset.Change[T], len(order))
	sortedEncs := make([]string, len(order))
	for place, from := range order {
		sortedRows[place], sortedEncs[place] = bag.rows[from], bag.encs[from]
	}
	bag.rows, bag.encs = sortedRows, sortedEncs
	bag.pos = nil
	bag.sorted = true
}

// spineIndex is a keyIndex whose rows live in a spine.
type spineIndex[K, T comparable] struct {
	store    *spine.Spine
	dir      string
	options  spine.Options
	groups   uint16
	keyCodec bytesCodec[K]
	rowCodec bytesCodec[T]
	copyKey  func(K) K // copies a key the cache keeps; nil keeps it as it is

	// hot and cold are the cache of bags. A miss in hot is looked for in
	// cold and moved up; when hot is full, cold is dropped and hot becomes
	// the new cold. Two generations keep the cache bounded and the keys of
	// the last epochs resident without a list to maintain.
	//
	// The bound is in bytes, not in bags: a key may hold one short row or
	// ten thousand wide ones. hotBytes and coldBytes are what the two
	// generations hold, and bagBudget what each of them may.
	hot, cold           map[K]*diskBag[T]
	hotBytes, coldBytes int64
	bagBudget           int64

	held     int64           // distinct keys the index holds
	saved    *spine.Manifest // the runs of the last checkpoint
	firstErr error
	changes  []spine.Change // scratch for a lookup
}

// newSpineIndex returns an index backed by store, caching bags in
// bagBudget bytes of memory. The caller has checked that K and T have byte
// codecs.
func newSpineIndex[K, T comparable](store *spine.Spine, groups uint16, keyCodec bytesCodec[K], rowCodec bytesCodec[T], bagBudget int64) *spineIndex[K, T] {
	return &spineIndex[K, T]{
		store: store, groups: groups,
		keyCodec: keyCodec, rowCodec: rowCodec, copyKey: keyCloner[K](),
		hot:       make(map[K]*diskBag[T]),
		bagBudget: bagBudget / 2, // two generations share the budget
	}
}

// memory implements keyIndex: what the spine was given, and the bags that
// are cached beside it.
func (backend *spineIndex[K, T]) memory() int64 {
	return backend.options.Footprint() + backend.hotBytes + backend.coldBytes
}

func (backend *spineIndex[K, T]) fail(err error) {
	if backend.firstErr == nil && err != nil {
		backend.firstErr = err
	}
}

func (backend *spineIndex[K, T]) err() error { return backend.firstErr }

func (backend *spineIndex[K, T]) keyCount() int { return int(backend.held) }

func (backend *spineIndex[K, T]) close() error { return backend.store.Close() }

// cached returns the bag of key if the cache holds it.
func (backend *spineIndex[K, T]) cached(key K) (*diskBag[T], bool) {
	if bag, ok := backend.hot[key]; ok {
		return bag, true
	}
	bag, ok := backend.cold[key]
	if ok {
		backend.keep(key, bag)
	}
	return bag, ok
}

// keep puts a bag in the cache, dropping the older generation when the
// newer one is full.
//
// The newest bag is kept whatever its size. A key whose rows alone are more
// than the budget has to be in memory to be read at all, and reading it
// from disk again for every row that joins it would never end.
func (backend *spineIndex[K, T]) keep(key K, bag *diskBag[T]) {
	bag.charged = bag.memory(len(backend.keyCodec.encode(key)))
	if len(backend.hot) > 0 && backend.hotBytes+bag.charged > backend.bagBudget {
		backend.turn()
	}
	backend.hot[ownKey(backend.copyKey, key)] = bag
	backend.hotBytes += bag.charged
}

// turn drops the older generation and starts a new one.
func (backend *spineIndex[K, T]) turn() {
	backend.cold, backend.coldBytes = backend.hot, backend.hotBytes
	backend.hot, backend.hotBytes = make(map[K]*diskBag[T], len(backend.cold)), 0
}

// recount counts a cached bag again after a batch changed its rows. A bag
// the cache has dropped in the meantime counts for nothing.
func (backend *spineIndex[K, T]) recount(key K, bag *diskBag[T]) {
	held := bag.memory(len(backend.keyCodec.encode(key)))
	grown := held - bag.charged
	switch {
	case backend.hot[key] == bag:
		backend.hotBytes += grown
	case backend.cold[key] == bag:
		backend.coldBytes += grown
	default:
		return
	}
	bag.charged = held
}

// trim brings the cache back within its budget. A batch makes the bags of
// its keys grow after they were cached, so it may leave far more than fits.
// Which bags go does not matter to any answer, only to what is read from
// disk again.
func (backend *spineIndex[K, T]) trim() {
	if backend.hotBytes+backend.coldBytes <= 2*backend.bagBudget {
		return
	}
	backend.cold, backend.coldBytes = nil, 0
	for key, bag := range backend.hot {
		if backend.hotBytes <= backend.bagBudget {
			return
		}
		delete(backend.hot, key)
		backend.hotBytes -= bag.charged
	}
}

// forget empties the cache.
func (backend *spineIndex[K, T]) forget() {
	backend.hot, backend.cold = make(map[K]*diskBag[T]), nil
	backend.hotBytes, backend.coldBytes = 0, 0
}

// load returns the bag of key, reading it from the spine when the cache
// does not hold it. The bag it returns is sorted.
func (backend *spineIndex[K, T]) load(key K) *diskBag[T] {
	if bag, cached := backend.cached(key); cached {
		bag.sort()
		return bag
	}
	encoded := backend.keyCodec.encode(key)
	found, err := backend.store.Get(spine.GroupOf(encoded, backend.groups), encoded)
	if err != nil {
		backend.fail(err)
		return &diskBag[T]{sorted: true}
	}
	bag := &diskBag[T]{
		rows:   make([]zset.Change[T], 0, len(found)),
		encs:   make([]string, 0, len(found)),
		sorted: true,
	}
	for _, change := range found {
		value, err := backend.rowCodec.decode(change.Row)
		if err != nil {
			backend.fail(fmt.Errorf("spine state of a key: %w", err))
			break
		}
		bag.rows = append(bag.rows, zset.Change[T]{Row: value, Weight: change.Weight})
		bag.encs = append(bag.encs, change.Row)
		bag.total += change.Weight
	}
	backend.keep(key, bag)
	return bag
}

// matching implements keyIndex: it reads every entry of the spine, write
// buffer and runs. An entry is decoded from the spine's memory for the
// test, and once more from a copy when the test accepts it, as the
// spine's memory is good only until the scan moves on.
func (backend *spineIndex[K, T]) matching(test func(T) bool) ([]K, zset.Batch[T]) {
	var keys []K
	var found zset.Batch[T]
	for entry, err := range backend.store.ScanAll() {
		if err != nil {
			backend.fail(err)
			return nil, nil
		}
		value, err := backend.rowCodec.decode(entry.Row)
		if err != nil {
			backend.fail(fmt.Errorf("spine state of a key: %w", err))
			return nil, nil
		}
		if !test(value) {
			continue
		}
		value, err = backend.rowCodec.decode(strings.Clone(entry.Row))
		if err != nil {
			backend.fail(fmt.Errorf("spine state of a key: %w", err))
			return nil, nil
		}
		key, err := backend.keyCodec.decode(strings.Clone(entry.Key))
		if err != nil {
			backend.fail(fmt.Errorf("spine key: %w", err))
			return nil, nil
		}
		keys = append(keys, key)
		found = append(found, zset.Change[T]{Row: value, Weight: entry.Weight})
	}
	return keys, found
}

// rows implements keyIndex.
func (backend *spineIndex[K, T]) rows(key K) []zset.Change[T] {
	return backend.load(key).rows
}

// total implements keyIndex.
func (backend *spineIndex[K, T]) total(key K) int64 { return backend.load(key).total }

// apply implements keyIndex. Every change is written to the spine and to
// the key's bag, so that a key read later in the same epoch sees it. The
// shape is replayIndexWith's: resolve each change's bag first, then apply
// the changes in order, then settle, so the counts do not depend on the
// order the changes arrived in. The spine copies every key into its write
// buffer, and the cache copies the ones it keeps whoever asks, so the
// caller's copyKey has nothing to add.
func (backend *spineIndex[K, T]) apply(counts *stateCount, _ func(K) K, keys []K, changes []zset.Change[T]) {
	if len(changes) == 0 {
		return
	}
	bags := make([]*diskBag[T], len(changes))
	// present records, for the first change of each key, whether the key
	// held rows before this batch, so that the count of keys stays exact.
	present := make([]bool, len(changes))
	first := make(map[K]int, len(changes))
	for place, change := range changes {
		key := keys[place]
		prior, held := first[key]
		var bag *diskBag[T]
		if held {
			bag = bags[prior]
		} else {
			// A key the index does not hold and a change that is a no-op
			// have nothing to do, exactly as backend.resolve decides.
			bag = backend.load(key)
			if len(bag.rows) == 0 {
				if change.Weight == 0 {
					continue
				}
				counts.made(&bag.seen)
			}
			first[key], present[place] = place, len(bag.rows) > 0
		}
		bags[place] = bag
		encoded := backend.rowCodec.encode(change.Row)
		bag.add(change.Row, encoded, change.Weight)
		keyEncoding := backend.keyCodec.encode(key)
		err := backend.store.Add(spine.Entry{
			Group:  spine.GroupOf(keyEncoding, backend.groups),
			Key:    keyEncoding,
			Row:    encoded,
			Weight: change.Weight,
		})
		if err != nil {
			backend.fail(err)
			return
		}
	}
	for place, bag := range bags {
		if bag == nil || first[keys[place]] != place {
			continue // each key settles once, place its first change
		}
		bag.sort()
		backend.recount(keys[place], bag)
		if len(bag.rows) > 0 {
			counts.wrote(&bag.seen)
			if !present[place] {
				backend.held++
			}
			continue
		}
		counts.vanished(&bag.seen)
		if present[place] {
			backend.held--
		}
	}
	backend.trim()
}

// checkpoint makes the index's runs durable place an epoch and records the
// manifest that names them. Snapshot writes that manifest afterwards, so a
// manifest that reaches the epoch's commit record never names a run the
// disk does not hold.
func (backend *spineIndex[K, T]) checkpoint(epoch uint64) error {
	if backend.firstErr != nil {
		return backend.firstErr
	}
	if err := backend.store.Checkpoint(epoch); err != nil {
		return err
	}
	backend.saved = backend.store.Manifest(epoch)
	return nil
}

// putSpineIndex writes the state of a spine-backed index: the run manifest
// of the epoch, and the number of keys it holds. The runs it names are
// already on disk and never change, so the manifest is the whole
// checkpoint and nothing is copied.
func putSpineIndex(dst *stateWriter, manifest *spine.Manifest, keys int64) {
	dst.uvarint(manifest.Epoch)
	dst.uvarint(uint64(manifest.Groups))
	dst.varint(keys)
	dst.count(len(manifest.Levels))
	for _, level := range manifest.Levels {
		dst.count(level.Level)
		dst.count(len(level.Runs))
		for _, run := range level.Runs {
			dst.str(run.File)
			dst.uvarint(uint64(run.Lo))
			dst.uvarint(uint64(run.Hi))
			dst.varint(run.Bytes)
			dst.varint(run.Entries)
		}
	}
}

// getSpineIndex reads what putSpineIndex wrote.
func getSpineIndex(src *stateReader) (*spine.Manifest, int64) {
	manifest := &spine.Manifest{Version: 1}
	manifest.Epoch = src.uvarint()
	manifest.Groups = int(src.uvarint())
	keys := src.varint()
	levels := src.count()
	for range levels {
		level := spine.Level{Level: src.count()}
		runs := src.count()
		for range runs {
			level.Runs = append(level.Runs, spine.RunRef{
				File:    src.str(),
				Lo:      int(src.uvarint()),
				Hi:      int(src.uvarint()),
				Bytes:   src.varint(),
				Entries: src.varint(),
			})
			if src.err != nil {
				return manifest, keys
			}
		}
		manifest.Levels = append(manifest.Levels, level)
	}
	return manifest, keys
}

// adopt replaces the index's state with the runs the manifest names.
func (backend *spineIndex[K, T]) adopt(manifest *spine.Manifest, keys int64) error {
	if err := backend.store.Close(); err != nil {
		return err
	}
	store, err := spine.OpenAt(backend.dir, backend.options, manifest)
	if err != nil {
		return err
	}
	backend.store, backend.held, backend.saved = store, keys, manifest
	backend.forget()
	backend.firstErr = nil
	return nil
}

// fill replaces the index's state with the rows of a map-backed index.
// This is what converting a checkpoint written without the spine costs: the
// whole state is read once and written into the spine's write buffer, which
// flushes to runs as it fills. It happens on the restore that turns the
// spine on, and never again.
func (backend *spineIndex[K, T]) fill(rows index[K, T]) error {
	backend.forget()
	backend.held, backend.saved = 0, nil
	for key, bag := range rows {
		if len(bag.rows) == 0 {
			continue
		}
		keyEncoding := backend.keyCodec.encode(key)
		group := spine.GroupOf(keyEncoding, backend.groups)
		for _, change := range bag.rows {
			entry := spine.Entry{
				Group:  group,
				Key:    keyEncoding,
				Row:    backend.rowCodec.encode(change.Row),
				Weight: change.Weight,
			}
			if err := backend.store.Add(entry); err != nil {
				return err
			}
		}
		backend.held++
	}
	return nil
}
