package table

import (
	"context"
	"slices"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// Adding up more changes than memory holds.
//
// A merger is given changes in any order and returns each row once, with
// the sum of its weights. While they fit its limit it holds them. When they
// do not, it divides them into mergeFanout parts by a hash of the row's
// content and writes as many of the parts as it has to, each to staged files
// of its own. It goes on holding the others. All the changes of one row are
// in one part, so the parts that were written are added up at the end one
// after another, each by a merger that divides by the next digit of the hash
// if its part does not fit either.
//
// A row is written at most once for each level of dividing, and a level
// divides what is left by mergeFanout, so the work grows with the rows and
// not with their square. Rows that fit are not written at all.
//
// Two things keep the parts from being uneven. Changes are added up before
// they are written, so a row that comes a million times takes the space of
// one. And different rows that share a digit of the hash differ in a later
// one.
//
// A table is compared with its new contents in the same way. The new
// contents come first. The stored rows then go past those that are held, and
// one that is there too only lowers a weight. So what a comparison holds is
// the new contents and the difference, and a stored row is written only if
// the part it is in was.

const (
	// mergeFanout is how many parts a merger splits into.
	mergeFanout = 16
	mergeDigit  = 4 // the bits of the hash that choose one of them
	// mergeDepth is how many digits the hash has. Rows that are equal in
	// all of them are held however many there are.
	mergeDepth = 64 / mergeDigit
	// changeOverhead is what a held change takes beside its content: its
	// weight and string header, and its place in the index that adds
	// equal rows up.
	changeOverhead = 48
	// mostHeld keeps the places of the changes held within a rowIndex.
	mostHeld = changeOverhead << 30
)

// The two sides of a merger. What it returns is gained minus stored. All of
// the gained side is added before any of the stored one. A merger that only
// adds up has nothing on the second side.
const (
	gainedSide = iota
	storedSide
	mergeSides
)

type merger struct {
	staged *Staged
	limit  int64 // the bytes it holds before it splits
	depth  int   // how many digits of the hash its rows share

	held [mergeSides]zset.Batch[row.Row]
	size int64
	// index finds the gained rows that are held, from the first stored row
	// on. Their weights are then net of the stored rows so far, and the
	// stored side holds only rows that are not among them.
	index  *rowIndex
	places []int32 // what index found, kept to be used again
	// kept is how many parts are held, the first ones. The others are in
	// files, with what came since they were last written still held.
	kept  int
	parts [mergeFanout][mergeSides][]AddFile
	// distinct counts the rows of the gained side, each once: those of the
	// first counted parts, and at the end all of them. Some of those may
	// have been cancelled, and written, since they were counted.
	distinct int64
	counted  int
}

func (staged *Staged) newMerger(depth int) *merger {
	return &merger{staged: staged, limit: min(staged.holdLimit(), mostHeld), depth: depth, kept: mergeFanout}
}

func heldSize(changes zset.Batch[row.Row]) int64 {
	var size int64
	for index := range changes {
		size += int64(len(changes[index].Row.Encoding())) + changeOverhead
	}
	return size
}

// add takes in changes of one side. It copies them, so the caller keeps
// its batch.
func (merge *merger) add(ctx context.Context, side int, changes zset.Batch[row.Row]) error {
	if side == storedSide {
		if merge.index == nil {
			if err := merge.addGainedUp(ctx); err != nil {
				return err
			}
			merge.index = newRowIndex(merge.held[gainedSide])
		}
		changes = merge.cancel(changes)
	}
	for len(changes) > 0 {
		// A batch may be larger than the limit, so it is taken in as much
		// at a time as there is room for, and at least one row.
		taken := 0
		for taken < len(changes) && merge.size <= merge.limit {
			merge.size += heldSize(changes[taken : taken+1])
			taken++
		}
		merge.held[side] = append(merge.held[side], changes[:taken]...)
		changes = changes[taken:]
		if merge.size > merge.limit {
			if err := merge.makeRoom(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

// cancel takes stored rows out of the gained ones that are held, and returns
// those that are not among them.
func (merge *merger) cancel(stored zset.Batch[row.Row]) (absent zset.Batch[row.Row]) {
	gained := merge.held[gainedSide]
	if len(gained) == 0 {
		return stored
	}
	merge.places = slices.Grow(merge.places[:0], len(stored))[:len(stored)]
	merge.index.find(stored, merge.places)
	for index, place := range merge.places {
		if place < 0 {
			absent = append(absent, stored[index])
			continue
		}
		gained[place].Weight -= stored[index].Weight
	}
	return absent
}

// addGainedUp makes the held rows of the gained side different from each
// other, once all of them are there, and counts those of the parts it keeps.
func (merge *merger) addGainedUp(ctx context.Context) error {
	merge.held[gainedSide] = zset.Consolidate(merge.held[gainedSide])
	if err := merge.spill(ctx, merge.limit); err != nil {
		return err
	}
	merge.distinct, merge.counted = int64(len(merge.held[gainedSide])), merge.kept
	return nil
}

// dropCancelled drops the gained rows that the stored ones took out, and
// with them the index. A row that comes after it counts all the same: it is
// absent then, and its weight stands alone.
func (merge *merger) dropCancelled() {
	merge.held[gainedSide] = slices.DeleteFunc(merge.held[gainedSide], func(change zset.Change[row.Row]) bool { return change.Weight == 0 })
	merge.held[storedSide] = zset.Consolidate(merge.held[storedSide])
	merge.index = nil
}

// makeRoom brings what is held well below the limit: by adding equal rows
// up if that is enough, and else by writing parts of it.
func (merge *merger) makeRoom(ctx context.Context) error {
	comparing, enough := merge.index != nil, merge.limit/2
	if comparing {
		// The stored rows still to come mostly take out what is held.
		enough = merge.limit - merge.limit/4
		merge.dropCancelled()
	} else {
		merge.held[gainedSide] = zset.Consolidate(merge.held[gainedSide])
	}
	merge.size = heldSize(merge.held[gainedSide]) + heldSize(merge.held[storedSide])
	if merge.size > enough {
		if merge.depth >= mergeDepth {
			merge.limit = 2 * merge.size // nothing is left to divide by
		} else if err := merge.spill(ctx, enough); err != nil {
			return err
		}
	}
	if comparing {
		merge.index = newRowIndex(merge.held[gainedSide])
	}
	return nil
}

// spill writes what is held of the parts that are in files, and then of as
// many more as it takes to hold no more than enough.
func (merge *merger) spill(ctx context.Context, enough int64) error {
	merge.size = heldSize(merge.held[gainedSide]) + heldSize(merge.held[storedSide])
	if merge.kept == mergeFanout && merge.size <= enough {
		return nil
	}
	var digits [mergeSides][]uint8
	var counts [mergeSides][mergeFanout]int
	var sizes [mergeFanout]int64
	for side, held := range merge.held {
		digits[side] = make([]uint8, len(held))
		for index := range held {
			digit := merge.digit(held[index].Row)
			digits[side][index] = digit
			counts[side][digit]++
			sizes[digit] += heldSize(held[index : index+1])
		}
	}
	for part := mergeFanout - 1; part >= 0 && (part >= merge.kept || merge.size > enough); part-- {
		merge.kept = min(merge.kept, part)
		merge.size -= sizes[part]
	}
	for side, held := range merge.held {
		for part := merge.kept; part < mergeFanout; part++ {
			if counts[side][part] == 0 {
				continue
			}
			changes := make(zset.Batch[row.Row], 0, counts[side][part])
			for index := range held {
				if int(digits[side][index]) == part {
					changes = append(changes, held[index])
				}
			}
			// With no schema the rows are stored as they are. A stored row
			// that is still an Int must not turn into the Float it is
			// compared with (see Staged.settleContents).
			// They are deleted before the commit, so they are never synced.
			file, _, err := merge.staged.write(storage.BestEffort(ctx), nil, changes)
			if err != nil {
				return err
			}
			if file.Rows > 0 {
				merge.parts[part][side] = append(merge.parts[part][side], file)
			}
		}
		left := 0
		for index := range held {
			if int(digits[side][index]) < merge.kept {
				held[left] = held[index]
				left++
			}
		}
		clear(held[left:])
		merge.held[side] = held[:left]
	}
	return nil
}

func (merge *merger) digit(content row.Row) uint8 {
	// FNV mixes its last bytes into the low bits only, so the hash is
	// finished (as MurmurHash3 does) before its digits are taken.
	hash := contentHash(content)
	hash = (hash ^ hash>>33) * 0xff51afd7ed558ccd
	hash = (hash ^ hash>>33) * 0xc4ceb9fe1a85ec53
	hash ^= hash >> 33
	return uint8(hash >> (mergeDigit * merge.depth) & (mergeFanout - 1))
}

// finish calls emit with the sum, in batches that hold no row twice between
// them. The merger cannot be used again.
//
// Rows come in the order they were first added, those of the gained side
// before those of the stored one, as long as the merger wrote no part. Else
// the parts it held come first, in that order, and then one part after
// another. The order depends on the rows and the limit alone.
func (merge *merger) finish(ctx context.Context, emit func(zset.Batch[row.Row]) error) error {
	if merge.index == nil {
		if err := merge.addGainedUp(ctx); err != nil {
			return err
		}
	} else {
		merge.dropCancelled()
		if err := merge.spill(ctx, merge.limit); err != nil {
			return err
		}
	}
	sum := merge.held[gainedSide]
	for _, change := range merge.held[storedSide] {
		sum = append(sum, zset.Change[row.Row]{Row: change.Row, Weight: -change.Weight})
	}
	merge.held, merge.size = [mergeSides]zset.Batch[row.Row]{}, 0
	if len(sum) > 0 {
		if err := emit(sum); err != nil {
			return err
		}
	}
	for index := merge.kept; index < mergeFanout; index++ {
		part := merge.staged.newMerger(merge.depth + 1)
		for side, files := range merge.parts[index] {
			for _, file := range files {
				if err := merge.staged.writer.s.eachFileBatch(ctx, file, nil, func(changes zset.Batch[row.Row]) error {
					return part.add(ctx, side, changes)
				}); err != nil {
					return err
				}
				merge.staged.drop(ctx, file.Path)
			}
		}
		if err := part.finish(ctx, emit); err != nil {
			return err
		}
		if index >= merge.counted {
			merge.distinct += part.distinct
		}
	}
	return nil
}

// eachFileBatch calls use with the changes of one data file, a block at a
// time, read against schema as readRowFiles does. use may keep the rows, but
// not the batch: the next one is read into it.
func (store *store) eachFileBatch(ctx context.Context, addFile AddFile, schema *row.Schema, use func(zset.Batch[row.Row]) error) error {
	file, err := store.b.Open(ctx, addFile.Path)
	if err != nil {
		return store.errorf("data file %s: %w", addFile.Path, err)
	}
	defer file.Close()
	counted := &countingReader{reader: file}
	var changes int64
	var refused error
	err = eachRowBlock(ctx, counted, func(batch zset.Batch[row.Row]) error {
		changes += int64(len(batch))
		batch, _ = widenInts(schema, batch)
		refused = use(batch)
		return refused
	})
	if refused != nil {
		return refused
	}
	if err != nil {
		return store.errorf("data file %s: %w", addFile.Path, err)
	}
	return store.checkAdd(addFile, changes, counted.bytesRead)
}
