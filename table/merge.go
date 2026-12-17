package table

import (
	"context"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// Adding up more changes than memory holds.
//
// A merger is given changes in any order and returns each row once, with
// the sum of its weights. While they fit its limit it holds them. When they
// do not, it splits them into mergeFanout parts by a hash of the row's
// content and writes each part to staged files of its own. All the changes
// of one row are in one part, so the parts are then added up one after
// another, each by a merger that splits by the next digit of the hash if
// its part does not fit either.
//
// Every row is written once for each level of splitting, and a level
// divides what is left by mergeFanout, so the work grows with the rows and
// not with their square.
//
// Two things keep the parts from being uneven. Changes are added up before
// they are written, so a row that comes a million times takes the space of
// one. And different rows that share a digit of the hash differ in a later
// one.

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
)

// The two sides of a merger. What it returns is gained minus stored. A
// merger that only adds up has nothing on the second side.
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
	// parts holds the files of each part, nil until it first splits.
	parts [][mergeSides][]AddFile
	// distinct counts the rows of the gained side, each once.
	distinct int64
}

func (staged *Staged) newMerger(depth int) *merger {
	return &merger{staged: staged, limit: staged.holdLimit(), depth: depth}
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

// makeRoom brings what is held to half the limit or less: by adding equal
// rows up if that is enough, and else by writing it to the parts.
func (merge *merger) makeRoom(ctx context.Context) error {
	merge.size = 0
	for side := range merge.held {
		merge.held[side] = zset.Consolidate(merge.held[side])
		merge.size += heldSize(merge.held[side])
	}
	if merge.size <= merge.limit/2 {
		return nil
	}
	if merge.depth >= mergeDepth {
		merge.limit = 2 * merge.size // nothing is left to split by
		return nil
	}
	return merge.split(ctx)
}

// split writes what is held to the files of its parts.
func (merge *merger) split(ctx context.Context) error {
	if merge.parts == nil {
		merge.parts = make([][mergeSides][]AddFile, mergeFanout)
	}
	for side, held := range merge.held {
		merge.held[side] = nil
		var sizes [mergeFanout]int
		digits := make([]uint8, len(held))
		for index := range held {
			digits[index] = merge.digit(held[index].Row)
			sizes[digits[index]]++
		}
		for part := range mergeFanout {
			if sizes[part] == 0 {
				continue
			}
			changes := make(zset.Batch[row.Row], 0, sizes[part])
			for index := range held {
				if int(digits[index]) == part {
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
	}
	merge.size = 0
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
// before those of the stored one, as long as the merger never split. After
// a split they come a part at a time. The order depends on the rows and the
// limit alone.
func (merge *merger) finish(ctx context.Context, emit func(zset.Batch[row.Row]) error) error {
	if merge.parts == nil {
		gained := zset.Consolidate(merge.held[gainedSide])
		merge.distinct = int64(len(gained))
		for _, change := range merge.held[storedSide] {
			gained = append(gained, zset.Change[row.Row]{Row: change.Row, Weight: -change.Weight})
		}
		if len(merge.held[storedSide]) > 0 {
			gained = zset.Consolidate(gained)
		}
		merge.held, merge.size = [mergeSides]zset.Batch[row.Row]{}, 0
		if len(gained) == 0 {
			return nil
		}
		return emit(gained)
	}
	if err := merge.split(ctx); err != nil { // what is still held
		return err
	}
	for index := range merge.parts {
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
		merge.distinct += part.distinct
	}
	return nil
}

// eachFileBatch calls use with the changes of one data file, a block at a
// time, read against schema as readRowFiles does.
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
