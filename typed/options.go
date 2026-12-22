package typed

import (
	"fmt"

	"github.com/uhstray-io/stream/internal/dataflow"
)

// Option configures a table. Options are checked by Pipeline.Build: an
// option whose row type does not match the table, or that does not apply to
// the table's kind, is reported there.
//
// Table options: Expect, Location, ExportTo. AUTO CDC options (AutoCDC and
// AutoCDCHistory only): Key, SequenceBy, DeleteWhen, OnUpdate,
// SequenceWatermark.
type Option interface {
	describe() string
}

// Policy is what a table does with a row that fails an expectation.
type Policy int

// The expectation policies.
const (
	// Warn keeps the row and counts it as failed.
	Warn Policy = Policy(dataflow.Warn)
	// Drop removes the row and counts it as failed.
	Drop Policy = Policy(dataflow.Drop)
	// Fail stops the epoch with an *ExpectationError; nothing of the epoch
	// is committed.
	Fail Policy = Policy(dataflow.Fail)
)

// String returns "warn", "drop" or "fail".
func (p Policy) String() string { return dataflow.Policy(p).String() }

// Expect adds a named rule that every row entering the table must follow.
// For AUTO CDC tables the rule applies to the change events. The policy says
// what happens to a row that fails the rule: Warn keeps it, Drop removes it,
// Fail stops the epoch. The engine logs the pass and fail counts of every
// expectation for every epoch.
func Expect[T any](name string, check func(T) bool, policy Policy) Option {
	return expectOption[T]{name: name, check: check, policy: policy}
}

type expectOption[T any] struct {
	name   string
	check  func(T) bool
	policy Policy
}

func (o expectOption[T]) describe() string {
	return fmt.Sprintf("Expect(%q) for rows of type %s", o.name, typeName[T]())
}

// Location stores the table at url instead of the pipeline's Storage
// location.
func Location(url string) Option { return locationOption(url) }

type locationOption string

func (o locationOption) describe() string { return fmt.Sprintf("Location(%q)", string(o)) }

// ExportTo adds an extra target: every delta of the table is also committed
// to sink. It can be given more than once. For AutoCDCHistory the sink
// receives Versioned rows.
func ExportTo[T any](sink Sink[T]) Option { return exportOption[T]{sink: sink} }

type exportOption[T any] struct{ sink Sink[T] }

func (o exportOption[T]) describe() string {
	return fmt.Sprintf("ExportTo for rows of type %s", typeName[T]())
}

// Key sets the key of an AUTO CDC table (required): events with equal keys
// describe the same entity.
func Key[T, K comparable](key func(T) K) Option { return keyOption[T, K]{key: key} }

type keyOption[T, K comparable] struct{ key func(T) K }

func (o keyOption[T, K]) describe() string {
	return fmt.Sprintf("Key for rows of type %s", typeName[T]())
}

// cdcKey is the Key option seen without its key type: it builds the AUTO CDC
// stage, which needs K. floor is the watermark on the sequence, nil when
// the table declares none (SequenceWatermark).
type cdcKey[T comparable] interface {
	Option
	valid() bool
	scd1(seq func(T) int64, del func(T) bool, floor func() (int64, bool)) dataflow.Stage[T, T]
	scd2(seq func(T) int64, del func(T) bool, floor func() (int64, bool)) dataflow.Stage[T, Versioned[T]]
	scd1Merge(seq func(T) int64, del func(T) bool, merge func(target, source T) T, floor func() (int64, bool)) dataflow.Stage[T, T]
	scd2Merge(seq func(T) int64, del func(T) bool, merge func(target, source T) T, floor func() (int64, bool)) dataflow.Stage[T, Versioned[T]]
}

func (o keyOption[T, K]) valid() bool { return o.key != nil }

func (o keyOption[T, K]) scd1(seq func(T) int64, del func(T) bool, floor func() (int64, bool)) dataflow.Stage[T, T] {
	if floor != nil {
		return dataflow.BoundedSCD1Stage(o.key, seq, del, nil, floor)
	}
	return dataflow.SCD1Stage(o.key, seq, del, nil)
}

func (o keyOption[T, K]) scd2(seq func(T) int64, del func(T) bool, floor func() (int64, bool)) dataflow.Stage[T, Versioned[T]] {
	if floor != nil {
		return dataflow.BoundedSCD2Stage(o.key, seq, del, newVersion[T], floor)
	}
	return dataflow.SCD2Stage(o.key, seq, del, newVersion[T])
}

func (o keyOption[T, K]) scd1Merge(seq func(T) int64, del func(T) bool, merge func(target, source T) T, floor func() (int64, bool)) dataflow.Stage[T, T] {
	if floor != nil {
		return dataflow.BoundedSCD1MergeStage(o.key, seq, del, merge, identity[T], floor)
	}
	return dataflow.SCD1MergeStage(o.key, seq, del, merge, identity[T])
}

func (o keyOption[T, K]) scd2Merge(seq func(T) int64, del func(T) bool, merge func(target, source T) T, floor func() (int64, bool)) dataflow.Stage[T, Versioned[T]] {
	if floor != nil {
		return dataflow.BoundedSCD2MergeStage(o.key, seq, del, merge, newVersion[T], floor)
	}
	return dataflow.SCD2MergeStage(o.key, seq, del, merge, newVersion[T])
}

func newVersion[T any](row T, from, to int64, current bool) Versioned[T] {
	return Versioned[T]{Row: row, ValidFrom: from, ValidTo: to, Current: current}
}

// SequenceBy sets the ordering of the events of an AUTO CDC table
// (required): per key, events apply in increasing sequence order, whatever
// order they arrive in.
func SequenceBy[T any](seq func(T) int64) Option { return sequenceOption[T]{seq: seq} }

type sequenceOption[T any] struct{ seq func(T) int64 }

func (o sequenceOption[T]) describe() string {
	return fmt.Sprintf("SequenceBy for rows of type %s", typeName[T]())
}

// DeleteWhen marks the events of an AUTO CDC table that delete their key.
// Without it, every event is an insert or update.
func DeleteWhen[T any](isDelete func(T) bool) Option { return deleteOption[T]{isDelete: isDelete} }

type deleteOption[T any] struct{ isDelete func(T) bool }

func (o deleteOption[T]) describe() string {
	return fmt.Sprintf("DeleteWhen for rows of type %s", typeName[T]())
}

// OnUpdate gives an AUTO CDC table a merge rule (SQL ON UPDATE SET,
// ADR-0037): when an event updates a key that has a row, the row becomes
// merge(target, source), where target is the row so far and source is
// the event. Without it the row is the event. merge must be a pure
// function: it runs again when a late event comes, and on a replay.
//
//	typed.OnUpdate(func(target, source Customer) Customer {
//		source.Joined = target.Joined                     // keep
//		source.Best = max(target.Best, source.Best)       // greatest
//		return source
//	})
//
// The first event of a key's row (the first of all, or the first after a
// delete) is stored as it is. The rule runs in the order of the events'
// sequence values, so a late event gives the same table as one in order:
// the table keeps the events of each key (for AutoCDC, those since its
// last delete) to fold them again; SequenceWatermark bounds them. With
// AutoCDCAs and AutoCDCHistoryAs
// the rule merges whole events, and the projection is applied to the
// result. With AutoCDCHistory each version holds the merged row.
func OnUpdate[T any](merge func(target, source T) T) Option { return mergeOption[T]{merge: merge} }

type mergeOption[T any] struct{ merge func(target, source T) T }

func (o mergeOption[T]) describe() string {
	return fmt.Sprintf("OnUpdate for rows of type %s", typeName[T]())
}

// SequenceWatermark gives an AUTO CDC table a watermark on its sequence
// (ADR-0061), as WATERMARK FOR on the SEQUENCE BY column does in SQL
// (ADR-0051, ADR-0056): the greatest sequence the table has taken in, less
// delay, in the units of SequenceBy. For a sequence in microseconds, a
// delay of ten minutes is int64(10 * time.Minute / time.Microsecond).
//
// An event whose sequence is below the watermark its epoch began with is
// late: it is dropped and counted (the table's watermark node reports
// LateRows), as a SQL table does without a quarantine table. The
// watermark moves at the end of each epoch. No event below it can come
// any more, so the table keeps only what an event at or above it can
// still need, and its state no longer grows with every event:
//
//   - AutoCDC keeps the row of each key and the deletes at or above the
//     watermark; a deleted key goes once the watermark passes its delete.
//   - AutoCDC with OnUpdate keeps the row of each key folded up to the
//     watermark, and the events since.
//   - AutoCDCHistory, with OnUpdate or without, keeps for each key the
//     version open at the watermark and the events since; the versions
//     that end below it are final.
//
// The table equals the same table without a watermark fed the events the
// watermark admits. Its saved state says that a watermark bounded it, so
// taking the watermark away again needs a full refresh: the table without
// one refuses that state.
func SequenceWatermark(delay int64) Option { return watermarkOption{delay: delay} }

type watermarkOption struct{ delay int64 }

func (option watermarkOption) describe() string {
	return fmt.Sprintf("SequenceWatermark(%d)", option.delay)
}

// typeName returns the name of type T, for error messages.
func typeName[T any]() string {
	var z T
	return fmt.Sprintf("%T", z)
}

// tableSpec is the checked form of a table's options. I is the type of the
// rows entering the table, O the type of the rows stored.
type tableSpec[I, O comparable] struct {
	cfg     dataflow.TableConfig
	expects []dataflow.Expectation[I]
	key     cdcKey[I]
	seq     func(I) int64
	del     func(I) bool
	merge   func(target, source I) I
	// marked says the table declares a watermark on its sequence, delay
	// behind the newest sequence (SequenceWatermark).
	marked bool
	delay  int64
}

// parseTable registers a table name and checks its options. Problems are
// recorded on p.
func parseTable[I, O comparable](p *Pipeline, kind dataflow.TableKind, name string, opts []Option) tableSpec[I, O] {
	op := fmt.Sprintf("%s %q", kind, name)
	if err := checkName(name); err != nil {
		p.errorf("%s: %v", op, err)
	}
	if p.tables[name] {
		p.errorf("%s: a table with this name already exists", op)
	}
	p.tables[name] = true

	cdc := kind == dataflow.AutoCDC || kind == dataflow.AutoCDCHistory
	spec := tableSpec[I, O]{cfg: dataflow.TableConfig{Name: name, Location: dataflow.TableLocation(p.storage, name)}}
	expectNames := map[string]bool{}
	for _, o := range opts {
		switch o := o.(type) {
		case nil:
			p.errorf("%s: nil option", op)
		case locationOption:
			if o == "" {
				p.errorf("%s: Location is empty", op)
			}
			spec.cfg.Location = string(o)
		case expectOption[I]:
			switch {
			case o.name == "":
				p.errorf("%s: Expect has an empty name", op)
			case expectNames[o.name]:
				p.errorf("%s: Expect(%q) is given twice", op, o.name)
			case o.check == nil:
				p.errorf("%s: Expect(%q) has a nil function", op, o.name)
			case o.policy != Warn && o.policy != Drop && o.policy != Fail:
				// A typed table has no quarantine table.
				p.errorf("%s: Expect(%q) has an invalid policy %d", op, o.name, int(o.policy))
			}
			expectNames[o.name] = true
			spec.expects = append(spec.expects, dataflow.Expectation[I]{Name: o.name, Check: o.check, Policy: dataflow.Policy(o.policy)})
		case exportOption[O]:
			if o.sink == nil {
				p.errorf("%s: ExportTo has a nil sink", op)
				continue
			}
			spec.cfg.Sinks = append(spec.cfg.Sinks, dataflow.EraseSink(o.sink))
		case cdcKey[I]:
			switch {
			case !cdc:
				p.errorf("%s: Key applies only to AutoCDC and AutoCDCHistory tables", op)
			case spec.key != nil:
				p.errorf("%s: Key is given twice", op)
			case !o.valid():
				p.errorf("%s: Key has a nil function", op)
			}
			spec.key = o
		case sequenceOption[I]:
			switch {
			case !cdc:
				p.errorf("%s: SequenceBy applies only to AutoCDC and AutoCDCHistory tables", op)
			case spec.seq != nil:
				p.errorf("%s: SequenceBy is given twice", op)
			case o.seq == nil:
				p.errorf("%s: SequenceBy has a nil function", op)
			}
			spec.seq = o.seq
		case deleteOption[I]:
			switch {
			case !cdc:
				p.errorf("%s: DeleteWhen applies only to AutoCDC and AutoCDCHistory tables", op)
			case spec.del != nil:
				p.errorf("%s: DeleteWhen is given twice", op)
			case o.isDelete == nil:
				p.errorf("%s: DeleteWhen has a nil function", op)
			}
			spec.del = o.isDelete
		case mergeOption[I]:
			switch {
			case !cdc:
				p.errorf("%s: OnUpdate applies only to AutoCDC and AutoCDCHistory tables", op)
			case spec.merge != nil:
				p.errorf("%s: OnUpdate is given twice", op)
			case o.merge == nil:
				p.errorf("%s: OnUpdate has a nil function", op)
			}
			spec.merge = o.merge
		case watermarkOption:
			switch {
			case !cdc:
				p.errorf("%s: SequenceWatermark applies only to AutoCDC and AutoCDCHistory tables", op)
			case spec.marked:
				p.errorf("%s: SequenceWatermark is given twice", op)
			case o.delay < 0:
				p.errorf("%s: SequenceWatermark(%d): the delay is negative", op, o.delay)
			}
			spec.marked, spec.delay = true, o.delay
		default:
			if typeName[I]() == typeName[O]() {
				p.errorf("%s: %s does not match this table, whose rows have type %s", op, o.describe(), typeName[I]())
			} else {
				p.errorf("%s: %s does not match this table, whose input rows have type %s and stored rows type %s", op, o.describe(), typeName[I](), typeName[O]())
			}
		}
	}
	if cdc {
		if spec.key == nil {
			p.errorf("%s: the Key option is required", op)
		}
		if spec.seq == nil {
			p.errorf("%s: the SequenceBy option is required", op)
		}
	}
	return spec
}
