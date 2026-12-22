package plan

import (
	"context"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
)

// Batch is one epoch's delta of a dynamic stream: rows with weights, and
// the schema they are read against. Sources return it, dynamic table deltas
// are it, and sinks receive it.
type Batch = dataflow.RowBatch

// Source is a replayable source of dynamic rows. It is the dynamic
// counterpart of stream.Source[T]; offsets are the same opaque bytes.
//
// A source that returns rows from a row.Arena should implement
// SharesRows() bool and return true. Wrappers that forward those rows
// should forward this method too. The graph then copies rows before a
// stateful operator can keep a whole block for one row.
type Source interface {
	// Name is stable across runs; it keys the source's offsets.
	Name() string
	// Schema returns the schema known now (from a sample of the data, or a
	// stored log). Compile binds names against it. The schema of later
	// batches may only extend it (append columns, widen NULL columns).
	Schema(ctx context.Context) (*row.Schema, error)
	// Latest returns an offset covering the data available now after from
	// (nil = the beginning); from when there is nothing new.
	Latest(ctx context.Context, from []byte) ([]byte, error)
	// Read returns exactly the changes in (from, to] and the schema they
	// are read against. It must be deterministic.
	Read(ctx context.Context, from, to []byte) (Batch, error)
}

// AppendOnlySource is an optional interface of a Source whose batches can
// contain negative weights: it returns false. Sources that do not implement
// it are treated as append-only.
type AppendOnlySource interface {
	AppendOnly() bool
}

// DeclaredWatermark names the watermark a streaming table of another
// pipeline declares: WATERMARK FOR Column on Table, in Pipeline.
type DeclaredWatermark = dataflow.DeclaredWatermark

// WatermarkedSource is an optional interface of a Source that is the change
// feed of a streaming table of another pipeline that declares a watermark
// (table.DeclaredWatermark). The planner bounds the column with it as it
// bounds the column of a watermark table of the pipeline itself: joins,
// aggregates, DISTINCT and a time to live downstream drop the state it
// has passed. Its value comes with each batch (Batch.Watermarks), as the
// table's commits record it, so a reader at version N uses the watermark
// as of N (ADR-0041).
type WatermarkedSource interface {
	DeclaredWatermark() (DeclaredWatermark, bool)
}

// ChunkedSource is an optional interface of a Source whose epoch may hold
// more data than the node can keep in memory at once: a file of 50 GB is
// one epoch, and this is how the engine reads it without holding it.
//
// A source that does not implement it is read whole, with Read.
type ChunkedSource interface {
	// ReadsInPieces reports whether the range (from, to] is too much to
	// hold and has to be read with ReadChunked. Most ranges are not, and
	// the engine reads those with Read.
	//
	// The memory there is comes from the node, or from ctx when the engine
	// keeps a limit for all of its pipelines.
	ReadsInPieces(ctx context.Context, from, upto []byte) (bool, error)
	// ReadChunked gives the changes in (from, to] in order, a piece at a
	// time, calling each with every piece until the range is read. The
	// pieces one after another are exactly what Read gives for the same
	// range, so which of the two the caller uses never changes the
	// result, and like Read it is deterministic: the same range is read
	// again as the same pieces, split in the same places.
	//
	// An error from each stops the read and must be returned, whatever the
	// source does about input it cannot read: it is the epoch that failed.
	ReadChunked(ctx context.Context, from, upto []byte, each func(Batch) error) error
}

// EvolvingSource is an optional interface of a Source that says how it
// takes a schema change in its data. A contract uses it to reject a
// pairing that would hide data from the check: row.NoEvolution drops a new field
// before anything downstream can see it, so a contracted table may not
// read such a source.
type EvolvingSource interface {
	Evolution() row.Evolution
}

// InputNamer is an optional interface of a Source that can name the inputs
// it read over a range of offsets, such as the files of a file source. It
// is what makes runtime lineage exact: the engine fixes every epoch's
// offset range before the epoch runs, so the inputs of an epoch are a
// function of that range, and a replay of the epoch names the same ones.
//
// A source that does not implement it is a boundary: the epoch's record
// carries a note saying the source could not name what it read, so an
// empty list is never mistaken for "it read nothing".
type InputNamer interface {
	// Inputs returns the inputs read in (from, upto], sorted by key. A
	// nil from is the beginning of the source. It must be deterministic:
	// the same range always gives the same list, whatever happened since.
	Inputs(ctx context.Context, from, upto []byte) ([]lineage.File, error)
}

// Sink receives a dynamic table's delta once per epoch. It may also
// implement dataflow.Resetter (Reset(ctx) error) for full refreshes.
type Sink interface {
	Name() string
	// Commit stores the delta for epoch atomically and idempotently.
	Commit(ctx context.Context, epoch uint64, delta Batch) error
}

// Node is a logical plan node: a query over dynamic rows.
type Node interface {
	node()
}

// Scan reads a table of the same pipeline (Table) or an external source
// (Source). Exactly one of them is set. Alias qualifies column references
// (alias.col); it defaults to the table or source name.
type Scan struct {
	Table  string
	Source Source
	Alias  string
}

// Filter keeps the rows for which Cond is TRUE (WHERE, HAVING).
type Filter struct {
	Input Node
	Cond  Expr
}

// Item is one output of a Project or one grouping key of an Aggregate.
//
// Either Expr is set (with an optional output Name; the default is the
// column name for a column reference, else the expression text), or Star is
// true: all input columns, optionally only those of table Table, without
// the columns named in Except. A star is live: columns the input gains at
// run time are appended to the output.
type Item struct {
	Expr  Expr
	Name  string
	Star  bool
	Table string
	// Generated names the columns of a LATERAL VIEW generator. Table
	// qualifies just these columns, leaving input qualifiers intact.
	Generated []string
	Except    []string
	// Replace (star only) holds named expression items. Each replaces the
	// star's column of the same name in place; when the star has no such
	// column it is appended after the star's columns. This is
	// DataFrame.WithColumn: add or replace. Printed * REPLACE (e AS n).
	Replace []Item
	// Rename (star only) renames star columns in place. An unknown From is
	// an error. Printed * RENAME (a AS b).
	Rename []Rename
}

// Rename renames one column of a star.
type Rename struct {
	From, To string
}

// Project computes output columns (SELECT list).
type Project struct {
	Input Node
	Items []Item
	// Alias, when set, qualifies every output column (a subquery alias:
	// FROM (SELECT ...) AS alias). Otherwise a plain column reference or a
	// star keeps the qualifier of its input column.
	Alias string
}

// AggFunc is an aggregate function.
type AggFunc uint8

// The aggregate functions.
const (
	AggCount      AggFunc = iota + 1 // count(*) when Args is empty, else count(x, ...)
	AggSum                           // sum(x)
	AggMin                           // min(x)
	AggMax                           // max(x)
	AggAvg                           // avg(x)
	AggCountIf                       // count_if(cond)
	AggVarPop                        // var_pop(x)
	AggVarSamp                       // var_samp(x), variance(x)
	AggStddevPop                     // stddev_pop(x)
	AggStddevSamp                    // stddev_samp(x), stddev(x), std(x)
)

var aggNames = [...]string{AggCount: "count", AggSum: "sum", AggMin: "min", AggMax: "max", AggAvg: "avg", AggCountIf: "count_if",
	AggVarPop: "var_pop", AggVarSamp: "var_samp", AggStddevPop: "stddev_pop", AggStddevSamp: "stddev_samp"}

// String returns the SQL name.
func (f AggFunc) String() string {
	if int(f) < len(aggNames) && aggNames[f] != "" {
		return aggNames[f]
	}
	return "agg?"
}

// ParseAggFunc returns the aggregate with the given SQL name (case
// insensitive; "mean" is avg, "variance" is var_samp, and "stddev" and
// "std" are stddev_samp).
func ParseAggFunc(name string) (AggFunc, bool) {
	switch lower(name) {
	case "count":
		return AggCount, true
	case "sum":
		return AggSum, true
	case "min":
		return AggMin, true
	case "max":
		return AggMax, true
	case "avg", "mean":
		return AggAvg, true
	case "count_if":
		return AggCountIf, true
	case "var_pop":
		return AggVarPop, true
	case "var_samp", "variance":
		return AggVarSamp, true
	case "stddev_pop":
		return AggStddevPop, true
	case "stddev_samp", "stddev", "std":
		return AggStddevSamp, true
	}
	return 0, false
}

// isSpread reports whether f is one of the variances or standard
// deviations.
func (function AggFunc) isSpread() bool {
	return function == AggVarPop || function == AggVarSamp || function == AggStddevPop || function == AggStddevSamp
}

// Agg is one aggregate output column, such as count(DISTINCT x) AS n.
type Agg struct {
	Func     AggFunc
	Args     []Expr
	Distinct bool
	Name     string // output name; default the call text
}

// Aggregate groups its input by Keys and computes Aggs per group. The
// output columns are the keys, then the aggregates. Without keys there is
// one group (it has a row only while the input is not empty). Use a Project
// over it for expressions over aggregates, and a Filter for HAVING.
type Aggregate struct {
	Input Node
	Keys  []Item // Expr items only
	Aggs  []Agg
}

// JoinKind is the kind of a join.
type JoinKind uint8

// The join kinds.
const (
	InnerJoin JoinKind = iota + 1
	LeftJoin
	RightJoin
	FullJoin
	SemiJoin // LEFT SEMI: left rows with a match
	AntiJoin // LEFT ANTI: left rows without a match
)

var joinNames = [...]string{InnerJoin: "INNER", LeftJoin: "LEFT", RightJoin: "RIGHT", FullJoin: "FULL", SemiJoin: "LEFT SEMI", AntiJoin: "LEFT ANTI"}

// String returns the SQL keyword(s).
func (k JoinKind) String() string {
	if int(k) < len(joinNames) && joinNames[k] != "" {
		return joinNames[k]
	}
	return "join?"
}

// Join joins Left and Right ON a condition. The equality conjuncts of On
// that compare a left expression with a right expression become the join
// keys; the rest is a residual predicate. At least one equality is needed.
// The output columns are the left columns then the right ones (only the
// left ones for SemiJoin and AntiJoin).
//
// Lookup makes an inner join stream-static: each new left row is joined
// with the right side as it is in that epoch, and later right changes never
// retract output, so the result is append-only when the left side is.
type Join struct {
	Left, Right Node
	Kind        JoinKind
	On          Expr
	Lookup      bool
	// Scalar selects the probe order for a left join against a scalar subquery.
	Scalar bool
	// PassIf keeps a left row when this condition is true, regardless
	// of the membership test. Only for semi and anti joins.
	PassIf Expr
}

// Union is UNION ALL. Inputs must have the same number of columns, with
// compatible kinds; names come from the first input.
type Union struct {
	Inputs []Node
	// ByName matches columns by name, not position (UNION ALL BY NAME). The
	// output has the first input's columns, then the columns of later
	// inputs that it lacks, in order of first appearance; an input without
	// a column gives NULL, and kinds widen as for a positional union. A
	// column that an input gains at run time is appended (in the order the
	// union first sees such columns: within one epoch, first input first,
	// then each input's column order), unless Columns is set. For a table
	// whose query is such a union, Compile with TableSchema keeps the
	// stored column order, so a recompile keeps row positions.
	ByName bool
	// Columns (ByName only), when set, are the output columns, in order:
	// the target's declared columns. A column no input has is NULL (kind
	// NULL); an input column not in the list is an error.
	Columns []string
}

// Distinct removes duplicate rows (SELECT DISTINCT).
type Distinct struct {
	Input Node
}

func (Scan) node()      {}
func (Filter) node()    {}
func (Project) node()   {}
func (Aggregate) node() {}
func (Join) node()      {}
func (Union) node()     {}
func (Distinct) node()  {}

// TableKind is how a table is maintained.
type TableKind = dataflow.TableKind

// The table kinds.
const (
	StreamingTable   = dataflow.StreamingTable
	MaterializedView = dataflow.MaterializedView
	AutoCDC          = dataflow.AutoCDC        // SCD type 1
	AutoCDCHistory   = dataflow.AutoCDCHistory // SCD type 2
)

// Policy is what a table does with a row that fails an expectation.
type Policy = dataflow.Policy

// The expectation policies.
const (
	Warn       = dataflow.Warn
	Drop       = dataflow.Drop
	Fail       = dataflow.Fail
	Quarantine = dataflow.Quarantine
)

// Expectation is a named rule for the rows entering a table (for AUTO CDC
// tables: the change events).
type Expectation struct {
	Name   string
	Cond   Expr
	Policy Policy
}

// CDC describes an AUTO CDC flow: Table.Query is the stream of change
// events.
type CDC struct {
	// Keys are the key columns (KEYS (...)). Required.
	Keys []string
	// Sequence orders events per key (SEQUENCE BY). Required; it must be an
	// int, timestamp or date expression. Events with a NULL sequence are
	// ignored.
	Sequence Expr
	// DeleteWhen marks delete events (APPLY AS DELETE WHEN). Optional.
	DeleteWhen Expr
	// Columns, when set, are the event columns stored (COLUMNS a, b).
	Columns []string
	// Except are event columns not stored (COLUMNS * EXCEPT (...)). Without
	// Columns, the stored columns follow new event columns (live star).
	Except []string
	// OnUpdate are the merge rules (ON UPDATE SET, ADR-0037): the value a
	// stored column takes when an event updates a key that has a row. A
	// stored column with no rule takes the event's value.
	OnUpdate []MergeRule
	// IgnoreNullUpdates (IGNORE NULL UPDATES) gives each stored column
	// that is not a key and has no rule the rule
	// COALESCE(source.c, target.c): an event with NULL in it keeps the
	// value the row has.
	IgnoreNullUpdates bool
}

// MergeRule is one merge rule of an AUTO CDC table: Column takes Value
// when an event updates a key that has a row. Value reads the row before
// the event as MergeTarget.c (a stored column) and the event as
// MergeSource.c (any event column). The rules run in the order of the
// events' sequence values, so the table does not depend on the order in
// which the events arrive.
type MergeRule struct {
	Column string
	Value  Expr
	Pos    Pos // where Column is written (zero when unknown)
}

// The names a merge rule reads the two rows by.
const (
	MergeTarget = "target" // the row before the event
	MergeSource = "source" // the event
)

// String returns the rule as SQL: "col = expr".
func (rule MergeRule) String() string { return quoteIdent(rule.Column) + " = " + str(rule.Value) }

// SCD2 tables add these columns after the stored event columns.
const (
	StartAtColumn = "__START_AT" // sequence of the event that created the version
	EndAtColumn   = "__END_AT"   // sequence of the next event; NULL while current
)

// Table is one table definition.
type Table struct {
	Name         string
	Kind         TableKind
	Query        Node
	Expectations []Expectation
	// Gates are the table-level rules: rules about the table's resulting
	// contents rather than about one row. See Gate.
	Gates      []Gate
	CDC        *CDC   // AutoCDC and AutoCDCHistory only
	Location   string // overrides Pipeline.Storage joined with Name
	Sinks      []Sink // extra targets (ExportTo)
	Comment    string
	Properties map[string]string
	// Contract is the schema the table promises on its output and what it
	// needs from its inputs. A table without one is checked no differently
	// than it was before contracts existed.
	Contract *Contract
	// Watermark, on a streaming table, drops late rows and bounds the
	// state of the operators downstream. nil declares none.
	Watermark *Watermark
}

// Pipeline is a set of table definitions. Tables may read each other by
// name (Scan.Table), in any order of definition, as long as there is no
// cycle.
type Pipeline struct {
	Name        string
	Storage     string // default table location; a table is at Storage/Name
	Parallelism int    // nodes run at once; 0 means GOMAXPROCS
	Tables      []*Table
	// Mask, when set, rewrites the definition text of each table before
	// its fingerprint is computed. The SQL loader uses it to put
	// <secret:name> in place of a secret's value, so the value is not in
	// the text the engine stores and shows, and a new value of a secret
	// is not a new definition.
	Mask func(string) string
	// Backfill, when set, makes the pipeline a backfill of the pipeline
	// of the same name: one update that adds the input of other parameter
	// values to the pipeline's tables (see Backfill).
	Backfill *Backfill
}

// Backfill marks a pipeline definition as a backfill (ADR-0031). The
// engine runs it with the tables and state of the pipeline of the same
// name, and with three rules: only the sources named in Reads read new
// input; every other source is held where the pipeline's own updates
// left it; and every table keeps the definition its checkpoint holds, so
// a backfill whose tables would need a recompute or a new schema is
// refused.
type Backfill struct {
	// Key names the backfill and its value, such as "backfill 3 value 2".
	// It is part of the digest of the definition that plans an epoch, so
	// an epoch a backfill planned and did not commit is never run again
	// by another definition.
	Key string
	// Reads are the names of the sources that read the backfill's input.
	Reads []string
}
