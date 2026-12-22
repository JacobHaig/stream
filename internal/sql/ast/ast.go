// Package ast declares the syntax tree of the SQL front end, a helper to walk
// it (Walk and Inspect), and the normalized printer (String).
//
// # Shape
//
// A file is a list of Statements. There are three kinds:
//
//	*CreateTable  CREATE [OR REFRESH] STREAMING TABLE | MATERIALIZED VIEW
//	*CreateView   CREATE TEMPORARY VIEW name AS query
//	*CreateFlow   CREATE FLOW ... AS AUTO CDC INTO ... | INSERT INTO ... BY NAME
//
// A Query (WITH, a body, ORDER BY, LIMIT) has a body that is a SetExpr: a
// *Select, a *SetOp (UNION) or a parenthesized *Query. A Select reads FROM a
// TableRef: a *TableName, a *TableFunc (read_files(...)), a *Subquery or a
// *Join of two of these.
//
// Expressions implement Expr. Parentheses leave no node: the tree shape holds
// the grouping, and the printer puts parentheses back where they are needed.
//
// # Normalization
//
// The parser stores some equivalent spellings in one way, so that the printer
// gives the same text for them and table fingerprints do not change when only
// the formatting changes:
//
//   - == is stored as =, and != as <>.
//   - x::T is stored as CAST(x AS T).
//   - STREAM(t) and STREAM t are the same TableName with Stream set.
//   - The word of an AT clause (VERSION, TIMESTAMP, TAG) is upper case.
//   - A JOIN with no type is an INNER join; OUTER is dropped.
//   - A comma in FROM is a CROSS join.
//   - Type names are upper case, and aliases are resolved: INTEGER -> INT,
//     LONG -> BIGINT, SHORT -> SMALLINT, BYTE -> TINYINT, REAL -> FLOAT,
//     BOOL -> BOOLEAN, DEC and NUMERIC -> DECIMAL.
//   - Function names are lower case.
//   - A parenthesized query with no WITH, ORDER BY or LIMIT is replaced by
//     its body.
//   - APPLY CHANGES INTO is stored as AUTO CDC INTO; a missing STORED AS is
//     SCD TYPE 1; COLUMNS * (with no EXCEPT) is the same as no COLUMNS clause.
//   - CREATE TEMP VIEW, CREATE TEMPORARY LIVE VIEW and CREATE OR REPLACE
//     TEMPORARY VIEW are stored as CREATE TEMPORARY VIEW.
//
// Identifiers keep their case: matching names to columns is the binder's
// job.
//
// # Positions
//
// Every node has Pos, the position of its first token. Positions are not part
// of the meaning of a tree: two trees that differ only in positions print the
// same.
package ast

import (
	"github.com/uhstray-io/stream/internal/sql/token"
)

// Pos is a position in the source; see token.Pos.
type Pos = token.Pos

// Node is any node of the tree.
type Node interface {
	Pos() Pos
}

// Statement is a top-level statement of a file.
type Statement interface {
	Node
	stmtNode()
}

// Expr is a scalar expression.
type Expr interface {
	Node
	exprNode()
}

// TableRef is an item of a FROM clause.
type TableRef interface {
	Node
	tableRefNode()
}

// SetExpr is the body of a Query: *Select, *SetOp or a parenthesized *Query.
type SetExpr interface {
	Node
	setExprNode()
}

// FlowBody is what a CREATE FLOW does: *AutoCDC or *InsertInto.
type FlowBody interface {
	Node
	flowBodyNode()
}

// File is the result of parsing one source file.
type File struct {
	Name       string // file name, as given to the parser
	Src        string // the source text, kept for error messages
	Statements []Statement
}

// Error returns a *token.Error at pos in this file, with a caret line, so
// that the binder's errors look like the parser's. hint may be "".
func (f *File) Error(pos Pos, msg, hint string) error {
	return token.NewError(f.Name, f.Src, pos, msg, hint)
}

// ---------------------------------------------------------------------------
// Names

// Ident is a name: a column, table, alias, constraint or argument name. Name
// holds the name as written, without backquotes.
type Ident struct {
	NamePos Pos
	Name    string
}

// ObjectName is a possibly qualified name of a table or flow, such as
// main.sales.orders. It has at least one part.
type ObjectName []*Ident

// Pos returns the position of the first part.
func (n ObjectName) Pos() Pos {
	if len(n) == 0 {
		return Pos{}
	}
	return n[0].NamePos
}

// String returns the name in canonical form, with quotes where needed.
func (n ObjectName) String() string { return String(n) }

// Last returns the last part, the unqualified name.
func (n ObjectName) Last() string {
	if len(n) == 0 {
		return ""
	}
	return n[len(n)-1].Name
}

// ---------------------------------------------------------------------------
// Statements

// TableKind is the kind of dataset a CREATE statement defines.
type TableKind uint8

const (
	StreamingTable   TableKind = iota // CREATE STREAMING TABLE
	MaterializedView                  // CREATE MATERIALIZED VIEW
)

func (k TableKind) String() string {
	if k == MaterializedView {
		return "MATERIALIZED VIEW"
	}
	return "STREAMING TABLE"
}

// CreateTable is
//
//	CREATE [OR REFRESH] [PRIVATE] {STREAMING TABLE | MATERIALIZED VIEW} name
//	  [( column definitions and constraints )]
//	  [COMMENT '...'] [PARTITIONED BY (cols)] [CLUSTER BY (cols)]
//	  [TBLPROPERTIES ('key' = value, ...)]
//	  [AS query]
//
// Query is nil for a streaming table with no AS, which is a target that flows
// write to. A materialized view always has a Query.
type CreateTable struct {
	Create      Pos // position of CREATE
	OrRefresh   bool
	Private     bool
	Kind        TableKind
	Name        ObjectName
	Columns     []*ColumnDef  // in source order
	Constraints []*Constraint // in source order
	Gates       []*Gate       // in source order
	Watermark   *Watermark    // the WATERMARK FOR declaration, or nil
	Comment     *Literal      // a string literal, or nil
	PartitionBy []*Ident
	ClusterBy   []*Ident
	Properties  []*Property
	Contract    *Contract // the CONTRACT clause, or nil
	Query       *Query    // nil if there is no AS
}

// ColumnDef is a column definition: name TYPE [NOT NULL] [COMMENT '...'].
type ColumnDef struct {
	Name    *Ident
	Type    *DataType
	NotNull bool
	Comment *Literal // a string literal, or nil
}

// Violation is what an expectation does with a row that fails it.
type Violation uint8

const (
	ViolationWarn       Violation = iota // no ON VIOLATION clause: keep the row and count it
	ViolationDropRow                     // ON VIOLATION DROP ROW
	ViolationQuarantine                  // ON VIOLATION QUARANTINE
	ViolationFailUpdate                  // ON VIOLATION FAIL UPDATE
)

func (v Violation) String() string {
	switch v {
	case ViolationDropRow:
		return "DROP ROW"
	case ViolationQuarantine:
		return "QUARANTINE"
	case ViolationFailUpdate:
		return "FAIL UPDATE"
	}
	return "WARN"
}

// Constraint is an expectation:
// CONSTRAINT name EXPECT (expr) [ON VIOLATION DROP ROW | FAIL UPDATE].
type Constraint struct {
	Constraint  Pos // position of CONSTRAINT
	Name        *Ident
	Expect      Expr
	OnViolation Violation
}

// ContractMode is what a node does with data that breaks its contract.
type ContractMode uint8

const (
	ContractFail       ContractMode = iota // ON VIOLATION FAIL, the default
	ContractQuarantine                     // ON VIOLATION QUARANTINE
	ContractDrop                           // ON VIOLATION DROP
)

func (mode ContractMode) String() string {
	switch mode {
	case ContractQuarantine:
		return "QUARANTINE"
	case ContractDrop:
		return "DROP"
	}
	return "FAIL"
}

// Contract is the CONTRACT clause of a table definition:
//
//	CONTRACT (
//	  [column definitions,]
//	  [VERSION '1.0',]
//	  [KEYS (cols),]
//	  [ON VIOLATION {FAIL | QUARANTINE | DROP},]
//	  [ALLOW RESCUED DATA,]
//	  [REQUIRES input (column definitions) [KEYS (cols)], ...]
//	)
//
// The columns are the output promise. When the clause declares none, the
// table's own column definitions are the promise instead, so a table that
// already lists its columns need not list them twice.
type Contract struct {
	ContractPos  Pos
	Columns      []*ColumnDef // in source order
	Keys         []*Ident
	Version      *Literal // a string literal such as '1.0', or nil
	Mode         ContractMode
	ModePos      Pos
	AllowRescued bool
	Requires     []*ContractRequirement // in source order
	// Freshness is the FRESHNESS item: how late this table's data may be,
	// written with the same keys as the freshness.* table properties but
	// without the prefix. FreshnessPos is where the clause started.
	Freshness    []*Property
	FreshnessPos Pos
}

// ContractRequirement is one REQUIRES item: what the node needs from one
// of its inputs.
type ContractRequirement struct {
	RequiresPos Pos
	Input       *Ident
	Columns     []*ColumnDef
	Keys        []*Ident
}

// Gate is a table-level rule:
//
//	CONSTRAINT name GATE (rule)
//	  [ON VIOLATION FAIL UPDATE]
//	  [WARN AT n [THEN action]] [ERROR AT n [THEN action]] [CRITICAL AT n [THEN action]]
//	  [NON BLOCKING] [RETRIES n]
//
// A gate is about the table's resulting contents, not about one row. The
// simple form warns, or with ON VIOLATION FAIL UPDATE refuses the update.
// The graded form names levels instead, each reached at a count (an
// integer) or a fraction (a number between 0 and 1) of failing units, and
// each with an action: LOG, FAIL UPDATE, QUARANTINE or PAUSE PIPELINE.
type Gate struct {
	Constraint  Pos // position of CONSTRAINT
	Name        *Ident
	Rule        Expr
	OnViolation Violation
	Levels      []*GateLevel
	// NonBlocking is NON BLOCKING: the gate never stops an update.
	NonBlocking bool
	// Retries is RETRIES n, nil when it is not given.
	Retries *Literal
}

// GateLevel is one level of a graded gate: SEVERITY AT threshold [THEN
// action].
type GateLevel struct {
	Start Pos // position of the severity word
	// Severity is WARN, ERROR or CRITICAL.
	Severity  string
	Threshold *Literal
	// Action is LOG, FAIL UPDATE, QUARANTINE or PAUSE PIPELINE, and "" when
	// THEN is left out.
	Action string
}

// Watermark is WATERMARK FOR column AS expression, in the column list of a
// streaming table. The expression is the column, or the column minus an
// interval: the delay after the newest row before a row counts as late.
type Watermark struct {
	Start  Pos // position of WATERMARK
	Column *Ident
	Delay  Expr
}

// Property is one TBLPROPERTIES entry. Key is the key text: a string literal's
// value or a dotted name such as pipelines.reset.allowed. Value is a literal.
type Property struct {
	KeyPos Pos
	Key    string
	Value  *Literal
}

// CreateView is
//
//	CREATE [OR REPLACE] {TEMPORARY | TEMP} [LIVE] VIEW name [(columns)]
//	  [COMMENT '...'] AS query
//
// A temporary view is a named query of the pipeline. It is not stored: the
// tables and flows that read it read its query in its place.
type CreateView struct {
	Create  Pos // position of CREATE
	Name    ObjectName
	Columns []*Ident // optional column names
	Comment *Literal // a string literal, or nil
	Query   *Query
}

// CreateFlow is CREATE FLOW name [COMMENT '...'] AS body.
type CreateFlow struct {
	Create  Pos // position of CREATE
	Name    ObjectName
	Comment *Literal // a string literal, or nil
	Body    FlowBody
}

// AutoCDC is the body of a change-data-capture flow:
//
//	AUTO CDC INTO target FROM source KEYS (cols)
//	  [IGNORE NULL UPDATES]
//	  [APPLY AS DELETE WHEN expr] [APPLY AS TRUNCATE WHEN expr]
//	  SEQUENCE BY expr
//	  [COLUMNS (cols) | COLUMNS * EXCEPT (cols)]
//	  [ON UPDATE SET col = expr [, col = expr ...]]
//	  [STORED AS SCD TYPE 1 | 2]
//	  [TRACK HISTORY ON (cols) | TRACK HISTORY ON * EXCEPT (cols)]
//
// The older spelling APPLY CHANGES INTO is accepted and stored the same way.
type AutoCDC struct {
	Auto              Pos // position of AUTO (or APPLY)
	Target            ObjectName
	Source            TableRef
	Keys              []*Ident
	IgnoreNullUpdates bool
	DeleteWhen        Expr // nil if absent
	TruncateWhen      Expr // nil if absent
	SequenceBy        Expr
	Columns           *ColumnSelection // nil means all columns
	SCDType           int              // 1 or 2; 1 if STORED AS is absent
	TrackHistory      *ColumnSelection // nil if absent (SCD type 2 only)
	OnUpdate          []*MergeRule     // ON UPDATE SET; nil if absent
}

// MergeRule is one item of ON UPDATE SET: the value a stored column takes
// when an event updates a key that has a row. Value reads the row before
// the event as target.c and the event as source.c (ADR-0037).
type MergeRule struct {
	Column *Ident
	Value  Expr
}

// ColumnSelection is a list of columns, either named or as all columns but
// some: "(a, b)" or "* EXCEPT (c, d)". With Star set and no Except it means
// all columns; the parser stores that as a nil *ColumnSelection instead,
// except after TRACK HISTORY ON, where "*" is kept.
type ColumnSelection struct {
	SelPos  Pos
	Star    bool
	Columns []*Ident // when Star is false
	Except  []*Ident // when Star is true; may be empty
}

// InsertInto is the body of an append flow:
// INSERT INTO [ONCE] target BY NAME query.
type InsertInto struct {
	Insert Pos // position of INSERT
	Once   bool
	Target ObjectName
	Query  *Query
}

// ---------------------------------------------------------------------------
// Queries

// Query is [WITH ctes] body [ORDER BY ...] [LIMIT n].
//
// ORDER BY and LIMIT are parsed, but they have no meaning for a table
// definition, which is an unordered multiset. The binder must reject them in
// table definitions; OrderBy and Limit hold their positions for that error.
type Query struct {
	With    []*CTE
	Body    SetExpr
	OrderBy *OrderBy // nil if absent
	Limit   *Limit   // nil if absent
}

// HasOrderOrLimit reports whether q has ORDER BY or LIMIT at its top level.
func (q *Query) HasOrderOrLimit() bool { return q.OrderBy != nil || q.Limit != nil }

// CTE is one common table expression: name [(columns)] AS (query).
type CTE struct {
	Name    *Ident
	Columns []*Ident // optional column names
	Query   *Query
}

// OrderBy is an ORDER BY clause.
type OrderBy struct {
	Order Pos // position of ORDER
	Items []*OrderItem
}

// NullsOrder is where NULLs sort.
type NullsOrder uint8

const (
	NullsDefault NullsOrder = iota // FIRST for ASC, LAST for DESC
	NullsFirst
	NullsLast
)

// OrderItem is expr [ASC | DESC] [NULLS FIRST | NULLS LAST]. An explicit
// NULLS clause that matches the default is stored as NullsDefault.
type OrderItem struct {
	Expr  Expr
	Desc  bool
	Nulls NullsOrder
}

// Limit is a LIMIT clause.
type Limit struct {
	Limit Pos // position of LIMIT
	Count Expr
}

// Select is one SELECT block.
type Select struct {
	Select     Pos // position of SELECT
	Distinct   bool
	Items      []*SelectItem
	From       TableRef      // nil if there is no FROM
	Lateral    []LateralView // generators applied in order before WHERE
	Where      Expr          // nil if absent
	GroupBy    []Expr        // expressions; an integer literal is a 1-based ordinal of the select list
	GroupByAll bool          // GROUP BY ALL
	Having     Expr          // nil if absent
	Qualify    Expr          // nil if absent: a filter on window functions
}

// LateralView expands a collection for each input row. Table qualifies
// only the generated columns. Columns names them in generator order.
type LateralView struct {
	Outer   bool
	Call    *FuncCall
	Table   *Ident
	Columns []*Ident
}

// SelectItem is one item of a select list: an expression with an optional
// alias, or a *Star (with Alias nil).
type SelectItem struct {
	Expr  Expr
	Alias *Ident // nil if there is no alias
}

// SetOpKind is a set operation.
type SetOpKind uint8

const (
	Union SetOpKind = iota
)

// SetOp is Left UNION [ALL | DISTINCT] Right. It is left-associative: a chain
// a UNION ALL b UNION ALL c is ((a, b), c).
type SetOp struct {
	OpPos Pos // position of UNION
	Op    SetOpKind
	All   bool // UNION ALL; false means UNION or UNION DISTINCT
	Left  SetExpr
	Right SetExpr
}

// TableName is a table, view or CTE named in FROM, possibly read as a stream:
// t, STREAM(t) or STREAM t, and possibly at an older version: t AT (...).
type TableName struct {
	StartPos Pos // position of the name, or of STREAM
	Stream   bool
	Name     ObjectName
	Travel   *TimeTravel // nil: the table as it is
	Alias    *Ident
}

// TimeTravel is the clause AT (VERSION => 2), AT (TIMESTAMP => '...') or
// AT (TAG => 'name') after a table name: the version of the table to
// read.
type TimeTravel struct {
	AtPos Pos    // position of AT
	Kind  string // VERSION, TIMESTAMP or TAG, upper case
	Value Expr
}

// TableFunc is a table-valued function in FROM, such as
// read_files('s3://...', format => 'json'), possibly read as a stream.
// Name is lower case. Args may hold *NamedArg values.
type TableFunc struct {
	StartPos Pos
	Stream   bool
	Name     string
	Args     []Expr
	Alias    *Ident
}

// Subquery is (query) in an expression or (query) [AS] alias in FROM.
type Subquery struct {
	Lparen Pos
	Query  *Query
	Alias  *Ident // may be nil
}

// JoinType is the type of a join.
type JoinType uint8

const (
	InnerJoin JoinType = iota
	LeftJoin
	RightJoin
	FullJoin
	LeftSemiJoin
	LeftAntiJoin
	CrossJoin
)

func (t JoinType) String() string {
	switch t {
	case LeftJoin:
		return "LEFT JOIN"
	case RightJoin:
		return "RIGHT JOIN"
	case FullJoin:
		return "FULL JOIN"
	case LeftSemiJoin:
		return "LEFT SEMI JOIN"
	case LeftAntiJoin:
		return "LEFT ANTI JOIN"
	case CrossJoin:
		return "CROSS JOIN"
	}
	return "INNER JOIN"
}

// Join is Left TYPE JOIN Right [ON expr | USING (cols)]. A cross join has
// neither On nor Using; every other join has exactly one of them.
type Join struct {
	Type  JoinType
	Left  TableRef
	Right TableRef
	On    Expr
	Using []*Ident
}

// ---------------------------------------------------------------------------
// Expressions

// ColumnRef is a column reference: a, t.a, or a longer dotted name, which the
// binder resolves (a qualifier, or a struct field).
type ColumnRef struct {
	Parts []*Ident
}

// Star is * or t.* in a select list, with an optional EXCEPT list:
// * EXCEPT (a, b).
type Star struct {
	StarPos   Pos      // position of the first token (qualifier or *)
	Qualifier []*Ident // nil for a bare *
	Except    []*ColumnRef
}

// LitKind is the kind of a literal.
type LitKind uint8

const (
	LitNull         LitKind = iota // NULL; Value is "NULL"
	LitBool                        // TRUE or FALSE; Value is "TRUE" or "FALSE"
	LitInt                         // an integer, e.g. 42 or 42L; Value is the canonical text
	LitDecimal                     // a number with a point and no exponent, e.g. 1.50 or 1.5BD
	LitFloat                       // a number with an exponent or a D/F suffix, e.g. 1e3 or 2.5D
	LitString                      // a string; Value is the decoded text
	LitDate                        // DATE '...'; Value is the text in the quotes
	LitTimestamp                   // TIMESTAMP '...'
	LitTimestampNTZ                // TIMESTAMP_NTZ '...'
	LitInterval                    // INTERVAL '...'; Value is the length, such as "10 MINUTE" or "1 hour 30 minutes"
)

func (k LitKind) String() string {
	return [...]string{"NULL", "BOOL", "INT", "DECIMAL", "FLOAT", "STRING", "DATE", "TIMESTAMP", "TIMESTAMP_NTZ", "INTERVAL"}[k]
}

// Literal is a constant. For numbers, Value is the source text in canonical
// form: upper-case exponent and type suffix (1E3, 10L, 1.5BD), no leading
// zeros on the integer part, and "0." added before a leading point. A type
// suffix is kept in Value; the binder reads it to choose the type.
type Literal struct {
	ValuePos Pos
	Kind     LitKind
	Value    string
}

// UnaryOp is a prefix operator.
type UnaryOp uint8

const (
	OpNeg    UnaryOp = iota // -x
	OpPlus                  // +x
	OpBitNot                // ~x
	OpNot                   // NOT x
)

func (op UnaryOp) String() string { return [...]string{"-", "+", "~", "NOT"}[op] }

// Unary is a prefix operation.
type Unary struct {
	OpPos Pos
	Op    UnaryOp
	X     Expr
}

// BinaryOp is an infix operator.
type BinaryOp uint8

const (
	OpOr BinaryOp = iota
	OpAnd
	OpEq         // = (also ==)
	OpNe         // <> (also !=)
	OpLt         // <
	OpLe         // <=
	OpGt         // >
	OpGe         // >=
	OpNullSafeEq // <=>
	OpBitOr      // |
	OpBitXor     // ^
	OpBitAnd     // &
	OpAdd        // +
	OpSub        // -
	OpConcat     // ||
	OpMul        // *
	OpDiv        // /
	OpMod        // %
	OpIntDiv     // DIV
)

var binaryText = [...]string{"OR", "AND", "=", "<>", "<", "<=", ">", ">=", "<=>", "|", "^", "&", "+", "-", "||", "*", "/", "%", "DIV"}

func (op BinaryOp) String() string { return binaryText[op] }

// Precedence levels, from loosest to tightest. Predicates (IS NULL, IN,
// BETWEEN, LIKE) share the comparison level.
const (
	PrecOr      = 1
	PrecAnd     = 2
	PrecNot     = 3
	PrecCompare = 4
	PrecBitOr   = 5
	PrecBitXor  = 6
	PrecBitAnd  = 7
	PrecAdd     = 8 // + - ||
	PrecMul     = 9 // * / % DIV
	PrecUnary   = 10
	PrecAtom    = 11
)

// Precedence returns the binding strength of op. All binary operators are
// left-associative.
func (op BinaryOp) Precedence() int {
	switch op {
	case OpOr:
		return PrecOr
	case OpAnd:
		return PrecAnd
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpNullSafeEq:
		return PrecCompare
	case OpBitOr:
		return PrecBitOr
	case OpBitXor:
		return PrecBitXor
	case OpBitAnd:
		return PrecBitAnd
	case OpAdd, OpSub, OpConcat:
		return PrecAdd
	}
	return PrecMul
}

// IsComparison reports whether op is =, <>, <, <=, >, >= or <=>.
func (op BinaryOp) IsComparison() bool { return op.Precedence() == PrecCompare }

// Binary is X op Y, including AND and OR.
type Binary struct {
	OpPos Pos
	Op    BinaryOp
	X, Y  Expr
}

// IsNull is X IS [NOT] NULL.
type IsNull struct {
	X   Expr
	Not bool
}

// InSubquery is Value [NOT] IN (query): the query gives one column.
type InSubquery struct {
	Value  Expr
	Not    bool
	Lparen Pos // position of the "(" before the query
	Query  *Query
}

// Exists is EXISTS (query). NOT EXISTS is a Unary NOT over it.
type Exists struct {
	ExistsPos Pos
	Query     *Query
}

// InList is X [NOT] IN (list).
type InList struct {
	X    Expr
	Not  bool
	List []Expr // at least one
}

// Between is X [NOT] BETWEEN Lo AND Hi.
type Between struct {
	X      Expr
	Not    bool
	Lo, Hi Expr
}

// LikeOp is the pattern-matching operator of a Like.
type LikeOp uint8

const (
	OpLike  LikeOp = iota // LIKE
	OpILike               // ILIKE (case-insensitive)
	OpRLike               // RLIKE or REGEXP (a regular expression)
)

func (op LikeOp) String() string { return [...]string{"LIKE", "ILIKE", "RLIKE"}[op] }

// Like is X [NOT] LIKE|ILIKE|RLIKE Pattern [ESCAPE 'c'].
type Like struct {
	X       Expr
	Not     bool
	Op      LikeOp
	Pattern Expr
	Escape  *Literal // nil if absent (LIKE and ILIKE only)
}

// Case is a CASE expression. Operand is nil for a searched CASE
// (CASE WHEN cond THEN ...) and set for a simple CASE (CASE x WHEN v THEN ...).
type Case struct {
	Case    Pos
	Operand Expr
	Whens   []*When // at least one
	Else    Expr    // nil if absent
}

// When is WHEN Cond THEN Result.
type When struct {
	When   Pos
	Cond   Expr
	Result Expr
}

// Cast is CAST(X AS Type), TRY_CAST(X AS Type) or X::Type (stored as CAST).
type Cast struct {
	CastPos Pos
	X       Expr
	Type    *DataType
	Try     bool // TRY_CAST: a failed cast gives NULL instead of an error
}

// Subscript is Collection[Index]: an element of an array, from 0, or the value of a
// key of a map.
type Subscript struct {
	Collection Expr
	Lbrack     Pos
	Index      Expr
}

// FieldAccess is Struct.Name after an expression that is not a column reference,
// such as from_json(raw, 'a INT').a or xs[0].a. A column reference with a
// field (t.col.field) is a ColumnRef with more parts.
type FieldAccess struct {
	Struct Expr
	Name   *Ident
}

// FuncCall is a call of a scalar or aggregate function: name(args),
// count(*), or name(DISTINCT args). Name is lower case. Args may contain
// *NamedArg values (name => value).
//
// Some special forms are stored as plain calls:
// substring(s FROM a FOR b) is substring(s, a, b); trim(BOTH c FROM s) is
// trim(s, c), with LEADING as ltrim and TRAILING as rtrim; extract(F FROM x)
// is date_part('F', x); bare current_date and current_timestamp are calls
// with no arguments.
type FuncCall struct {
	NamePos  Pos
	Name     string
	Args     []Expr
	Star     bool    // count(*): Args is empty
	Distinct bool    // name(DISTINCT ...)
	Over     *Window // the window of a window function, or nil
}

// Window is the OVER clause of a window function:
// OVER ([PARTITION BY exprs] [ORDER BY items]). Window frames (ROWS
// BETWEEN ...) and named windows are not part of the grammar.
type Window struct {
	OverPos     Pos
	PartitionBy []Expr
	OrderBy     []*OrderItem
}

// NamedArg is name => value in a function argument list.
type NamedArg struct {
	Name  *Ident
	Value Expr
}

// DataType is a type name. Name is the canonical upper-case name, e.g. INT,
// BIGINT, DOUBLE, STRING, DATE, TIMESTAMP, DECIMAL, ARRAY, MAP or STRUCT.
type DataType struct {
	TypePos Pos
	Name    string
	Params  []int          // DECIMAL(p, s), VARCHAR(n), CHAR(n)
	Elem    []*DataType    // ARRAY<T> has one, MAP<K, V> has two
	Fields  []*StructField // STRUCT<name: T, ...>
}

// StructField is one field of a STRUCT type.
type StructField struct {
	Name *Ident
	Type *DataType
}

// ---------------------------------------------------------------------------
// Pos methods

func (n *Ident) Pos() Pos                  { return n.NamePos }
func (n *CreateTable) Pos() Pos            { return n.Create }
func (n *ColumnDef) Pos() Pos              { return n.Name.NamePos }
func (n *Constraint) Pos() Pos             { return n.Constraint }
func (gate *Gate) Pos() Pos                { return gate.Constraint }
func (mark *Watermark) Pos() Pos           { return mark.Start }
func (node *Contract) Pos() Pos            { return node.ContractPos }
func (node *ContractRequirement) Pos() Pos { return node.RequiresPos }
func (n *Property) Pos() Pos               { return n.KeyPos }
func (n *CreateFlow) Pos() Pos             { return n.Create }
func (view *CreateView) Pos() Pos          { return view.Create }
func (n *AutoCDC) Pos() Pos                { return n.Auto }
func (n *ColumnSelection) Pos() Pos        { return n.SelPos }
func (rule *MergeRule) Pos() Pos           { return rule.Column.NamePos }
func (n *InsertInto) Pos() Pos             { return n.Insert }
func (n *Query) Pos() Pos {
	if len(n.With) > 0 {
		return n.With[0].Pos()
	}
	if n.Body == nil {
		return Pos{}
	}
	return n.Body.Pos()
}
func (n *CTE) Pos() Pos            { return n.Name.NamePos }
func (n *OrderBy) Pos() Pos        { return n.Order }
func (n *OrderItem) Pos() Pos      { return n.Expr.Pos() }
func (n *Limit) Pos() Pos          { return n.Limit }
func (n *Select) Pos() Pos         { return n.Select }
func (n *SelectItem) Pos() Pos     { return n.Expr.Pos() }
func (n *SetOp) Pos() Pos          { return n.Left.Pos() }
func (n *TableName) Pos() Pos      { return n.StartPos }
func (n *TableFunc) Pos() Pos      { return n.StartPos }
func (n *Subquery) Pos() Pos       { return n.Lparen }
func (n *Join) Pos() Pos           { return n.Left.Pos() }
func (n *ColumnRef) Pos() Pos      { return n.Parts[0].NamePos }
func (n *Star) Pos() Pos           { return n.StarPos }
func (n *Literal) Pos() Pos        { return n.ValuePos }
func (n *Unary) Pos() Pos          { return n.OpPos }
func (n *Binary) Pos() Pos         { return n.X.Pos() }
func (n *IsNull) Pos() Pos         { return n.X.Pos() }
func (n *InList) Pos() Pos         { return n.X.Pos() }
func (test *InSubquery) Pos() Pos  { return test.Value.Pos() }
func (exists *Exists) Pos() Pos    { return exists.ExistsPos }
func (window *Window) Pos() Pos    { return window.OverPos }
func (n *Between) Pos() Pos        { return n.X.Pos() }
func (n *Like) Pos() Pos           { return n.X.Pos() }
func (n *Case) Pos() Pos           { return n.Case }
func (n *When) Pos() Pos           { return n.When }
func (n *Cast) Pos() Pos           { return n.CastPos }
func (node *Subscript) Pos() Pos   { return node.Collection.Pos() }
func (node *FieldAccess) Pos() Pos { return node.Struct.Pos() }
func (n *FuncCall) Pos() Pos       { return n.NamePos }
func (n *NamedArg) Pos() Pos       { return n.Name.NamePos }
func (n *DataType) Pos() Pos       { return n.TypePos }
func (n *StructField) Pos() Pos {
	return n.Name.NamePos
}

// Marker methods.

func (*CreateTable) stmtNode() {}
func (*CreateFlow) stmtNode()  {}
func (*CreateView) stmtNode()  {}

func (*AutoCDC) flowBodyNode()    {}
func (*InsertInto) flowBodyNode() {}

func (*Select) setExprNode() {}
func (*SetOp) setExprNode()  {}
func (*Query) setExprNode()  {}

func (*TableName) tableRefNode() {}
func (*TableFunc) tableRefNode() {}
func (*Subquery) exprNode()      {}
func (*Subquery) tableRefNode()  {}
func (*Join) tableRefNode()      {}

func (*ColumnRef) exprNode()   {}
func (*Star) exprNode()        {}
func (*Literal) exprNode()     {}
func (*Unary) exprNode()       {}
func (*Binary) exprNode()      {}
func (*IsNull) exprNode()      {}
func (*InList) exprNode()      {}
func (*Between) exprNode()     {}
func (*Like) exprNode()        {}
func (*Case) exprNode()        {}
func (*Cast) exprNode()        {}
func (*Subscript) exprNode()   {}
func (*FieldAccess) exprNode() {}
func (*FuncCall) exprNode()    {}
func (*NamedArg) exprNode()    {}
func (*InSubquery) exprNode()  {}
func (*Exists) exprNode()      {}
