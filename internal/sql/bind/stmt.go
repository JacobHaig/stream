package bind

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// def is one table being assembled from a CREATE and the flows into it.
type def struct {
	file   *ast.File
	create *ast.CreateTable
	table  *plan.Table
	cdc    *ast.CreateFlow // the AUTO CDC flow, if any
	cdcIn  *ast.File       // its file
	flows  []plan.Node     // INSERT INTO flows, in order
	fnames []string        // the flow names, for errors
	first  ast.Pos         // position of the definition, for duplicate errors
}

// Files binds the statements of a pipeline's files into table definitions,
// in the order the tables are created. Tables may read each other across
// files by name, in any order. A temporary view (CREATE TEMPORARY VIEW)
// is a named query of the files: it is inlined into each query that reads
// it, and is not a table. All errors are reported together.
func Files(cfg *Config, files ...*ast.File) ([]*plan.Table, error) {
	if cfg == nil {
		cfg = &Config{}
	}
	c := *cfg
	c.CheckTables = true
	known := append([]string{}, cfg.Tables...)
	for _, f := range files {
		for _, st := range f.Statements {
			if ct, ok := st.(*ast.CreateTable); ok && len(ct.Name) > 0 {
				known = append(known, ct.Name.Last())
			}
		}
	}
	c.Tables = known

	var errs []error
	// The temporary views first: a table may read a view defined after it.
	views := newShared(&c)
	for _, file := range files {
		viewBinder := newBinder(&c, file)
		for _, statement := range file.Statements {
			create, isView := statement.(*ast.CreateView)
			if !isView {
				continue
			}
			name := create.Name.Last()
			switch {
			case len(create.Name) != 1:
				viewBinder.fail(create.Name.Pos(), "qualified view names such as "+create.Name.String()+" are not supported", "use the view name")
			case slices.Contains(known, name):
				viewBinder.fail(create.Name.Pos(), "temporary view "+name+" has the name of a table", "give the view or the table another name")
			case !views.add(file, create):
				first := views.views[name]
				viewBinder.fail(create.Name.Pos(), "temporary view "+name+" is defined twice", "the first definition is at "+where(first.file, first.create.Pos()))
			}
		}
		if err := viewBinder.err(); err != nil {
			errs = append(errs, err)
		}
	}
	newFileBinder := func(file *ast.File) *binder {
		fileBinder := newBinder(&c, file)
		fileBinder.shared = views
		return fileBinder
	}

	defs := map[string]*def{}
	var order []*def
	type flow struct {
		file *ast.File
		st   *ast.CreateFlow
	}
	var flows []flow
	for _, f := range files {
		b := newFileBinder(f)
		for _, st := range f.Statements {
			switch st := st.(type) {
			case *ast.CreateView: // bound when something reads it
			case *ast.CreateTable:
				name := st.Name.Last()
				if len(st.Name) != 1 {
					b.fail(st.Name.Pos(), "qualified table names such as "+st.Name.String()+" are not supported", "use the table name")
					continue
				}
				if d, dup := defs[name]; dup {
					b.fail(st.Name.Pos(), "table "+name+" is defined twice", "the first definition is at "+where(d.file, d.first))
					continue
				}
				d := &def{file: f, create: st, first: st.Name.Pos(), table: b.createTable(st)}
				if cfg.Defined != nil {
					cfg.Defined(name, where(f, st.Pos()))
				}
				defs[name] = d
				order = append(order, d)
			case *ast.CreateFlow:
				flows = append(flows, flow{f, st})
			default:
				b.fail(st.Pos(), "unsupported statement", "")
			}
		}
		if err := b.err(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, fl := range flows {
		b := newFileBinder(fl.file)
		b.flow(fl.st, defs)
		if err := b.err(); err != nil {
			errs = append(errs, err)
		}
	}
	var out []*plan.Table
	for _, d := range order {
		b := newFileBinder(d.file)
		if t := b.finish(d); t != nil {
			t.Query = b.firstRows(t.Query)
			out = append(out, t)
		}
		if err := b.err(); err != nil {
			errs = append(errs, err)
		}
	}
	views.bindRest()
	errs = append(errs, views.errs...)
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return out, nil
}

func where(f *ast.File, pos ast.Pos) string {
	if f.Name == "" {
		return pos.String()
	}
	return f.Name + ":" + pos.String()
}

// createTable binds CREATE STREAMING TABLE / MATERIALIZED VIEW.
func (b *binder) createTable(st *ast.CreateTable) *plan.Table {
	t := &plan.Table{Name: st.Name.Last(), Kind: plan.StreamingTable}
	if st.Kind == ast.MaterializedView {
		t.Kind = plan.MaterializedView
		if st.Query == nil {
			b.fail(st.Pos(), "materialized view "+t.Name+" needs AS query", "")
		}
	}
	if st.Comment != nil {
		t.Comment = st.Comment.Value
	}
	for _, p := range st.Properties {
		if t.Properties == nil {
			t.Properties = map[string]string{}
		}
		t.Properties[p.Key] = p.Value.Value
	}
	t.Contract = b.contract(st.Contract, st.Columns)
	c := &exprCtx{b: b, clause: "an expectation"}
	for _, con := range st.Constraints {
		t.Expectations = append(t.Expectations, plan.Expectation{
			Name: con.Name.Name, Cond: c.expr(con.Expect), Policy: policy(con.OnViolation),
		})
	}
	gateCtx := &exprCtx{b: b, clause: "a gate", gate: true}
	for _, gate := range st.Gates {
		t.Gates = append(t.Gates, plan.Gate{
			Name: gate.Name.Name, Cond: gateCtx.expr(gate.Rule), Grading: b.grading(gate),
		})
	}
	if st.Watermark != nil {
		t.Watermark = b.watermark(st, t)
	}
	if st.Query != nil {
		b.srcCtx = t.Name
		if call, hints := declaredDecimalHints(st.Columns, st.Query); call != nil {
			b.fileHints = map[*ast.TableFunc]string{call: hints}
		}
		if t.Kind == plan.StreamingTable {
			b.streaming = t.Name
		}
		t.Query = b.query(st.Query, nil)
		b.fileHints, b.streaming = nil, ""
	}
	return t
}

// declaredDecimalHints returns schema hints for the declared DECIMAL
// columns that a table's query takes straight from one read_files call:
// SELECT * or SELECT amount, with no grouping. The file source then reads
// those columns from the digits in the files (format.WithHints), so a
// 38-digit amount is exact. Without the hints a number is read as a
// DOUBLE, which keeps about 15 digits, and only then cast to the declared
// type. It returns nil when no declared decimal passes through.
func declaredDecimalHints(columns []*ast.ColumnDef, query *ast.Query) (*ast.TableFunc, string) {
	selection, simple := query.Body.(*ast.Select)
	if !simple || len(query.With) > 0 || len(selection.GroupBy) > 0 || selection.GroupByAll || selection.Having != nil {
		return nil, ""
	}
	call, fromFiles := selection.From.(*ast.TableFunc)
	if !fromFiles || call.Name != "read_files" {
		return nil, ""
	}
	var hints []string
	for _, column := range columns {
		kind, known := KindOf(column.Type.Name)
		if !known || kind != row.KindDecimal || len(column.Type.Params) != 2 || !passesThrough(selection.Items, column.Name.Name) {
			continue
		}
		quoted := "`" + strings.ReplaceAll(column.Name.Name, "`", "``") + "`"
		hints = append(hints, fmt.Sprintf("%s DECIMAL(%d,%d)", quoted, column.Type.Params[0], column.Type.Params[1]))
	}
	if len(hints) == 0 {
		return nil, ""
	}
	return call, strings.Join(hints, ", ")
}

// passesThrough reports whether a select list gives the input column name
// unchanged under the same name: through *, or as the bare column.
func passesThrough(items []*ast.SelectItem, name string) bool {
	for _, item := range items {
		switch expression := item.Expr.(type) {
		case *ast.Star:
			excepted := false
			for _, except := range expression.Except {
				excepted = excepted || strings.EqualFold(except.Parts[len(except.Parts)-1].Name, name)
			}
			if !excepted {
				return true
			}
		case *ast.ColumnRef:
			last := expression.Parts[len(expression.Parts)-1].Name
			if strings.EqualFold(last, name) && (item.Alias == nil || strings.EqualFold(item.Alias.Name, name)) {
				return true
			}
		}
	}
	return false
}

// watermark binds WATERMARK FOR column AS column [- INTERVAL ...].
func (binder *binder) watermark(create *ast.CreateTable, table *plan.Table) *plan.Watermark {
	mark := create.Watermark
	if table.Kind != plan.StreamingTable {
		binder.fail(mark.Pos(), "WATERMARK needs a streaming table", "a watermark bounds an append-only input; declare it on the streaming table this view reads")
		return nil
	}
	column := mark.Column.Name
	hint := "write the column, or the column minus an interval, such as " + column + " - INTERVAL '5' MINUTE, or for the integer SEQUENCE BY column of an AUTO CDC table minus a number, such as " + column + " - 1000"
	bound := &plan.Watermark{Column: column, Pos: binder.pos(mark.Pos())}
	ctx := &exprCtx{b: binder, clause: "a watermark"}
	switch delay := ctx.expr(mark.Delay).(type) {
	case plan.Col:
		if !strings.EqualFold(delay.Name, column) || delay.Table != "" {
			binder.fail(mark.Delay.Pos(), "WATERMARK FOR "+column+" must be computed from "+column, hint)
			return nil
		}
	case plan.Binary:
		left, isColumn := delay.L.(plan.Col)
		if delay.Op != plan.OpSub || !isColumn || !strings.EqualFold(left.Name, column) || left.Table != "" {
			binder.fail(mark.Delay.Pos(), "WATERMARK FOR "+column+" must be the column minus an interval or a number", hint)
			return nil
		}
		switch length := delay.R.(type) {
		case plan.Interval:
			bound.Delay = length.Length
		case plan.Lit:
			if length.Value.Kind() != row.KindInt {
				binder.fail(mark.Delay.Pos(), "WATERMARK FOR "+column+" must be the column minus an interval or a whole number", hint)
				return nil
			}
			bound.Lag = length.Value.Int()
		default:
			binder.fail(mark.Delay.Pos(), "WATERMARK FOR "+column+" must be the column minus an interval or a number", hint)
			return nil
		}
		if bound.Delay < 0 || bound.Lag < 0 {
			binder.fail(mark.Delay.Pos(), "the delay of a watermark cannot be negative", hint)
			return nil
		}
	default:
		binder.fail(mark.Delay.Pos(), "WATERMARK FOR "+column+" must be the column minus an interval", hint)
		return nil
	}
	return bound
}

func policy(v ast.Violation) plan.Policy {
	switch v {
	case ast.ViolationDropRow:
		return plan.Drop
	case ast.ViolationQuarantine:
		return plan.Quarantine
	case ast.ViolationFailUpdate:
		return plan.Fail
	}
	return plan.Warn
}

// grading reads the levels of a gate, or its simple form: no clause warns,
// and ON VIOLATION FAIL UPDATE refuses the update.
func (binding *binder) grading(gate *ast.Gate) plan.Grading {
	grading := plan.Grading{NonBlocking: gate.NonBlocking}
	if gate.Retries != nil {
		retries, err := strconv.Atoi(gate.Retries.Value)
		if err != nil || gate.Retries.Kind != ast.LitInt {
			binding.fail(gate.Retries.Pos(), "RETRIES takes a whole number, such as RETRIES 2", "")
		}
		grading.Retries = retries
	}
	if len(gate.Levels) == 0 {
		if gate.OnViolation == ast.ViolationFailUpdate {
			grading.Levels = dataflow.FailOnly().Levels
		} else {
			grading.Levels = dataflow.WarnOnly().Levels
		}
		return grading
	}
	if gate.OnViolation != ast.ViolationWarn {
		binding.fail(gate.Levels[0].Start, "a gate takes either ON VIOLATION or levels, not both", "write ERROR AT 1 THEN FAIL UPDATE")
	}
	for _, written := range gate.Levels {
		severity, _ := dataflow.ParseSeverity(written.Severity)
		level := plan.Level{Severity: severity, Action: plan.ActionLog}
		switch written.Action {
		case "FAIL UPDATE":
			level.Action = plan.ActionFailUpdate
		case "QUARANTINE":
			level.Action = plan.ActionQuarantine
		case "PAUSE PIPELINE":
			level.Action = plan.ActionPausePipeline
		}
		threshold := written.Threshold
		switch threshold.Kind {
		case ast.LitInt:
			count, err := strconv.ParseInt(threshold.Value, 10, 64)
			if err != nil || count < 1 {
				binding.fail(threshold.Pos(), "a count must be a whole number of 1 or more", "")
			}
			level.Count = count
		default:
			fraction, err := strconv.ParseFloat(strings.TrimRight(threshold.Value, "BDFbdf"), 64)
			if err != nil || fraction <= 0 || fraction >= 1 {
				binding.fail(threshold.Pos(), "a fraction must be above 0 and below 1, such as 0.05", "write a whole number for a count of failures")
			}
			level.Fraction = fraction
		}
		grading.Levels = append(grading.Levels, level)
	}
	return grading
}

// castColumns applies a declared schema: the output is the declared
// columns, each cast to its declared type.
func (b *binder) castColumns(n plan.Node, cols []*ast.ColumnDef) plan.Node {
	p := plan.Project{Input: n}
	for _, c := range cols {
		typ, ok := b.typeOf(c.Type)
		if !ok {
			continue
		}
		cast := plan.Cast{X: plan.Col{Name: c.Name.Name}, To: typ.kind, Precision: typ.precision, Scale: typ.scale, Nested: typ.nested}
		p.Items = append(p.Items, plan.Item{Expr: cast, Name: c.Name.Name})
	}
	return p
}

// flow binds CREATE FLOW into its target.
func (b *binder) flow(st *ast.CreateFlow, defs map[string]*def) {
	b.srcCtx = st.Name.Last()
	// Every flow writes into a streaming table.
	switch body := st.Body.(type) {
	case *ast.AutoCDC:
		b.streaming = body.Target.Last()
	case *ast.InsertInto:
		b.streaming = body.Target.Last()
	}
	defer func() { b.streaming = "" }()
	switch body := st.Body.(type) {
	case *ast.AutoCDC:
		d := b.target(body.Target, defs)
		if d == nil {
			return
		}
		if d.create.Query != nil || len(d.flows) > 0 {
			b.fail(body.Target.Pos(), "the target of AUTO CDC must be a streaming table with no query and no other flows", "declare it as: CREATE OR REFRESH STREAMING TABLE "+d.table.Name+";")
			return
		}
		if d.cdc != nil {
			b.fail(body.Target.Pos(), "table "+d.table.Name+" already has an AUTO CDC flow ("+d.cdc.Name.String()+")", "")
			return
		}
		d.cdc, d.cdcIn = st, b.file
		b.autoCDC(body, d.table)
	case *ast.InsertInto:
		d := b.target(body.Target, defs)
		if d == nil {
			return
		}
		if body.Once {
			b.fail(body.Pos(), "INSERT INTO ONCE is not supported", "")
			return
		}
		if d.cdc != nil {
			b.fail(body.Target.Pos(), "table "+d.table.Name+" has an AUTO CDC flow; it cannot also have append flows", "")
			return
		}
		d.flows = append(d.flows, b.query(body.Query, nil))
		d.fnames = append(d.fnames, "flow "+st.Name.String())
	default:
		b.fail(st.Pos(), "unsupported flow", "")
	}
}

func (b *binder) target(name ast.ObjectName, defs map[string]*def) *def {
	d, ok := defs[name.Last()]
	if !ok || len(name) != 1 {
		b.fail(name.Pos(), "unknown target table "+name.String(), DidYouMean(name.Last(), sortedKeys(defs)))
		return nil
	}
	if d.table.Kind != plan.StreamingTable {
		b.fail(name.Pos(), "a flow can write only into a streaming table; "+d.table.Name+" is a materialized view", "")
		return nil
	}
	return d
}

// autoCDC fills t from an AUTO CDC flow.
func (b *binder) autoCDC(a *ast.AutoCDC, t *plan.Table) {
	if a.TruncateWhen != nil {
		b.fail(a.TruncateWhen.Pos(), "APPLY AS TRUNCATE WHEN is not supported", "")
	}
	if a.TrackHistory != nil {
		b.fail(a.TrackHistory.Pos(), "TRACK HISTORY ON is not supported; SCD type 2 tracks every column", "")
	}
	t.Query = b.from(a.Source, nil)
	c := &exprCtx{b: b, clause: "AUTO CDC"}
	cdc := &plan.CDC{Sequence: c.expr(a.SequenceBy), IgnoreNullUpdates: a.IgnoreNullUpdates}
	for _, k := range a.Keys {
		cdc.Keys = append(cdc.Keys, k.Name)
	}
	rules := &exprCtx{b: b, clause: "ON UPDATE SET"}
	for _, rule := range a.OnUpdate {
		cdc.OnUpdate = append(cdc.OnUpdate, plan.MergeRule{Column: rule.Column.Name, Value: rules.expr(rule.Value), Pos: b.pos(rule.Pos())})
	}
	if a.DeleteWhen != nil {
		cdc.DeleteWhen = c.expr(a.DeleteWhen)
	}
	if s := a.Columns; s != nil {
		if s.Star {
			for _, e := range s.Except {
				cdc.Except = append(cdc.Except, e.Name)
			}
		} else {
			for _, e := range s.Columns {
				cdc.Columns = append(cdc.Columns, e.Name)
			}
		}
	}
	t.CDC = cdc
	t.Kind = plan.AutoCDC
	if a.SCDType == 2 {
		t.Kind = plan.AutoCDCHistory
	}
}

// finish completes a table once all flows are known.
func (b *binder) finish(d *def) *plan.Table {
	t := d.table
	if d.cdc != nil {
		if len(d.create.Columns) > 0 {
			b.fail(d.create.Columns[0].Pos(), "column definitions on an AUTO CDC target are not supported", "select the columns in the flow with COLUMNS (...)")
		}
		return t
	}
	inputs := d.flows
	if t.Query != nil {
		inputs = append([]plan.Node{t.Query}, inputs...)
	}
	if len(inputs) == 0 {
		b.fail(d.create.Pos(), "streaming table "+t.Name+" has no query and no flow writes to it", "add AS SELECT ..., or a CREATE FLOW ... INTO "+t.Name)
		return nil
	}
	cols := d.create.Columns
	if len(d.flows) == 0 {
		t.Query = inputs[0]
	} else {
		// INSERT INTO ... BY NAME: flows match the table's columns by name.
		u := plan.Union{Inputs: inputs, ByName: true}
		for _, c := range cols {
			u.Columns = append(u.Columns, c.Name.Name)
		}
		t.Query = u
		if b.cfg.Inputs != nil {
			var names []string
			if len(inputs) > len(d.flows) {
				names = append(names, "the table's query")
			}
			b.cfg.Inputs(t.Name, append(names, d.fnames...))
		}
	}
	if len(cols) > 0 {
		t.Query = b.castColumns(t.Query, cols)
	}
	return t
}

// Query binds one query, as for p.SQL in the Go API. name is used in error
// messages and to name read_files sources (<name>_files).
func Query(cfg *Config, name string, src string) (plan.Node, error) {
	q, err := parseQuery(name, src)
	if err != nil {
		return nil, err
	}
	b := newBinder(cfg, fragment(name, src))
	b.srcCtx = name
	n := b.firstRows(b.query(q, nil))
	return n, b.err()
}

// Expr binds one expression given as SQL text, such as "user_id IS NOT
// NULL". name is used in error messages. Aggregates are not allowed.
func Expr(cfg *Config, name, src string) (plan.Expr, error) {
	e, err := parseExpr(name, src)
	if err != nil {
		return nil, err
	}
	b := newBinder(cfg, fragment(name, src))
	c := &exprCtx{b: b, clause: name}
	out := c.expr(e)
	return out, b.err()
}

// GateRule binds the rule of a table-level gate given as SQL text, such as
// "unique(order_id)" or "row_count() >= 1". It differs from Expr in one
// way: the gate rules are left unresolved for plan to read, because they
// are about the table and not about one row.
func GateRule(cfg *Config, name, src string) (plan.Expr, error) {
	parsed, err := parseExpr(name, src)
	if err != nil {
		return nil, err
	}
	binder := newBinder(cfg, fragment(name, src))
	rule := &exprCtx{b: binder, clause: name, gate: true}
	out := rule.expr(parsed)
	return out, binder.err()
}

// SelectList binds select items given as SQL text, such as "lower(page) AS
// page" or "count(*) AS n", over the input n. Items with aggregates make a
// global aggregate (no GROUP BY).
func SelectList(cfg *Config, name string, n plan.Node, srcs []string) (plan.Node, error) {
	var items []*ast.SelectItem
	var errs []error
	var text []string
	for _, s := range srcs {
		it, err := parseSelectItem(name, s)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		items = append(items, it)
		text = append(text, s)
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	b := newBinder(cfg, fragment(name, text[0]))
	for _, t := range text {
		b.itemFiles = append(b.itemFiles, fragment(name, t))
	}
	sel := &ast.Select{Items: items}
	var out plan.Node
	agg := false
	for _, it := range items {
		agg = agg || containsAgg(it.Expr)
	}
	if agg {
		out = b.aggregate(sel, n, nil, scalarJoins{})
	} else {
		out = b.project(n, items, name)
	}
	return b.firstRows(out), b.err()
}
