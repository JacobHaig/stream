package plan

import (
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
)

// cdcOp compiles an AUTO CDC table: q is the stream of change events.
func cdcOp(t *Table, q *op, cfg dataflow.TableConfig, expects []dataflow.Expectation[row.Row], gates *[]dataflow.Gate[row.Row], ttl *stateTTL) (*op, error) {
	d := t.CDC
	if len(d.Keys) == 0 {
		return nil, bindErr("AUTO CDC needs at least one key column (KEYS)")
	}
	if d.Sequence == nil {
		return nil, bindErr("AUTO CDC needs a sequence (SEQUENCE BY)")
	}
	if len(d.Columns) > 0 && len(d.Except) > 0 {
		return nil, bindErr("AUTO CDC: set COLUMNS or COLUMNS * EXCEPT, not both")
	}
	var keys []bexpr
	for _, k := range d.Keys {
		b, err := bindExpr(Col{Name: k}, q.rel)
		if err != nil {
			return nil, prefixed("KEYS", err)
		}
		keys = append(keys, b)
	}
	seqB, err := bindExpr(d.Sequence, q.rel)
	if err != nil {
		return nil, prefixed("SEQUENCE BY", err)
	}
	seqKind := seqB.kind
	switch seqKind {
	case row.KindInt, row.KindTimestamp, row.KindDate:
	default:
		return nil, bindErr("SEQUENCE BY %s is %s, want an int, timestamp or date", d.Sequence, sqlType(seqKind))
	}
	var isDelete func(row.Row) bool
	if d.DeleteWhen != nil {
		b, err := bindExpr(d.DeleteWhen, q.rel)
		if err != nil {
			return nil, prefixed("APPLY AS DELETE WHEN", err)
		}
		if b.kind != row.KindBool && b.kind != row.KindNull {
			return nil, bindErr("APPLY AS DELETE WHEN %s is %s, want boolean", d.DeleteWhen, sqlType(b.kind))
		}
		isDelete = b.pred()
	}

	// Stored columns.
	wIn := q.rel.width()
	var pos []int
	live := q.rel.live
	switch {
	case len(d.Columns) > 0:
		live = false
		for _, name := range d.Columns {
			p, err := q.rel.lookup(Col{Name: name})
			if err != nil {
				return nil, prefixed("COLUMNS", err)
			}
			pos = append(pos, p)
		}
	default:
		drop := map[int]bool{}
		for _, name := range d.Except {
			p, err := q.rel.lookup(Col{Name: name})
			if err != nil {
				return nil, prefixed("COLUMNS * EXCEPT", err)
			}
			drop[p] = true
		}
		for i := range wIn {
			if !drop[i] {
				pos = append(pos, i)
			}
		}
	}
	rules, err := bindMergeRules(d, q.rel, pos)
	if err != nil {
		return nil, err
	}
	if rules != nil && ttl != nil {
		return nil, bindErr("%s is not supported with merge rules (ON UPDATE SET, IGNORE NULL UPDATES) yet", StateTTLProperty)
	}
	if t.Watermark != nil && ttl != nil {
		return nil, bindErr("%s and a WATERMARK on the sequence both bound the deleted keys of AUTO CDC table %s; the watermark drops a tombstone exactly when no older event can come, so remove %s",
			StateTTLProperty, quoteIdent(t.Name), StateTTLProperty)
	}
	cols := make([]relCol, len(pos))
	identity := len(pos) == wIn
	for i, p := range pos {
		cols[i] = q.rel.cols[p]
		cols[i].table = ""
		cols[i].floor = nil // a key's old row can change at any time
		identity = identity && p == i
	}
	history := t.Kind == AutoCDCHistory
	if history {
		live = false
		cols = append(cols, relCol{name: StartAtColumn, kind: seqKind}, relCol{name: EndAtColumn, kind: seqKind})
	}

	// Events with a NULL sequence are ignored.
	in, err := filterOp(q, IsNotNull(d.Sequence))
	if err != nil {
		return nil, err
	}
	if in != q {
		// For lineage the CDC node below already records the sequence as
		// the ordering of the events, so this filter would say the same
		// thing a second time under another name.
		in.indirect = nil
	}
	o := &op{rel: rel{cols: cols, live: live, retracts: "AUTO CDC table " + t.Name + " updates its rows"}.withEmpty(q.rel), inputs: []*op{in},
		keeps: &stateNote{}}
	if ttl != nil {
		o.keeps.ttl = ttl.text()
	}
	// A watermark on the sequence bounds what the stage keeps
	// (sequenceWatermark): the events of a table with merge rules or
	// history, the tombstones of a plain table. The order-free rules keep
	// one row per key and no tombstone, so they are bounded already, and
	// the watermark only drops late events.
	bounded := t.Watermark != nil && !(rules != nil && !history && orderFreeRules(d))
	if bounded {
		o.keeps.bound = t.Name + "." + t.Watermark.Column
	}
	// Lineage. A stored column is the event column it was taken from. The
	// history columns are generated, and hold the sequence value. The
	// keys, the sequence and the delete rule are indirect: they decide
	// which event wins for a key and whether it is a delete, and only the
	// ones that are also stored columns are in the row.
	o.provenance = make([]colFrom, 0, len(cols))
	for index, column := range pos {
		if rules != nil && rules.from[index].deps != nil {
			o.provenance = append(o.provenance, rules.from[index])
			continue
		}
		o.provenance = append(o.provenance, identityFrom(0, column))
	}
	if history {
		sequenceFrom := exprFrom(seqB, d.Sequence, q.rel, 0)
		sequenceFrom.origin = lineage.Generated
		o.provenance = append(o.provenance, sequenceFrom, sequenceFrom)
	}
	for _, key := range d.Keys {
		o.indirect = append(o.indirect, condDeps(Col{Name: key}, q.rel, 0, lineage.GroupBy)...)
	}
	o.indirect = append(o.indirect, condDeps(d.Sequence, q.rel, 0, lineage.Sort)...)
	if d.DeleteWhen != nil {
		o.indirect = append(o.indirect, condDeps(d.DeleteWhen, q.rel, 0, lineage.Conditional)...)
	}
	o.indirect = append(o.indirect, expectationDeps(t.Expectations, q.rel)...)
	o.schema = o.rel.schema()
	if identity && !history {
		o.schema = in.schema
	}
	detail := t.Kind.String() + " " + quoteIdent(t.Name) + " " + definitionCDC(d)
	o.explain = newExplain("table", detail, o.schema, in)
	schema := fixed(o.schema)
	switch {
	case identity && !history && live:
		schema = passThrough
	case live:
		schema = liveSchema(o.schema, cols, wIn)
	}
	nStored := len(pos)
	seqEval := seqB.eval
	seq := func(r row.Row) int64 { return seqInt(seqEval(r)) }
	kind := t.Kind
	o.add = func(g *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		key := keyFunc(keys)
		project := func(r row.Row) row.Row {
			out := r
			if !identity {
				out = row.Project(r, pos)
			}
			if live {
				if n := r.Len(); n > wIn {
					out = row.Concat(out, nStored, row.Project(r, span(wIn, n)))
				}
			} else if out.Len() > nStored {
				out = row.Project(out, span(0, nStored))
			}
			return out
		}
		var n *dataflow.TableNode[row.Row, row.Row]
		var floor func() (int64, bool)
		if bounded {
			floor = sequenceFloor(g.watermark(t.Name), seqKind)
		}
		if history {
			version := func(r row.Row, from, to int64, current bool) row.Row {
				end := row.Null()
				if !current {
					end = seqValue(seqKind, to)
				}
				return row.Concat(project(r), nStored, row.Make(seqValue(seqKind, from), end))
			}
			var stage dataflow.Stage[row.Row, row.Row]
			switch {
			case rules != nil && bounded:
				stage = dataflow.BoundedSCD2MergeStage(key, seq, isDelete, rules.merge, version, floor)
			case rules != nil:
				stage = dataflow.SCD2MergeStage(key, seq, isDelete, rules.merge, version)
			case bounded:
				stage = dataflow.BoundedSCD2Stage(key, seq, isDelete, version, floor)
			default:
				stage = dataflow.SCD2Stage(key, seq, isDelete, version)
			}
			n = dataflow.NewCDCTable(kind, cfg, ids[0], expects, stage)
		} else if rules != nil && orderFreeRules(d) {
			n = dataflow.NewCDCTable(kind, cfg, ids[0], expects, dataflow.SCD1FoldStage(key, seq, dataflow.CompareRows, rules.merge, project))
		} else if rules != nil && bounded {
			n = dataflow.NewCDCTable(kind, cfg, ids[0], expects, dataflow.BoundedSCD1MergeStage(key, seq, isDelete, rules.merge, project, floor))
		} else if rules != nil {
			n = dataflow.NewCDCTable(kind, cfg, ids[0], expects, dataflow.SCD1MergeStage(key, seq, isDelete, rules.merge, project))
		} else {
			st := dataflow.SCD1Stage(key, seq, isDelete, ttl.tombstones(g))
			if bounded {
				st = dataflow.BoundedSCD1Stage(key, seq, isDelete, floor)
			}
			if !identity || !live {
				st = dataflow.Project(st, project)
			}
			n = dataflow.NewCDCTable(kind, cfg, ids[0], expects, st)
		}
		if late := lateTest(t, q.rel, g); late != nil {
			n.QuarantineLate(late)
		}
		n.SetGates(*gates)
		return g.node(o.explain, dataflow.NewRowTable(n, []*row.Schema{in.schema}, o.schema, schema, detail))
	}
	return o, nil
}

// seqInt turns a sequence value into the int64 the CDC stages order by.
func seqInt(v row.Value) int64 {
	switch v.Kind() {
	case row.KindInt:
		return v.Int()
	case row.KindTimestamp:
		return v.Micros()
	case row.KindDate:
		return v.Days()
	}
	return 0
}

// seqValue is the inverse of seqInt.
func seqValue(k row.Kind, x int64) row.Value {
	switch k {
	case row.KindTimestamp:
		return row.TimestampMicros(x)
	case row.KindDate:
		return row.Date(x)
	}
	return row.Int(x)
}

func definitionCDC(d *CDC) string {
	s := "KEYS (" + identList(d.Keys) + ") SEQUENCE BY " + str(d.Sequence)
	if d.DeleteWhen != nil {
		s += " APPLY AS DELETE WHEN " + str(d.DeleteWhen)
	}
	if len(d.Columns) > 0 {
		s += " COLUMNS " + identList(d.Columns)
	}
	if len(d.Except) > 0 {
		s += " COLUMNS * EXCEPT (" + identList(d.Except) + ")"
	}
	if text := mergeText(d); text != "" {
		s += " " + text
	}
	return s
}
