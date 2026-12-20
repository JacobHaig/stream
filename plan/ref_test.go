package plan

import (
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The reference evaluator computes a query from scratch over the integrated
// inputs, with the textbook definition of each operator. It shares only
// expression evaluation (bindExpr) with the compiler; expressions have
// their own tests.

type bag map[row.Row]int64

type refRel struct {
	r    rel
	rows bag
}

type refEnv struct {
	sources map[string]*memSource
	data    map[string]bag // integrated source contents
	tables  map[string]refRel
}

func must[T any](x T, err error) T {
	if err != nil {
		panic(err)
	}
	return x
}

func (env *refEnv) eval(n Node) refRel {
	switch n := deref(n).(type) {
	case Scan:
		if n.Source != nil {
			name := n.Source.Name()
			return refRel{r: relOf(env.sources[name].schema, cmp(n.Alias, name)), rows: env.data[name]}
		}
		t := env.tables[n.Table]
		r := rel{cols: slices.Clone(t.r.cols)}
		for i := range r.cols {
			r.cols[i].table = cmp(n.Alias, n.Table)
		}
		return refRel{r: r, rows: t.rows}
	case Filter:
		in := env.eval(n.Input)
		b := must(bindExpr(n.Cond, in.r))
		out := bag{}
		for x, w := range in.rows {
			if isTrue(b.eval(x)) {
				out[x] += w
			}
		}
		return refRel{r: in.r, rows: out}
	case Project:
		in := env.eval(n.Input)
		var cols []relCol
		var evals []func(row.Row) row.Value
		for _, it := range n.Items {
			if it.Star {
				first := len(cols)
				for _, p := range must(expandStar(it, in.r)) {
					cols = append(cols, in.r.cols[p])
					evals = append(evals, func(x row.Row) row.Value { return x.Get(p) })
				}
				for _, rn := range it.Rename {
					for j := first; j < len(cols); j++ {
						if cols[j].name == rn.From {
							cols[j].name = rn.To
						}
					}
				}
			replace:
				for _, rp := range it.Replace {
					b := must(bindExpr(rp.Expr, in.r))
					c := relCol{name: rp.Name, kind: b.kind, decimal: b.decimal}
					if b.col >= 0 {
						c.table = in.r.cols[b.col].table
					}
					for j := first; j < len(cols); j++ {
						if cols[j].name == rp.Name {
							cols[j], evals[j] = c, b.eval
							continue replace
						}
					}
					cols = append(cols, c)
					evals = append(evals, b.eval)
				}
				continue
			}
			b := must(bindExpr(it.Expr, in.r))
			c := relCol{name: outName(it), kind: b.kind, decimal: b.decimal}
			if b.col >= 0 && !b.konst {
				c.table = in.r.cols[b.col].table
			}
			cols = append(cols, c)
			evals = append(evals, b.eval)
		}
		if n.Alias != "" {
			for i := range cols {
				cols[i].table = n.Alias
			}
		}
		out := bag{}
		for x, w := range in.rows {
			vals := make([]row.Value, len(evals))
			for i, f := range evals {
				vals[i] = f(x)
			}
			out[row.Make(vals...)] += w
		}
		return refRel{r: rel{cols: cols}, rows: clean(out)}
	case Aggregate:
		return env.aggregate(n)
	case Join:
		return env.join(n)
	case Union:
		if n.ByName {
			return env.unionByName(n)
		}
		var r rel
		var inputs []refRel
		for i, x := range n.Inputs {
			in := env.eval(x)
			inputs = append(inputs, in)
			if i == 0 {
				r = rel{cols: slices.Clone(in.r.cols)}
				for j := range r.cols {
					r.cols[j].table = ""
				}
			}
			for j, c := range in.r.cols {
				common, _ := commonType(r.cols[j].typ(), c.typ())
				r.cols[j].kind, r.cols[j].decimal = common.kind, common.decimal
			}
		}
		out := bag{}
		for _, in := range inputs {
			for x, w := range in.rows {
				vals := make([]row.Value, len(r.cols))
				for j, c := range r.cols {
					vals[j] = castValueTo(x.Get(j), c.kind, c.decimal, c.name)
				}
				out[row.Make(vals...)] += w
			}
		}
		return refRel{r: r, rows: clean(out)}
	case Distinct:
		in := env.eval(n.Input)
		out := bag{}
		for x, w := range in.rows {
			if w > 0 {
				out[x] = 1
			}
		}
		return refRel{r: in.r, rows: out}
	case RowNumber:
		return env.rowNumber(n)
	}
	panic(fmt.Sprintf("ref: %T", n))
}

// rowNumber keeps, for each partition, the present row that sorts first:
// by the order keys, then by its values column by column, then by its
// encoding.
func (env *refEnv) rowNumber(number RowNumber) refRel {
	input := env.eval(number.Input)
	partition := make([]bexpr, len(number.Partition))
	for index, expression := range number.Partition {
		partition[index] = must(bindExpr(expression, input.r))
	}
	order := make([]bexpr, len(number.Order))
	for index, key := range number.Order {
		order[index] = must(bindExpr(key.Expr, input.r))
	}
	before := func(first, second row.Row) bool {
		for index, key := range number.Order {
			left, right := order[index].eval(first), order[index].eval(second)
			switch {
			case left.IsNull() && right.IsNull():
				continue
			case left.IsNull():
				return !key.NullsLast
			case right.IsNull():
				return key.NullsLast
			}
			result := row.Compare(left, right)
			if key.Desc {
				result = -result
			}
			if result != 0 {
				return result < 0
			}
		}
		// A row does not store the NULLs at its end: past its last
		// value, Get returns NULL, which sorts first.
		for index := range max(first.Len(), second.Len()) {
			if result := row.Compare(first.Get(index), second.Get(index)); result != 0 {
				return result < 0
			}
		}
		return first.Encoding() < second.Encoding()
	}
	kept := map[row.Row]row.Row{}
	for record, weight := range input.rows {
		if weight <= 0 {
			continue
		}
		values := make([]row.Value, len(partition))
		for index, expression := range partition {
			values[index] = expression.eval(record)
		}
		key := row.Make(values...)
		if best, seen := kept[key]; !seen || before(record, best) {
			kept[key] = record
		}
	}
	out := bag{}
	for _, record := range kept {
		out[row.Concat(record, input.r.width(), row.Make(row.Int(1)))] = 1
	}
	columns := append(slices.Clone(input.r.cols), relCol{name: number.Name, kind: row.KindInt})
	return refRel{r: rel{cols: columns}, rows: out}
}

func (env *refEnv) unionByName(n Union) refRel {
	var inputs []refRel
	var cols []relCol
	find := func(name string) int {
		for j, c := range cols {
			if c.name == name {
				return j
			}
		}
		return -1
	}
	for _, name := range n.Columns {
		cols = append(cols, relCol{name: name})
	}
	for _, x := range n.Inputs {
		in := env.eval(x)
		inputs = append(inputs, in)
		for _, c := range in.r.cols {
			j := find(c.name)
			switch {
			case j < 0:
				cols = append(cols, relCol{name: c.name, kind: c.kind})
			case cols[j].kind == row.KindNull:
				cols[j].kind = c.kind
			default:
				cols[j].kind, _ = commonKind(cols[j].kind, c.kind)
			}
		}
	}
	out := bag{}
	for _, in := range inputs {
		for x, w := range in.rows {
			vals := make([]row.Value, len(cols))
			for j, c := range in.r.cols {
				k := find(c.name)
				vals[k] = x.Get(j)
				if !vals[k].IsNull() && cols[k].kind != row.KindNull {
					vals[k] = castValue(vals[k], cols[k].kind)
				}
			}
			out[row.Make(vals...)] += w
		}
	}
	return refRel{r: rel{cols: cols}, rows: clean(out)}
}

func clean(b bag) bag {
	for x, w := range b {
		if w == 0 {
			delete(b, x)
		}
	}
	return b
}

func (env *refEnv) aggregate(n Aggregate) refRel {
	in := env.eval(n.Input)
	var cols []relCol
	var keys []func(row.Row) row.Value
	for _, it := range n.Keys {
		b := must(bindExpr(it.Expr, in.r))
		c := relCol{name: outName(it), kind: b.kind, decimal: b.decimal}
		if b.col >= 0 {
			c.table = in.r.cols[b.col].table
		}
		cols = append(cols, c)
		keys = append(keys, b.eval)
	}
	type grp struct {
		key  row.Row
		rows []zset.Change[row.Row]
	}
	groups := map[row.Row]*grp{}
	for x, w := range in.rows {
		vals := make([]row.Value, len(keys))
		for i, f := range keys {
			vals[i] = f(x)
		}
		k := row.Make(vals...)
		if groups[k] == nil {
			groups[k] = &grp{key: k}
		}
		groups[k].rows = append(groups[k].rows, zset.Change[row.Row]{Row: x, Weight: w})
	}
	var specs []aggSpec
	for _, a := range n.Aggs {
		sp := must(bindAgg(a, in.r))
		specs = append(specs, sp)
		name := a.Name
		if name == "" {
			name = a.call()
		}
		cols = append(cols, relCol{name: name, kind: sp.kind, decimal: sp.decimal})
	}
	out := bag{}
	for _, g := range groups {
		var total int64
		for _, c := range g.rows {
			total += c.Weight
		}
		if total <= 0 {
			continue
		}
		vals := make([]row.Value, len(specs))
		for i, sp := range specs {
			vals[i] = refAgg(sp, g.rows)
		}
		out[row.Concat(g.key, len(keys), row.Make(vals...))]++
	}
	return refRel{r: rel{cols: cols}, rows: out}
}

// refAgg computes one aggregate of a group from scratch.
func refAgg(sp aggSpec, rows []zset.Change[row.Row]) row.Value {
	argRow := func(x row.Row) (row.Row, bool) {
		vals := make([]row.Value, len(sp.args))
		for i, f := range sp.args {
			vals[i] = f(x)
			if vals[i].IsNull() {
				return row.Row{}, false
			}
		}
		return row.Make(vals...), true
	}
	switch sp.fn {
	case AggCount:
		var n int64
		seen := map[row.Row]int64{}
		for _, c := range rows {
			if len(sp.args) == 0 {
				n += c.Weight
				continue
			}
			a, ok := argRow(c.Row)
			if !ok {
				continue
			}
			if sp.distinct {
				seen[a] += c.Weight
			} else {
				n += c.Weight
			}
		}
		if sp.distinct {
			for _, w := range seen {
				if w > 0 {
					n++
				}
			}
		}
		return row.Int(n)
	case AggCountIf:
		var n int64
		for _, c := range rows {
			if isTrue(sp.args[0](c.Row)) {
				n += c.Weight
			}
		}
		return row.Int(n)
	case AggMin, AggMax:
		var best row.Value
		for _, c := range rows {
			v := sp.args[0](c.Row)
			if v.IsNull() || c.Weight <= 0 {
				continue
			}
			if best.IsNull() || (sp.fn == AggMin && row.Compare(v, best) < 0) || (sp.fn == AggMax && row.Compare(v, best) > 0) {
				best = v
			}
		}
		return best
	case AggVarPop, AggVarSamp, AggStddevPop, AggStddevSamp:
		return refSpread(sp, rows)
	}
	// sum, avg
	vals := map[row.Value]int64{}
	for _, c := range rows {
		v := sp.args[0](c.Row)
		if v.IsNull() {
			continue
		}
		vals[v] += c.Weight
	}
	// big.Rat never rounds, so this is the sum whatever the order.
	total, count := new(big.Rat), int64(0)
	var missing, plusInf, minusInf bool
	isFloat := sp.kind == row.KindFloat
	for value, weight := range vals {
		if sp.distinct {
			if weight <= 0 {
				continue
			}
			weight = 1
		}
		if weight == 0 {
			continue
		}
		count += weight
		term := new(big.Rat)
		if value.Kind() == row.KindInt {
			term.SetInt64(value.Int())
		} else if value.Kind() == row.KindDecimal {
			exact, ok := new(big.Rat).SetString(value.String())
			if !ok {
				panic(value)
			}
			term.Set(exact)
		} else {
			isFloat = true
			switch number := value.Float(); {
			case math.IsNaN(number):
				missing = true
			case math.IsInf(number, 0):
				plusInf, minusInf = plusInf || number > 0, minusInf || number < 0
			default:
				term.SetFloat64(number)
			}
		}
		total.Add(total, term.Mul(term, new(big.Rat).SetInt64(weight)))
	}
	if count <= 0 {
		return row.Null()
	}
	switch {
	case missing, plusInf && minusInf:
		return row.Float(math.NaN())
	case plusInf:
		return row.Float(math.Inf(1))
	case minusInf:
		return row.Float(math.Inf(-1))
	}
	if sp.kind == row.KindDecimal {
		if sp.fn == AggAvg {
			total.Quo(total, new(big.Rat).SetInt64(count))
		}
		return refDecimal(total, sp.decimal.scale)
	}
	if sp.fn == AggSum && !isFloat {
		return row.Int(total.Num().Int64())
	}
	if sp.fn == AggAvg {
		total.Quo(total, new(big.Rat).SetInt64(count))
	}
	nearest, _ := total.Float64()
	return row.Float(nearest)
}

// refSpread is a variance or a standard deviation worked out from scratch:
// the mean first, then the squares of the distances from it, all in
// big.Rat, which is another way to the same exact number.
func refSpread(sp aggSpec, rows []zset.Change[row.Row]) row.Value {
	weights := map[row.Value]int64{}
	for _, change := range rows {
		if value := sp.args[0](change.Row); !value.IsNull() {
			weights[value] += change.Weight
		}
	}
	exact := map[row.Value]*big.Rat{}
	count, total, special := int64(0), new(big.Rat), false
	for value, weight := range weights {
		if sp.distinct {
			if weight <= 0 {
				continue
			}
			weight = 1
		}
		if weight == 0 {
			continue
		}
		count += weight
		term := new(big.Rat)
		switch value.Kind() {
		case row.KindFloat:
			if number := value.Float(); math.IsNaN(number) || math.IsInf(number, 0) {
				special = true
				continue
			}
			term.SetFloat64(value.Float())
		case row.KindInt:
			term.SetInt64(value.Int())
		default:
			term.SetString(value.String())
		}
		exact[value] = term
		total.Add(total, new(big.Rat).Mul(term, big.NewRat(weight, 1)))
	}
	sample := sp.fn == AggVarSamp || sp.fn == AggStddevSamp
	if count <= 0 || sample && count < 2 {
		return row.Null()
	}
	if special {
		return row.Float(math.NaN())
	}
	mean := new(big.Rat).Quo(total, big.NewRat(count, 1))
	spread := new(big.Rat)
	for value, term := range exact {
		weight := weights[value]
		if sp.distinct {
			weight = 1
		}
		distance := new(big.Rat).Sub(term, mean)
		spread.Add(spread, distance.Mul(distance, distance).Mul(distance, big.NewRat(weight, 1)))
	}
	if sample {
		spread.Quo(spread, big.NewRat(count-1, 1))
	} else {
		spread.Quo(spread, big.NewRat(count, 1))
	}
	if sp.fn == AggVarPop || sp.fn == AggVarSamp {
		variance, _ := spread.Float64()
		return row.Float(variance)
	}
	root := new(big.Float).SetPrec(256).SetRat(spread)
	deviation, _ := root.Sqrt(root).Float64()
	return row.Float(deviation)
}

func (env *refEnv) join(j Join) refRel {
	l, r := env.eval(j.Left), env.eval(j.Right)
	lw := l.r.width()
	comb := rel{cols: append(slices.Clone(l.r.cols), r.r.cols...)}
	on := func(row.Row) bool { return true }
	if j.On != nil {
		on = must(bindExpr(j.On, comb)).pred()
	}
	pair := func(a, b row.Row) row.Row { return row.Concat(a, lw, b) }
	out := bag{}
	rMatched := map[row.Row]bool{}
	for a, wa := range l.rows {
		matched := false
		for b, wb := range r.rows {
			if !on(pair(a, b)) {
				continue
			}
			matched = true
			rMatched[b] = true
			if j.Kind != SemiJoin && j.Kind != AntiJoin {
				out[pair(a, b)] += wa * wb
			}
		}
		switch {
		case j.Kind == SemiJoin && matched, j.Kind == AntiJoin && !matched:
			out[a] += wa
		case !matched && (j.Kind == LeftJoin || j.Kind == FullJoin):
			out[a] += wa
		}
	}
	if j.Kind == RightJoin || j.Kind == FullJoin {
		for b, wb := range r.rows {
			if !rMatched[b] {
				out[row.Concat(row.Row{}, lw, b)] += wb
			}
		}
	}
	if j.Kind == SemiJoin || j.Kind == AntiJoin {
		return refRel{r: l.r, rows: clean(out)}
	}
	return refRel{r: comb, rows: clean(out)}
}

// Random data.

var testA = &memSource{name: "a", schema: schema("k int, v int, f double, s string, m decimal(12;2)"), retracting: true}
var testB = &memSource{name: "b", schema: schema("k int, w int, s string"), retracting: true}

func pick[T any](rng *rand.Rand, xs ...T) T { return xs[rng.IntN(len(xs))] }

func randValue(rng *rand.Rand, k row.Kind) row.Value {
	if rng.IntN(6) == 0 {
		return row.Null()
	}
	switch k {
	case row.KindInt:
		return row.Int(int64(rng.IntN(8) - 2))
	case row.KindFloat:
		// Tenths are not whole in binary, and the others are far apart or
		// not finite: a sum that rounds on the way, or that forgets what
		// it rounded, differs from the reference.
		if rng.IntN(4) == 0 {
			return row.Float(pick(rng, 1e16, -1e16, 1e308, 1e-300, 5e-324, math.Inf(1), math.NaN()))
		}
		return row.Float(float64(rng.IntN(120)-40) / 10)
	case row.KindString:
		return row.String(pick(rng, "a", "b", "c", "B", "ab"))
	case row.KindDecimal:
		// Cents, at the scale of the test column, and the largest that
		// DECIMAL(12, 2) holds.
		if rng.IntN(5) == 0 {
			return row.Decimal(0, 999_999_999_999, 2)
		}
		cents := int64(rng.IntN(2001) - 1000)
		return row.Decimal(cents>>63, uint64(cents), 2)
	}
	panic(k)
}

func randRow(rng *rand.Rand, s *row.Schema) row.Row {
	vals := make([]row.Value, s.Len())
	for i := range vals {
		vals[i] = randValue(rng, s.Column(i).Kind)
	}
	// Small key domain, so joins and groups hit.
	if rng.IntN(5) > 0 {
		vals[0] = row.Int(int64(rng.IntN(4)))
	}
	return row.Make(vals...)
}

// randBatch returns a batch of inserts and retractions of rows that are in
// cur, and applies it to cur.
func randBatch(rng *rand.Rand, s *row.Schema, cur bag) Batch {
	b := Batch{Schema: s}
	for range rng.IntN(7) {
		x := randRow(rng, s)
		w := int64(1 + rng.IntN(2)/1*boolInt(rng.IntN(5) == 0))
		b.Rows = append(b.Rows, zset.Change[row.Row]{Row: x, Weight: w})
		cur[x] += w
	}
	var present []row.Row
	for x := range cur {
		present = append(present, x)
	}
	slices.SortFunc(present, func(a, b row.Row) int { return cmpStr(a.Encoding(), b.Encoding()) })
	for range rng.IntN(4) {
		if len(present) == 0 {
			break
		}
		x := present[rng.IntN(len(present))]
		if cur[x] <= 0 {
			continue
		}
		b.Rows = append(b.Rows, zset.Change[row.Row]{Row: x, Weight: -1})
		cur[x]--
		if cur[x] == 0 {
			delete(cur, x)
		}
	}
	return b
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func cmpStr(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// refQueries are the queries checked against the reference. Every operator
// kind appears, over sources that retract.
// refDecimal returns an exact fraction rounded half away from zero to
// scale, as a decimal value.
func refDecimal(exact *big.Rat, scale int) row.Value {
	scaled := new(big.Rat).Mul(exact, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)))
	whole, rest := new(big.Int).QuoRem(scaled.Num(), scaled.Denom(), new(big.Int))
	if twice := new(big.Int).Lsh(rest.Abs(rest), 1); twice.Cmp(scaled.Denom()) >= 0 {
		whole.Add(whole, big.NewInt(int64(scaled.Sign())))
	}
	text := whole.String()
	negative := strings.HasPrefix(text, "-")
	text = strings.TrimPrefix(text, "-")
	for len(text) <= scale {
		text = "0" + text
	}
	if scale > 0 {
		text = text[:len(text)-scale] + "." + text[len(text)-scale:]
	}
	if negative {
		text = "-" + text
	}
	value, err := row.ParseDecimal(text, MaxDecimalPrecision, scale)
	if err != nil {
		panic(err)
	}
	return value
}

func refQueries() map[string]Node {
	a := Scan{Source: testA}
	b := Scan{Source: testB}
	aa := Scan{Source: testA, Alias: "x"}
	bb := Scan{Source: testB, Alias: "y"}
	on := Eq(C("x.k"), C("y.k"))
	onResid := And(on, Lt(C("x.v"), C("y.w")))
	q := map[string]Node{
		"filter":         Filter{Input: a, Cond: And(Gt(C("v"), V(1)), Ne(C("s"), V("b")))},
		"filter_or_null": Filter{Input: a, Cond: Or(IsNull(C("v")), Between{X: C("f"), Lo: V(-1), Hi: V(1)})},
		"project": Project{Input: a, Items: []Item{
			{Expr: C("k")},
			{Expr: Add(Mul(C("v"), V(2)), V(1)), Name: "x"},
			{Expr: Fn("upper", C("s")), Name: "u"},
			{Expr: Case{Whens: []When{{Cond: Gt(C("v"), V(2)), Then: V("hi")}}, Else: V("lo")}, Name: "c"},
			{Expr: Div(C("f"), C("v")), Name: "d"},
			{Expr: Fn("coalesce", C("s"), V("?")), Name: "s2"},
		}},
		"star_replace": Project{Input: a, Items: []Item{{Star: true,
			Replace: []Item{{Expr: Fn("upper", C("s")), Name: "s"}, {Expr: Mul(C("v"), C("k")), Name: "vk"}},
			Rename:  []Rename{{From: "f", To: "ff"}}}}},
		"project_star_except": Project{Input: a, Items: []Item{{Star: true, Except: []string{"f"}}, {Expr: Like{X: C("s"), Pattern: V("a%")}, Name: "l"}}},
		"group": Aggregate{Input: a, Keys: []Item{{Expr: C("k")}}, Aggs: []Agg{
			{Func: AggCount},
			{Func: AggCount, Args: []Expr{C("v")}},
			{Func: AggCount, Args: []Expr{C("s")}, Distinct: true},
			{Func: AggSum, Args: []Expr{C("v")}},
			{Func: AggSum, Args: []Expr{C("f")}},
			{Func: AggSum, Args: []Expr{C("v")}, Distinct: true},
			{Func: AggSum, Args: []Expr{C("f")}, Distinct: true},
			{Func: AggAvg, Args: []Expr{C("v")}},
			{Func: AggAvg, Args: []Expr{C("f")}},
			{Func: AggAvg, Args: []Expr{C("f")}, Distinct: true},
			{Func: AggMin, Args: []Expr{C("s")}},
			{Func: AggMax, Args: []Expr{C("f")}},
			{Func: AggCountIf, Args: []Expr{Gt(C("v"), V(2))}},
			{Func: AggVarPop, Args: []Expr{C("v")}},
			{Func: AggVarSamp, Args: []Expr{C("v")}},
			{Func: AggStddevPop, Args: []Expr{C("f")}},
			{Func: AggStddevSamp, Args: []Expr{C("f")}},
			{Func: AggVarSamp, Args: []Expr{C("f")}},
			{Func: AggStddevSamp, Args: []Expr{C("v")}, Distinct: true},
		}},
		"group_expr": Aggregate{Input: a, Keys: []Item{{Expr: Fn("lower", C("s")), Name: "ls"}, {Expr: IsNull(C("v")), Name: "nv"}},
			Aggs: []Agg{{Func: AggSum, Args: []Expr{Add(C("v"), C("f"))}}, {Func: AggCount, Args: []Expr{C("k"), C("v")}, Distinct: true}}},
		"global":      Aggregate{Input: a, Aggs: []Agg{{Func: AggCount}, {Func: AggMax, Args: []Expr{C("v")}}}},
		"inner":       Join{Left: aa, Right: bb, Kind: InnerJoin, On: on},
		"left":        Join{Left: aa, Right: bb, Kind: LeftJoin, On: on},
		"right":       Join{Left: aa, Right: bb, Kind: RightJoin, On: on},
		"full":        Join{Left: aa, Right: bb, Kind: FullJoin, On: on},
		"semi":        Join{Left: aa, Right: bb, Kind: SemiJoin, On: on},
		"anti":        Join{Left: aa, Right: bb, Kind: AntiJoin, On: on},
		"inner_resid": Join{Left: aa, Right: bb, Kind: InnerJoin, On: onResid},
		"left_resid":  Join{Left: aa, Right: bb, Kind: LeftJoin, On: onResid},
		"right_resid": Join{Left: aa, Right: bb, Kind: RightJoin, On: onResid},
		"full_resid":  Join{Left: aa, Right: bb, Kind: FullJoin, On: onResid},
		"semi_resid":  Join{Left: aa, Right: bb, Kind: SemiJoin, On: onResid},
		"anti_resid":  Join{Left: aa, Right: bb, Kind: AntiJoin, On: onResid},
		"left_on_sides": Join{Left: aa, Right: bb, Kind: LeftJoin,
			On: And(on, Gt(C("y.w"), V(0)), Ne(C("x.s"), V("a")))},
		"full_float_key": Join{Left: aa, Right: bb, Kind: FullJoin, On: Eq(C("x.f"), C("y.w"))},
		"cross_resid":    Join{Left: aa, Right: bb, Kind: LeftJoin, On: Lt(C("x.v"), C("y.w"))},
		"two_keys":       Join{Left: aa, Right: bb, Kind: InnerJoin, On: And(on, Eq(C("y.s"), C("x.s")))},
		// Filter pushdown and projection narrowing.
		"where_join": Filter{Input: Join{Left: aa, Right: bb, Kind: LeftJoin, On: on},
			Cond: And(Gt(C("x.v"), V(0)), IsNull(C("y.w")), Ne(C("x.s"), C("y.s")))},
		"where_left_null": Filter{Input: Join{Left: aa, Right: bb, Kind: LeftJoin, On: on}, Cond: IsNull(C("y.w"))},
		"where_semi":      Filter{Input: Join{Left: aa, Right: bb, Kind: AntiJoin, On: on}, Cond: Gt(C("v"), V(0))},
		"where_full":      Filter{Input: Join{Left: aa, Right: bb, Kind: FullJoin, On: on}, Cond: Gt(C("x.v"), V(0))},
		"where_right":     Filter{Input: Join{Left: aa, Right: bb, Kind: RightJoin, On: on}, Cond: And(Gt(C("y.w"), V(0)), Gt(C("x.v"), V(0)))},
		"narrow": Project{Input: Join{Left: aa, Right: bb, Kind: InnerJoin, On: on},
			Items: []Item{{Expr: C("x.v")}, {Expr: C("y.w")}}},
		// A projection of plain columns straight over a join is folded
		// into the join, which then writes these rows itself. Every
		// join kind it folds into needs a case here, because an outer
		// join's unmatched rows take a path of their own, and so does
		// a side whose columns all come out NULL.
		"narrow_left": Project{Input: Join{Left: aa, Right: bb, Kind: LeftJoin, On: on},
			Items: []Item{{Expr: C("y.w")}, {Expr: C("x.v")}, {Expr: C("y.s")}}},
		"narrow_right": Project{Input: Join{Left: aa, Right: bb, Kind: RightJoin, On: on},
			Items: []Item{{Expr: C("x.s")}, {Expr: C("y.w")}}},
		"narrow_full": Project{Input: Join{Left: aa, Right: bb, Kind: FullJoin, On: on},
			Items: []Item{{Expr: C("y.w")}, {Expr: C("x.v")}}},
		// The same column twice, and the right side only: the folded
		// row is built from a position list, not from the input's
		// order, and a row of nothing but NULLs must still vanish.
		"narrow_repeat": Project{Input: Join{Left: aa, Right: bb, Kind: FullJoin, On: on},
			Items: []Item{{Expr: C("y.w"), Name: "w1"}, {Expr: C("y.w"), Name: "w2"}}},
		"agg_join": Aggregate{Input: Join{Left: aa, Right: bb, Kind: FullJoin, On: on},
			Keys: []Item{{Expr: C("y.s")}}, Aggs: []Agg{{Func: AggSum, Args: []Expr{C("x.v")}}, {Func: AggCount}}},
		"lookup_free_three": Join{Left: Join{Left: aa, Right: bb, Kind: InnerJoin, On: on},
			Right: Scan{Source: testB, Alias: "z"}, Kind: LeftJoin, On: Eq(C("z.w"), C("x.v"))},
		"union": Union{Inputs: []Node{
			Project{Input: a, Items: []Item{{Expr: C("k")}, {Expr: C("s")}}},
			Project{Input: b, Items: []Item{{Expr: C("k")}, {Expr: C("s")}}},
		}},
		"union_widen": Union{Inputs: []Node{
			Project{Input: a, Items: []Item{{Expr: C("f")}}},
			Project{Input: b, Items: []Item{{Expr: C("w")}}},
		}},
		"union_by_name": Union{ByName: true, Inputs: []Node{
			Project{Input: a, Items: []Item{{Expr: C("k")}, {Expr: C("s")}, {Expr: C("v")}}},
			Project{Input: b, Items: []Item{{Expr: C("s")}, {Expr: C("w"), Name: "f"}, {Expr: C("k")}}},
			Project{Input: a, Items: []Item{{Expr: C("f")}, {Expr: Fn("upper", C("s")), Name: "t"}}},
		}},
		"union_by_name_cols": Union{ByName: true, Columns: []string{"s", "missing", "k"}, Inputs: []Node{
			Project{Input: b, Items: []Item{{Expr: C("k")}, {Expr: C("s")}}},
			Project{Input: a, Items: []Item{{Expr: C("s")}, {Expr: C("f"), Name: "k"}}},
		}},
		// Exact decimals: sums and means under retractions, type rules,
		// and a column that widens in a union.
		"decimal_group": Aggregate{Input: a, Keys: []Item{{Expr: C("k")}}, Aggs: []Agg{
			{Func: AggSum, Args: []Expr{C("m")}},
			{Func: AggAvg, Args: []Expr{C("m")}},
			{Func: AggSum, Args: []Expr{C("m")}, Distinct: true},
			{Func: AggAvg, Args: []Expr{C("m")}, Distinct: true},
			{Func: AggMin, Args: []Expr{C("m")}},
			{Func: AggMax, Args: []Expr{C("m")}},
			{Func: AggSum, Args: []Expr{Mul(C("m"), C("v"))}, Name: "mv"},
			{Func: AggSum, Args: []Expr{Div(C("m"), V(3))}, Name: "third"},
			{Func: AggVarPop, Args: []Expr{C("m")}},
			{Func: AggVarSamp, Args: []Expr{C("m")}},
			{Func: AggStddevSamp, Args: []Expr{C("m")}},
			{Func: AggStddevPop, Args: []Expr{C("m")}, Distinct: true},
		}},
		"decimal_by_value": Aggregate{Input: a, Keys: []Item{{Expr: C("m")}}, Aggs: []Agg{{Func: AggCount}}},
		"decimal_project": Project{Input: a, Items: []Item{
			{Expr: C("k")},
			{Expr: Add(C("m"), C("v")), Name: "plus"},
			{Expr: Sub(C("m"), V(row.Decimal(0, 5, 3))), Name: "minus"},
			{Expr: Mul(C("m"), C("m")), Name: "square"},
			{Expr: Div(C("m"), C("v")), Name: "per"},
			{Expr: Binary{Op: OpMod, L: C("m"), R: C("v")}, Name: "rest"},
			{Expr: Add(C("m"), C("f")), Name: "float"},
			{Expr: Unary{Op: OpNeg, X: C("m")}, Name: "neg"},
			{Expr: Fn("abs", C("m")), Name: "abs"},
			{Expr: Fn("round", C("m"), V(1)), Name: "round1"},
			{Expr: Fn("round", C("m"), V(-2)), Name: "round_hundreds"},
			{Expr: Cast{X: C("m"), To: row.KindInt}, Name: "whole"},
			{Expr: Fn("coalesce", C("m"), C("v")), Name: "either"},
			{Expr: Case{Whens: []When{{Cond: Gt(C("m"), V(0)), Then: C("m")}}, Else: V(row.Decimal(0, 1, 4))}, Name: "positive"},
			{Expr: In{X: C("m"), List: []Expr{V(0), V(row.Decimal(0, 150, 2)), V(-2.5)}}, Name: "listed"},
		}},
		"decimal_union": Union{Inputs: []Node{
			Project{Input: a, Items: []Item{{Expr: C("m")}}},
			Project{Input: b, Items: []Item{{Expr: C("w")}}},
		}},
		"distinct": Distinct{Input: Project{Input: a, Items: []Item{{Expr: C("k")}, {Expr: C("s")}}}},
		// row_number() = 1: by a column, an expression, ties on every
		// column, NULL first and last, and no partition at all.
		"row_number": RowNumber{Input: a, Partition: []Expr{C("k")}, Name: "rn", Limit: 1,
			Order: []SortKey{{Expr: C("v"), Desc: true, NullsLast: true}}},
		"row_number_expr": RowNumber{Input: a, Partition: []Expr{Fn("lower", C("s")), IsNull(C("v"))}, Name: "n", Limit: 1,
			Order: []SortKey{{Expr: Add(C("v"), C("k"))}, {Expr: C("f"), Desc: true}}},
		"row_number_nulls": RowNumber{Input: b, Partition: []Expr{C("s")}, Name: "rn", Limit: 1,
			Order: []SortKey{{Expr: C("w"), NullsLast: true}}},
		"row_number_whole": RowNumber{Input: Project{Input: a, Items: []Item{{Expr: C("k")}, {Expr: C("s")}}}, Name: "rn", Limit: 1,
			Order: []SortKey{{Expr: C("s"), Desc: true}}},
		"row_number_join": RowNumber{Input: Join{Left: aa, Right: bb, Kind: InnerJoin, On: on}, Partition: []Expr{C("x.k")},
			Name: "rn", Limit: 1, Order: []SortKey{{Expr: C("y.w"), Desc: true, NullsLast: true}}},
		"having": Filter{Input: Aggregate{Input: b, Keys: []Item{{Expr: C("s")}}, Aggs: []Agg{{Func: AggCount, Name: "n"}}},
			Cond: Gt(C("n"), V(1))},
	}
	return q
}

func TestOperatorsMatchReference(t *testing.T) {
	queries := refQueries()
	var names []string
	for n := range queries {
		names = append(names, n)
	}
	slices.Sort(names)
	var tables []*Table
	for _, n := range names {
		tables = append(tables, mv(n, queries[n]))
	}
	// A view over a view, through a table scan.
	tables = append(tables, mv("of_view", Filter{Input: Scan{Table: "group", Alias: "g"}, Cond: Gt(C("g.count(*)"), V(1))}))
	queries["of_view"] = Filter{Input: Scan{Table: "group", Alias: "g"}, Cond: Gt(C("g.count(*)"), V(1))}
	names = append(names, "of_view")

	for seed := range uint64(20) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 7))
			prog := compileT(t, &Pipeline{Name: "ref", Parallelism: 1 + int(seed%3), Tables: tables})
			r := newRunner(t, prog)
			env := &refEnv{sources: map[string]*memSource{"a": testA, "b": testB},
				data: map[string]bag{"a": {}, "b": {}}}
			for step := range 12 {
				in := map[string]Batch{"a": randBatch(rng, testA.schema, env.data["a"])}
				if rng.IntN(3) > 0 {
					in["b"] = randBatch(rng, testB.schema, env.data["b"])
				}
				r.mustStep(in)
				env.tables = map[string]refRel{}
				for _, n := range names {
					want := env.eval(queries[n])
					env.tables[n] = want
					if got, w := r.rows(n), bagText(want.rows); !slices.Equal(got, w) {
						t.Fatalf("step %d: table %s:\n got %v\nwant %v", step, n, got, w)
					}
				}
			}
		})
	}
}
