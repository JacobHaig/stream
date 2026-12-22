package bind_test

import (
	"bytes"
	"context"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The SQL that people port first: temporary views, IN and EXISTS
// subqueries, row_number() = 1 per key, and GROUP BY window(). Each table
// below runs incrementally over random inserts, updates and deletes, and
// after each step it must hold what a reference written in Go computes
// from the whole input, and what a new graph computes from the whole
// input in one step.

// portSource is a source of rows the test passes to each step directly.
type portSource struct {
	name       string
	schema     *row.Schema
	retracting bool
}

func (source portSource) AppendOnly() bool { return !source.retracting }

func (source portSource) Name() string { return source.name }
func (source portSource) Schema(context.Context) (*row.Schema, error) {
	return source.schema, nil
}
func (portSource) Latest(context.Context, []byte) ([]byte, error) { return nil, nil }
func (portSource) Read(context.Context, []byte, []byte) (plan.Batch, error) {
	return plan.Batch{}, nil
}

// The columns of the two sources: t (k, v, ts) and s (k, v).
const (
	keyColumn = iota
	valueColumn
	timeColumn
)

const portSQL = `
CREATE TEMPORARY VIEW positive AS SELECT k, v FROM s WHERE v > 0;
CREATE TEMPORARY LIVE VIEW positive_keys (key) AS SELECT k FROM positive;

CREATE MATERIALIZED VIEW in_view AS
SELECT k, v FROM t WHERE k IN (SELECT key FROM positive_keys);

CREATE MATERIALIZED VIEW not_in AS
SELECT k, v FROM t WHERE k NOT IN (SELECT v FROM s);

CREATE MATERIALIZED VIEW exists_correlated AS
SELECT k, v FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.k AND s.v > t.v);

CREATE MATERIALIZED VIEW not_exists_correlated AS
SELECT k, v FROM t WHERE v > 0 AND NOT EXISTS (SELECT * FROM s WHERE k = t.k);

CREATE MATERIALIZED VIEW exists_plain AS
SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s WHERE v = 3);

CREATE MATERIALIZED VIEW latest AS
SELECT k, v, ts FROM (
  SELECT *, row_number() OVER (PARTITION BY k ORDER BY ts DESC) AS rn FROM t
) WHERE rn = 1;

CREATE MATERIALIZED VIEW highest AS
SELECT k, v, ts FROM t
QUALIFY row_number() OVER (PARTITION BY k ORDER BY v DESC NULLS LAST, ts) <= 1;

CREATE MATERIALIZED VIEW top_three AS
SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY v DESC NULLS LAST) AS rn FROM t)
WHERE rn <= 3;

CREATE MATERIALIZED VIEW top_two AS
SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY v DESC NULLS LAST) AS rn FROM t)
WHERE rn < 3;

CREATE MATERIALIZED VIEW top_range AS
SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY v DESC NULLS LAST) AS rn FROM t)
WHERE rn BETWEEN 1 AND 4;

CREATE MATERIALIZED VIEW ranked AS
SELECT * FROM (SELECT *, rank() OVER (PARTITION BY k ORDER BY v DESC) AS rn FROM t)
WHERE rn <= 3;

CREATE MATERIALIZED VIEW dense AS
SELECT *, dense_rank() OVER (PARTITION BY k ORDER BY v DESC) AS rn FROM t
QUALIFY rn BETWEEN 1 AND 2;

CREATE MATERIALIZED VIEW rank_first AS
SELECT k, v, ts FROM t QUALIFY rank() OVER (PARTITION BY k ORDER BY v DESC) < 2;

CREATE MATERIALIZED VIEW rank_range AS
SELECT *, rank() OVER (PARTITION BY k ORDER BY v DESC) AS rn FROM t
QUALIFY rn BETWEEN 1 AND 4;

CREATE MATERIALIZED VIEW dense_three AS
SELECT * FROM (SELECT *, dense_rank() OVER (PARTITION BY k ORDER BY v DESC) AS rn FROM t)
WHERE rn <= 3;

CREATE MATERIALIZED VIEW dense_first AS
SELECT k, v, ts FROM t QUALIFY dense_rank() OVER (PARTITION BY k ORDER BY v DESC) < 2;

CREATE MATERIALIZED VIEW sliding AS
SELECT window.start, window.end, k, count(*) AS n
FROM t GROUP BY window(ts, '10 minutes', '5 minutes'), k;

CREATE MATERIALIZED VIEW shifted AS
SELECT window.start, window.end, k, count(*) AS n
FROM t GROUP BY window(ts, INTERVAL '13' MINUTE, '5 minutes', '-2 minutes'), k;

CREATE MATERIALIZED VIEW either_in AS
SELECT t.k, t.v FROM t WHERE v > 0 OR k IN (SELECT k FROM s);

CREATE MATERIALIZED VIEW either_exists AS
SELECT k, v FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.k)
OR NOT EXISTS (SELECT 1 FROM s WHERE s.v = t.v);

CREATE MATERIALIZED VIEW nested_predicate AS
SELECT k, v FROM t WHERE NOT (v > 0 AND EXISTS (SELECT 1 FROM s WHERE s.k = t.k))
OR k IN (SELECT v FROM s WHERE s.k = t.k);

CREATE MATERIALIZED VIEW either_absent AS
SELECT k, v FROM t WHERE k NOT IN (SELECT k FROM s) OR v > 0;

CREATE MATERIALIZED VIEW group_in AS
WITH allowed AS (SELECT v FROM s)
SELECT k FROM t GROUP BY k HAVING count(*) IN (SELECT v FROM allowed);

CREATE MATERIALIZED VIEW group_exists AS
SELECT k AS group_key,count(*) AS n FROM t GROUP BY k
HAVING EXISTS (SELECT 1 FROM s WHERE s.k = t.k) OR count(*) > 2;

CREATE MATERIALIZED VIEW group_absent AS
SELECT k,count(*) AS n FROM t GROUP BY k
HAVING NOT EXISTS (SELECT 1 FROM s WHERE s.k = t.k);

CREATE MATERIALIZED VIEW group_either AS
SELECT k,count(*) AS n FROM t GROUP BY k
HAVING k IN (SELECT k FROM s) OR NOT EXISTS (SELECT 1 FROM s WHERE s.v = 3);

CREATE MATERIALIZED VIEW neighbours AS
SELECT *, lag(ts) OVER (PARTITION BY k ORDER BY v DESC) AS previous,
 lead(v + 1, 1 + 1, -1) OVER (PARTITION BY k ORDER BY v DESC) AS following,
 lag(v, 0) OVER (PARTITION BY k ORDER BY v DESC) AS current_value
FROM t;

CREATE MATERIALIZED VIEW scalar_values AS
SELECT *, (SELECT max(v) FROM s) AS biggest, (SELECT count(*) FROM s) AS copies FROM t;

CREATE MATERIALIZED VIEW scalar_filter AS
SELECT * FROM t WHERE v < (SELECT max(v) FROM s);

CREATE MATERIALIZED VIEW scalar_by_key AS
SELECT k,v,(SELECT max(s.v) FROM s WHERE s.k=t.k AND s.v>0) AS biggest,
 (SELECT count(*) FROM s WHERE t.k=s.k) AS copies FROM t;

CREATE MATERIALIZED VIEW scalar_key_filter AS
SELECT * FROM t WHERE v < (SELECT max(v) FROM s WHERE s.k=t.k);

CREATE MATERIALIZED VIEW hourly AS
SELECT window.start, window.end, k, count(*) AS n, sum(v) AS total
FROM t GROUP BY window(ts, '1 hour'), k;
`

// portReferences are the tables of portSQL, computed from the whole of t
// and s.
var portReferences = map[string]func(left, right bag) bag{
	"neighbours":        neighbours,
	"scalar_values":     scalarReference(false, false),
	"scalar_filter":     scalarReference(false, true),
	"scalar_by_key":     scalarReference(true, false),
	"scalar_key_filter": scalarReference(true, true),
	"in_view": func(left, right bag) bag {
		keys := map[string]bool{}
		for record := range right {
			if positive(record.Get(valueColumn)) && !record.Get(keyColumn).IsNull() {
				keys[record.Get(keyColumn).String()] = true
			}
		}
		return left.keep(func(record row.Row) bool {
			return !record.Get(keyColumn).IsNull() && keys[record.Get(keyColumn).String()]
		}, keyColumn, valueColumn)
	},
	"not_in": func(left, right bag) bag {
		values, hasNull := map[string]bool{}, false
		for record := range right {
			if record.Get(valueColumn).IsNull() {
				hasNull = true
			} else {
				values[record.Get(valueColumn).String()] = true
			}
		}
		return left.keep(func(record row.Row) bool {
			if len(right) == 0 {
				return true
			}
			key := record.Get(keyColumn)
			return !key.IsNull() && !values[key.String()] && !hasNull
		}, keyColumn, valueColumn)
	},
	"exists_correlated": func(left, right bag) bag {
		return left.keep(func(record row.Row) bool {
			for other := range right {
				if equal(other.Get(keyColumn), record.Get(keyColumn)) && greater(other.Get(valueColumn), record.Get(valueColumn)) {
					return true
				}
			}
			return false
		}, keyColumn, valueColumn)
	},
	"not_exists_correlated": func(left, right bag) bag {
		return left.keep(func(record row.Row) bool {
			if !positive(record.Get(valueColumn)) {
				return false
			}
			for other := range right {
				if equal(other.Get(keyColumn), record.Get(keyColumn)) {
					return false
				}
			}
			return true
		}, keyColumn, valueColumn)
	},
	"exists_plain": func(left, right bag) bag {
		found := false
		for other := range right {
			if equal(other.Get(valueColumn), row.Int(3)) {
				found = true
			}
		}
		return left.keep(func(row.Row) bool { return found }, keyColumn)
	},
	"latest": func(left, _ bag) bag {
		return left.firstPerKey(func(first, second row.Row) int {
			return orderBy(first.Get(timeColumn), second.Get(timeColumn), true, true)
		})
	},
	"highest": func(left, _ bag) bag {
		return left.firstPerKey(func(first, second row.Row) int {
			if order := orderBy(first.Get(valueColumn), second.Get(valueColumn), true, true); order != 0 {
				return order
			}
			return orderBy(first.Get(timeColumn), second.Get(timeColumn), false, false)
		})
	},
	"ranked":      peerRanks(3, false, true),
	"rank_range":  peerRanks(4, false, true),
	"dense_three": peerRanks(3, true, true),
	"dense_first": peerRanks(1, true, false),
	"dense":       peerRanks(2, true, true),
	"rank_first":  peerRanks(1, false, false),
	"sliding":     slidingCounts(10, 0),
	"shifted":     slidingCounts(13, -2),
	"top_three":   topRows(3),
	"top_two":     topRows(2),
	"top_range":   topRows(4),
	"either_in": func(left, right bag) bag {
		return left.keep(func(record row.Row) bool {
			return positive(record.Get(valueColumn)) || right.matches(keyColumn, record.Get(keyColumn))
		}, keyColumn, valueColumn)
	},
	"either_exists": func(left, right bag) bag {
		return left.keep(func(record row.Row) bool {
			return right.matches(keyColumn, record.Get(keyColumn)) || !right.matches(valueColumn, record.Get(valueColumn))
		}, keyColumn, valueColumn)
	},
	"nested_predicate": func(left, right bag) bag {
		return left.keep(func(record row.Row) bool {
			key, value := record.Get(0), record.Get(1)
			if !right.matches(0, key) || (!value.IsNull() && value.Int() <= 0) {
				return true
			}
			for other := range right {
				if equal(key, other.Get(0)) && equal(key, other.Get(1)) {
					return true
				}
			}
			return false
		}, 0, 1)
	},
	"either_absent": func(left, right bag) bag {
		return left.keep(func(record row.Row) bool {
			if positive(record.Get(valueColumn)) {
				return true
			}
			for other := range right {
				key, otherKey := record.Get(keyColumn), other.Get(keyColumn)
				if key.IsNull() || otherKey.IsNull() || equal(key, otherKey) {
					return false
				}
			}
			return true
		}, keyColumn, valueColumn)
	},
	"group_in": func(left, right bag) bag {
		return left.counts().keep(func(record row.Row) bool { return right.matches(valueColumn, record.Get(1)) }, 0)
	},
	"group_exists": func(left, right bag) bag {
		return left.counts().keep(func(record row.Row) bool { return right.matches(keyColumn, record.Get(0)) || record.Get(1).Int() > 2 }, 0, 1)
	},
	"group_absent": func(left, right bag) bag {
		return left.counts().keep(func(record row.Row) bool { return !right.matches(keyColumn, record.Get(0)) }, 0, 1)
	},
	"group_either": func(left, right bag) bag {
		return left.counts().keep(func(record row.Row) bool {
			return right.matches(keyColumn, record.Get(0)) || !right.matches(valueColumn, row.Int(3))
		}, 0, 1)
	},
	"hourly": func(left, _ bag) bag {
		type group struct {
			start int64
			key   row.Value
		}
		counts, totals := map[string]int64{}, map[string]row.Value{}
		groups := map[string]group{}
		const hour = int64(3600) * 1_000_000
		for record, weight := range left {
			moment := record.Get(timeColumn)
			if moment.IsNull() {
				continue
			}
			start := moment.Micros() - moment.Micros()%hour
			name := strconv.FormatInt(start, 10) + "/" + record.Get(keyColumn).String()
			groups[name] = group{start, record.Get(keyColumn)}
			counts[name] += weight
			if value := record.Get(valueColumn); !value.IsNull() {
				sum := value.Int() * weight
				if previous, seen := totals[name]; seen && !previous.IsNull() {
					sum += previous.Int()
				}
				totals[name] = row.Int(sum)
			} else if _, seen := totals[name]; !seen {
				totals[name] = row.Null()
			}
		}
		out := bag{}
		for name, each := range groups {
			out[row.Make(row.TimestampMicros(each.start), row.TimestampMicros(each.start+hour), each.key,
				row.Int(counts[name]), totals[name])]++
		}
		return out
	},
}

// Count better rows or distinct better keys independently for each row.
func peerRanks(limit int64, dense, projectRank bool) func(left, right bag) bag {
	return func(left, _ bag) bag {
		out := bag{}
		for record, weight := range left {
			rank := int64(1)
			better := map[row.Value]bool{}
			for other, copies := range left {
				if record.Get(keyColumn) != other.Get(keyColumn) || orderBy(other.Get(valueColumn), record.Get(valueColumn), true, true) >= 0 {
					continue
				}
				better[other.Get(valueColumn)] = true
				rank += copies
			}
			if dense {
				rank = int64(len(better)) + 1
			}
			if rank <= limit {
				if projectRank {
					record = row.Concat(record, 3, row.Make(row.Int(rank)))
				}
				out[record] += weight
			}
		}
		return out
	}
}

// Try every five-minute start that could cover the four hours of input.
func slidingCounts(length, offset int64) func(left, right bag) bag {
	return func(left, _ bag) bag {
		const minute = 60_000_000
		counts := bag{}
		for start := offset - 15; start < 240; start += 5 {
			for record, weight := range left {
				stamp := record.Get(timeColumn)
				if !stamp.IsNull() && start*minute <= stamp.Micros() && stamp.Micros() < (start+length)*minute {
					counts[row.Make(row.TimestampMicros(start*minute), row.TimestampMicros((start+length)*minute), record.Get(keyColumn))] += weight
				}
			}
		}
		out := bag{}
		for key, count := range counts {
			out[row.Concat(key, 3, row.Make(row.Int(count)))] = 1
		}
		return out
	}
}

func (rows bag) matches(column int, value row.Value) bool {
	for record := range rows {
		if equal(record.Get(column), value) {
			return true
		}
	}
	return false
}

func (rows bag) counts() bag {
	counts := map[row.Row]int64{}
	for record, weight := range rows {
		counts[row.Make(record.Get(keyColumn))] += weight
	}
	out := bag{}
	for key, count := range counts {
		out[row.Make(key.Get(0), row.Int(count))]++
	}
	return out
}

// Expand duplicates before sorting so identical copies get consecutive numbers.
func topRows(limit int) func(left, right bag) bag {
	return func(left, _ bag) bag {
		groups := map[row.Row][]row.Row{}
		for record, weight := range left {
			key := row.Make(record.Get(keyColumn))
			for range weight {
				groups[key] = append(groups[key], record)
			}
		}
		out := bag{}
		for _, records := range groups {
			slices.SortFunc(records, func(first, second row.Row) int {
				if order := orderBy(first.Get(valueColumn), second.Get(valueColumn), true, true); order != 0 {
					return order
				}
				return row.Compare(first.Get(timeColumn), second.Get(timeColumn))
			})
			for index, record := range records[:min(limit, len(records))] {
				out[row.Make(record.Get(0), record.Get(1), record.Get(2), row.Int(int64(index+1)))]++
			}
		}
		return out
	}
}

func TestPortedSQLMatchesReference(t *testing.T) {
	for _, retracting := range []bool{true, false} {
		t.Run("retracting="+strconv.FormatBool(retracting), func(t *testing.T) {
			checkPortedSQL(t, retracting)
		})
	}
}

// checkPortedSQL runs the tables of portSQL over random changes: inserts,
// updates and deletes when retracting, and only inserts when not.
func checkPortedSQL(t *testing.T, retracting bool) {
	leftSchema := row.MustSchema(row.Column{ID: 1, Name: "k", Kind: row.KindInt, Nullable: true},
		row.Column{ID: 2, Name: "v", Kind: row.KindInt, Nullable: true},
		row.Column{ID: 3, Name: "ts", Kind: row.KindTimestamp, Nullable: true})
	rightSchema := row.MustSchema(row.Column{ID: 1, Name: "k", Kind: row.KindInt, Nullable: true},
		row.Column{ID: 2, Name: "v", Kind: row.KindInt, Nullable: true})
	file, err := parser.ParseFile("port.sql", portSQL)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := bind.Files(&bind.Config{Views: map[string]plan.Node{
		"t": plan.Scan{Source: portSource{"t", leftSchema, retracting}},
		"s": plan.Scan{Source: portSource{"s", rightSchema, retracting}},
	}}, file)
	if err != nil {
		t.Fatal(err)
	}
	program, err := plan.Compile(context.Background(), &plan.Pipeline{Name: "port", Parallelism: 1, Tables: tables})
	if err != nil {
		t.Fatal(err)
	}
	// filled counts the steps at which each table has rows, so that a
	// reference that is always empty does not pass unseen.
	filled := map[string]int{}
	for seed := range uint64(40) {
		random := rand.New(rand.NewPCG(seed, 7))
		live := newPortRun(t, program)
		left, right := bag{}, bag{}
		for step := range 12 {
			leftChange := randomChange(random, left, retracting, func() row.Row {
				return row.Make(maybe(random, row.Int(random.Int64N(4))), maybe(random, row.Int(random.Int64N(5))),
					maybe(random, row.TimestampMicros(random.Int64N(4*3600)*1_000_000)))
			})
			rightChange := randomChange(random, right, retracting, func() row.Row {
				return row.Make(maybe(random, row.Int(random.Int64N(4))), maybe(random, row.Int(random.Int64N(5))))
			})
			live.step(map[string]plan.Batch{"t": leftChange.batch(leftSchema), "s": rightChange.batch(rightSchema)})
			if step == 4 || step == 8 {
				var saved bytes.Buffer
				if err := live.graph.Snapshot(&saved); err != nil {
					t.Fatal(err)
				}
				live.graph = program.NewGraph()
				if err := live.graph.Restore(&saved); err != nil {
					t.Fatal(err)
				}
			}
			whole := newPortRun(t, program)
			whole.step(map[string]plan.Batch{"t": left.batch(leftSchema), "s": right.batch(rightSchema)})
			for name, reference := range portReferences {
				want := reference(left, right).text()
				if len(want) > 0 {
					filled[name]++
				}
				if got := live.tables[name].text(); !slices.Equal(got, want) {
					t.Fatalf("seed %d step %d: %s:\n got  %v\n want %v\n t %v\n s %v", seed, step, name, got, want, left.text(), right.text())
				}
				if got := whole.tables[name].text(); !slices.Equal(got, want) {
					t.Fatalf("seed %d step %d: %s from the whole input:\n got  %v\n want %v", seed, step, name, got, want)
				}
			}
		}
	}
	for name := range portReferences {
		if filled[name] < 40 {
			t.Errorf("%s has rows at %d steps of 480; the test does not try it enough", name, filled[name])
		}
	}
}

// TestPortedSQLErrors checks the forms around the ported SQL that stay
// refused, and what each error says.
func TestPortedSQLErrors(t *testing.T) {
	cases := []struct{ name, sql, message string }{
		{"view cycle", "CREATE TEMPORARY VIEW first AS SELECT * FROM second;\nCREATE TEMPORARY VIEW second AS SELECT * FROM first;\nCREATE MATERIALIZED VIEW out AS SELECT * FROM first",
			"temporary view first reads itself"},
		{"view twice", "CREATE TEMPORARY VIEW first AS SELECT * FROM t;\nCREATE TEMPORARY VIEW first AS SELECT * FROM t",
			"temporary view first is defined twice"},
		{"view named as a table", "CREATE MATERIALIZED VIEW out AS SELECT * FROM t;\nCREATE TEMPORARY VIEW out AS SELECT * FROM t",
			"temporary view out has the name of a table"},
		{"no filter", "CREATE MATERIALIZED VIEW out AS SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM t",
			"row_number() needs a positive constant upper bound"},
		{"nonconstant bound", "CREATE MATERIALIZED VIEW out AS SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM t) WHERE rn <= k",
			"needs a positive constant upper bound"},
		{"rank", "CREATE MATERIALIZED VIEW out AS SELECT k, rank() OVER (ORDER BY v) AS r FROM t",
			"rank() needs a positive constant upper bound"},
		{"lead", "CREATE MATERIALIZED VIEW out AS SELECT lead(v, 1) OVER (PARTITION BY k) FROM t", "lead() needs ORDER BY"},
		{"offset arity", "CREATE MATERIALIZED VIEW out AS SELECT lag() OVER (ORDER BY k) FROM t", "lag() needs a value"},
		{"mixed windows", "CREATE MATERIALIZED VIEW out AS SELECT lag(v) OVER (ORDER BY k),lead(k) OVER (ORDER BY v) FROM t", "same window"},
		{"multiple columns", "CREATE MATERIALIZED VIEW out AS SELECT (SELECT k,v FROM s) FROM t", "scalar subquery must select one column"},
		{"scalar correlation", "CREATE MATERIALIZED VIEW out AS SELECT (SELECT v FROM s WHERE s.k=t.k) FROM t", "needs a single aggregate"},
		{"grouped correlation", "CREATE MATERIALIZED VIEW out AS SELECT k,(SELECT max(v) FROM s WHERE s.k=t.k) FROM t GROUP BY k", "cannot read a grouped outer SELECT"},
		{"scalar having", "CREATE MATERIALIZED VIEW out AS SELECT k FROM t GROUP BY k HAVING count(*) > (SELECT count(*) FROM s)", "a scalar subquery is supported only"},
		{"scalar inequality", "CREATE MATERIALIZED VIEW out AS SELECT (SELECT max(v) FROM s WHERE s.k>t.k) FROM t", "needs equality"},
		{"rank args", "CREATE MATERIALIZED VIEW out AS SELECT rank(v) OVER (ORDER BY k) FROM t", "rank() takes no arguments"},
		{"dense order", "CREATE MATERIALIZED VIEW out AS SELECT dense_rank() OVER (PARTITION BY k) FROM t", "dense_rank() needs ORDER BY"},
		{"correlated NOT IN", "CREATE MATERIALIZED VIEW out AS SELECT * FROM t WHERE k NOT IN (SELECT v FROM s WHERE s.k = t.v)",
			"NOT IN over a subquery that reads the outer query is not supported"},
		{"outer column in the select list", "CREATE MATERIALIZED VIEW out AS SELECT * FROM t WHERE EXISTS (SELECT t.v FROM s WHERE s.k = t.k)",
			"a subquery can read the outer query's columns only in its WHERE"},
		{"scalar subquery test", "CREATE MATERIALIZED VIEW out AS SELECT k IN (SELECT k FROM s) FROM t",
			"cannot produce a scalar value"},
		{"expanding OR", "CREATE MATERIALIZED VIEW out AS SELECT k FROM t WHERE " + strings.Repeat("(v=1 OR EXISTS (SELECT 1 FROM s)) AND ", 15) + "k=2",
			"expands to more than 4096 plan nodes"},
		{"joined OR", "CREATE MATERIALIZED VIEW out AS SELECT t.k FROM t JOIN s ON t.k=s.k WHERE t.v=1 OR EXISTS (SELECT 1 FROM s)",
			"cannot preserve multiple table qualifiers"},
		{"ungrouped outer column", "CREATE MATERIALIZED VIEW out AS SELECT k FROM t GROUP BY k HAVING EXISTS (SELECT 1 FROM s WHERE s.k=t.v)",
			"can only read grouped columns"},
		{"correlated limit", "CREATE MATERIALIZED VIEW out AS SELECT k FROM t GROUP BY k HAVING EXISTS (SELECT 1 FROM s WHERE s.k=t.k LIMIT 1)",
			"separate limit per outer row"},
		{"correlated aggregate", "CREATE MATERIALIZED VIEW out AS SELECT k FROM t GROUP BY k HAVING EXISTS (SELECT count(*) FROM s WHERE s.k=t.k)",
			"cannot group or aggregate"},
		{"IN of two columns", "CREATE MATERIALIZED VIEW out AS SELECT * FROM t WHERE k IN (SELECT k, v FROM s)",
			"the subquery of IN must select one column"},
		{"QUALIFY without a window", "CREATE MATERIALIZED VIEW out AS SELECT * FROM t QUALIFY v = 1",
			"QUALIFY needs a window function"},
		{"two windows", "CREATE MATERIALIZED VIEW out AS SELECT count(*) FROM t GROUP BY window(ts, '1 hour'), window(ts, '1 day')",
			"GROUP BY can have one window() only"},
		{"zero slide", "CREATE MATERIALIZED VIEW out AS SELECT count(*) FROM t GROUP BY window(ts, '1 hour', '0 minutes')", "positive slide"},
		{"large offset", "CREATE MATERIALIZED VIEW out AS SELECT count(*) FROM t GROUP BY window(ts, '1 hour', '10 minutes','-10 minutes')", "start offset smaller"},
		{"dynamic slide", "CREATE MATERIALIZED VIEW out AS SELECT count(*) FROM t GROUP BY window(ts, '1 hour', v)", "constant intervals"},
	}
	views := map[string]plan.Node{"t": plan.Scan{Table: "t"}, "s": plan.Scan{Table: "s"}}
	for _, each := range cases {
		t.Run(each.name, func(t *testing.T) {
			file, err := parser.ParseFile("port.sql", each.sql)
			if err != nil {
				t.Fatal(err)
			}
			_, err = bind.Files(&bind.Config{Views: views}, file)
			if err == nil || !strings.Contains(err.Error(), each.message) {
				t.Fatalf("got %v, want an error with %q", err, each.message)
			}
		})
	}
}

// bag is a multiset of rows.
type bag map[row.Row]int64

func (rows bag) add(record row.Row, weight int64) {
	rows[record] += weight
	if rows[record] == 0 {
		delete(rows, record)
	}
}

func (rows bag) batch(schema *row.Schema) plan.Batch {
	batch := plan.Batch{Schema: schema}
	for record, weight := range rows {
		batch.Rows = append(batch.Rows, zset.Change[row.Row]{Row: record, Weight: weight})
	}
	return batch
}

func (rows bag) text() []string {
	var out []string
	for record, weight := range rows {
		out = append(out, record.String()+" x"+strconv.FormatInt(weight, 10))
	}
	slices.Sort(out)
	return out
}

// keep returns the given columns of the rows that test keeps.
func (rows bag) keep(test func(row.Row) bool, columns ...int) bag {
	out := bag{}
	for record, weight := range rows {
		if test(record) {
			values := make([]row.Value, len(columns))
			for index, column := range columns {
				values[index] = record.Get(column)
			}
			out.add(row.Make(values...), weight)
		}
	}
	return out
}

// firstPerKey keeps, for each k, the first row in order; rows that order
// does not tell apart are ordered by their values, column by column.
func (rows bag) firstPerKey(order func(first, second row.Row) int) bag {
	first := map[string]row.Row{}
	for record := range rows {
		key := record.Get(keyColumn).String()
		if record.Get(keyColumn).IsNull() {
			key = "NULL"
		}
		best, seen := first[key]
		if !seen || before(order, record, best) {
			first[key] = record
		}
	}
	out := bag{}
	for _, record := range first {
		out.add(record, 1)
	}
	return out
}

func before(order func(first, second row.Row) int, first, second row.Row) bool {
	if result := order(first, second); result != 0 {
		return result < 0
	}
	// A row does not store the NULLs at its end, so a row with fewer
	// values has NULLs where the other has values, and NULL sorts first.
	for index := range max(first.Len(), second.Len()) {
		if result := row.Compare(first.Get(index), second.Get(index)); result != 0 {
			return result < 0
		}
	}
	return false
}

// orderBy orders two values of an ORDER BY key.
func orderBy(first, second row.Value, descending, nullsLast bool) int {
	if first.IsNull() || second.IsNull() {
		switch {
		case first.IsNull() == second.IsNull():
			return 0
		case first.IsNull() == nullsLast:
			return 1
		}
		return -1
	}
	result := row.Compare(first, second)
	if descending {
		return -result
	}
	return result
}

func equal(first, second row.Value) bool {
	return !first.IsNull() && !second.IsNull() && row.Compare(first, second) == 0
}

func greater(first, second row.Value) bool {
	return !first.IsNull() && !second.IsNull() && row.Compare(first, second) > 0
}

func positive(value row.Value) bool { return !value.IsNull() && value.Int() > 0 }

func maybe(random *rand.Rand, value row.Value) row.Value {
	if random.IntN(6) == 0 {
		return row.Null()
	}
	return value
}

// randomChange changes rows at random: inserts of new rows, and, when
// retracting, deletes and updates of rows it has. It adds the change to
// rows and returns it.
func randomChange(random *rand.Rand, rows bag, retracting bool, fresh func() row.Row) bag {
	change := bag{}
	for range random.IntN(4) + 1 {
		var present []row.Row
		for record := range rows {
			present = append(present, record)
		}
		slices.SortFunc(present, func(first, second row.Row) int { return strings.Compare(first.String(), second.String()) })
		switch action := random.IntN(3); {
		case action == 0 || len(present) == 0 || !retracting:
			record := fresh()
			change.add(record, 1)
			rows.add(record, 1)
		case action == 1:
			record := present[random.IntN(len(present))]
			change.add(record, -1)
			rows.add(record, -1)
		default:
			old, record := present[random.IntN(len(present))], fresh()
			change.add(old, -1)
			rows.add(old, -1)
			change.add(record, 1)
			rows.add(record, 1)
		}
	}
	return change
}

// portRun runs a graph of a program step by step and keeps what each
// table holds.
type portRun struct {
	test    *testing.T
	graph   *dataflow.Graph
	sources map[string]dataflow.NodeID
	ids     map[string]dataflow.NodeID
	tables  map[string]bag
}

func newPortRun(t *testing.T, program *plan.Program) *portRun {
	run := &portRun{test: t, graph: program.NewGraph(), sources: map[string]dataflow.NodeID{},
		ids: map[string]dataflow.NodeID{}, tables: map[string]bag{}}
	for _, node := range run.graph.Nodes() {
		switch typed := node.(type) {
		case dataflow.Source:
			run.sources[typed.Name()] = node.ID()
		case dataflow.Table:
			run.ids[typed.Name()] = node.ID()
			run.tables[typed.Name()] = bag{}
		}
	}
	return run
}

func (run *portRun) step(input map[string]plan.Batch) {
	run.test.Helper()
	byNode := map[dataflow.NodeID]any{}
	for name, batch := range input {
		byNode[run.sources[name]] = batch
	}
	result, err := run.graph.Exec(context.Background(), byNode)
	if err != nil {
		run.test.Fatal(err)
	}
	for name, nodeID := range run.ids {
		if batch, isBatch := result.Output(nodeID).(plan.Batch); isBatch {
			for _, change := range batch.Rows {
				run.tables[name].add(change.Row, change.Weight)
			}
		}
	}
}
