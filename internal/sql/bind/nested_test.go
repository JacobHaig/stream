package bind_test

import (
	"context"
	"errors"
	"maps"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// rawSources gives every read_files the columns id BIGINT and raw STRING.
type rawSources struct{ noTravel }

func (rawSources) ReadFiles(name, url string, _ map[string]string) (plan.Source, error) {
	columns := row.MustSchema(
		row.Column{ID: 1, Name: "id", Kind: row.KindInt, Nullable: true},
		row.Column{ID: 2, Name: "raw", Kind: row.KindString, Nullable: true},
	)
	return schemaSource{fakeSource{name: name, desc: url}, columns}, nil
}

func (rawSources) ReadTable(string) (plan.Source, error) { return nil, errors.New("no tables") }

// compileNested binds and compiles a SQL file over rawSources.
func compileNested(t *testing.T, src string) (*plan.Program, error) {
	t.Helper()
	file, err := parser.ParseFile("nested.sql", src)
	if err != nil {
		return nil, err
	}
	tables, err := bind.Files(&bind.Config{Sources: rawSources{}}, file)
	if err != nil {
		return nil, err
	}
	return plan.Compile(context.Background(), &plan.Pipeline{Name: "p", Tables: tables})
}

const nestedHeader = `CREATE OR REFRESH STREAMING TABLE orders AS
SELECT id, from_json(raw, 'customer STRUCT<name: STRING, tier: INT>, items ARRAY<STRUCT<sku: STRING, qty: INT>>, tags MAP<STRING, STRING>') AS body
FROM STREAM read_files('mem://x/', format => 'json');
`

// The forms of nested SQL bind and compile, with the types they should
// have.
func TestNestedSQLCompiles(t *testing.T) {
	prog, err := compileNested(t, nestedHeader+`
CREATE OR REFRESH MATERIALIZED VIEW parts AS
SELECT id, body.customer.name AS customer, orders.body.customer.tier AS tier, body.items[0].sku AS first_sku,
       body.tags['channel'] AS channel, to_json(body.items) AS items_json, (body).customer AS who
FROM orders;

CREATE OR REFRESH MATERIALIZED VIEW lines AS
SELECT id, explode(body.items) AS item FROM orders;

CREATE OR REFRESH MATERIALIZED VIEW sku_totals AS
SELECT item.sku, sum(item.qty) AS qty FROM lines GROUP BY item.sku;

CREATE OR REFRESH MATERIALIZED VIEW tag_rows AS
SELECT posexplode_outer(body.tags), id FROM orders;

CREATE OR REFRESH MATERIALIZED VIEW numbers AS
SELECT explode(from_json(raw, 'ARRAY<BIGINT>')) AS n FROM STREAM read_files('mem://y/', format => 'json');
`)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"orders":     "id int, body struct<customer:struct<name:string,tier:int>,items:array<struct<sku:string,qty:int>>,tags:map<string,string>>",
		"parts":      "id int, customer string, tier int, first_sku string, channel string, items_json string, who struct<name:string,tier:int>",
		"lines":      "id int, item struct<sku:string,qty:int>",
		"sku_totals": "sku string, qty int",
		"tag_rows":   "pos int, key string, value string, id int",
		"numbers":    "n int",
	}
	for table, columns := range want {
		info := prog.Table(table)
		if info == nil {
			t.Fatalf("no table %s", table)
		}
		if got := strings.ReplaceAll(info.Schema.String(), " NOT NULL", ""); got != columns {
			t.Errorf("%s: %s\nwant %s", table, got, columns)
		}
	}
}

// A mistake in nested SQL fails with the file, line and column, and says
// what is wrong.
func TestNestedSQLErrors(t *testing.T) {
	tests := []struct{ query, pos, msg string }{
		{"SELECT body.custmer FROM orders", "nested.sql:6:8", "body has no field custmer; did you mean customer? (fields: customer, items, tags)"},
		{"SELECT body.items['x'] FROM orders", "nested.sql:6:8", "an array index must be a BIGINT, but 'x' is STRING"},
		{"SELECT body.tags[0] FROM orders", "nested.sql:6:8", "a map key is a STRING, but 0 is BIGINT"},
		{"SELECT id[0] FROM orders", "nested.sql:6:8", "id is BIGINT; [...] reads an ARRAY, a MAP or a STRUCT"},
		{"SELECT id.x FROM orders", "nested.sql:6:8", "column id.x does not exist"},
		{"SELECT from_json(id, 'a INT') FROM orders", "nested.sql:6:8", "argument 1 (id) must be a string, but it is int"},
		{"SELECT from_json(to_json(body), 'a FLOAT') FROM orders", "nested.sql:6:8", "type FLOAT is not supported"},
		{"SELECT from_json(to_json(body), 'BIGINT') FROM orders", "nested.sql:6:8", "the schema must be a list of fields, a STRUCT, an ARRAY or a MAP, not BIGINT"},
		{"SELECT to_json(id) FROM orders", "nested.sql:6:8", "argument 1 (id) must be an ARRAY, a STRUCT or a MAP, but it is int"},
		{"SELECT explode(id) FROM orders", "nested.sql:6:8", "explode needs an ARRAY or a MAP, but id is BIGINT"},
		{"SELECT explode(body.items), explode(body.tags) FROM orders", "nested.sql:6:29", "a select list may have only one generator"},
		{"SELECT posexplode(body.items) AS x FROM orders", "nested.sql:6:8", "posexplode gives 2 columns (pos, col), and an alias names only one"},
		{"SELECT CAST(body AS STRING) || 1 AS s, body = body AS same, body.items < body.items AS less FROM orders WHERE body.customer IS NOT NULL", "", ""},
		{"SELECT CAST(body AS ARRAY<INT>) FROM orders", "nested.sql:6:13", "cannot cast"},
	}
	for _, test := range tests {
		_, err := compileNested(t, nestedHeader+"\nCREATE OR REFRESH MATERIALIZED VIEW v AS\n"+test.query+";\n")
		if test.msg == "" {
			if err != nil {
				t.Errorf("%s: %v", test.query, err)
			}
			continue
		}
		if err == nil {
			t.Errorf("%s: no error, want %q", test.query, test.msg)
			continue
		}
		if !strings.HasPrefix(err.Error(), test.pos+":") || !strings.Contains(err.Error(), test.msg) {
			t.Errorf("%s:\n got  %v\n want %s: ...%s", test.query, err, test.pos, test.msg)
		}
	}
}

func TestNestedDeclarations(t *testing.T) {
	prog, err := compileNested(t, `
 CREATE OR REFRESH STREAMING TABLE docs (
 body STRUCT<items: ARRAY<DECIMAL(9,2)>, labels: MAP<STRING,STRING>>,
 CONSTRAINT positive EXPECT (element_at(body.items,1)>0) ON VIOLATION DROP ROW
 ) CONTRACT (body STRUCT<items: ARRAY<DECIMAL(9,2)>, labels: MAP<STRING,STRING>>)
 AS SELECT raw AS body FROM STREAM read_files('mem://x/',format => 'json');
 CREATE OR REFRESH MATERIALIZED VIEW parsed AS
 SELECT CAST(to_json(body.items) AS ARRAY<DECIMAL(9,2)>) AS items,
 CAST(body AS STRING) AS raw, named_struct('tags', map('a', array(1,2))) AS record FROM docs;`)
	if err != nil {
		t.Fatal(err)
	}
	for table, want := range map[string]string{"docs": "body struct<items:array<decimal(9,2)>,labels:map<string,string>>", "parsed": "items array<decimal(9,2)>, raw string, record struct<tags:map<string,array<int>>>"} {
		if got := strings.ReplaceAll(prog.Table(table).Schema.String(), " NOT NULL", ""); got != want {
			t.Errorf("%s = %s, want %s", table, got, want)
		}
	}
}

func TestNestedContractChecksElementType(t *testing.T) {
	_, err := compileNested(t, `
 CREATE OR REFRESH STREAMING TABLE docs CONTRACT (items ARRAY<STRING>)
 AS SELECT array(id) AS items FROM STREAM read_files('mem://x/',format => 'json');`)
	if err == nil || !strings.Contains(err.Error(), "does not fit the promise") {
		t.Fatalf("wrong element type: %v", err)
	}
}

func TestLateralView(t *testing.T) {
	for _, test := range []struct{ query, want string }{
		{"SELECT orders.id, e.item.sku AS sku FROM orders LATERAL VIEW explode(body.items) e AS item WHERE e.item.qty>0", "id int, sku string"},
		{"SELECT tags.* FROM orders LATERAL VIEW OUTER explode(body.tags) tags AS k, v", "k string, v string"},
		{"SELECT item.sku AS sku, count(*) AS n FROM orders LATERAL VIEW explode(body.items) AS item GROUP BY item.sku", "sku string, n int"},
		{"SELECT name FROM orders LATERAL VIEW explode(body.items) AS item LATERAL VIEW OUTER explode(array(item.sku)) AS name", "name string"},
		{"SELECT idx, item.qty AS qty FROM orders LATERAL VIEW OUTER posexplode(body.items) e AS idx, item", "idx int, qty int"},
	} {
		prog, err := compileNested(t, nestedHeader+"CREATE OR REFRESH MATERIALIZED VIEW expanded AS "+test.query+";")
		if err != nil {
			t.Errorf("%s: %v", test.query, err)
			continue
		}
		if got := strings.ReplaceAll(prog.Table("expanded").Schema.String(), " NOT NULL", ""); got != test.want {
			t.Errorf("%s: got %s, want %s", test.query, got, test.want)
		}
	}
	_, err := compileNested(t, nestedHeader+"CREATE OR REFRESH MATERIALIZED VIEW expanded AS SELECT * FROM orders LATERAL VIEW explode(body.tags) e AS item;")
	if err == nil || !strings.Contains(err.Error(), "gives 2 columns") {
		t.Errorf("wrong alias count: %v", err)
	}
}

// Run the SQL through the parser and binder and compare the integrated
// output with a fresh expansion of every surviving row after each change.
func TestLateralMatchesRecompute(t *testing.T) {
	schema := row.MustSchema(row.Column{ID: 1, Name: "id", Kind: row.KindInt}, row.Column{ID: 2, Name: "raw", Kind: row.KindString, Nullable: true})
	file, err := parser.ParseFile("nested.sql", `
 CREATE MATERIALIZED VIEW direct AS
 SELECT id, explode(CAST(raw AS ARRAY<INT>)) AS item FROM docs;
 CREATE MATERIALIZED VIEW expanded AS
 SELECT docs.id, e.item FROM docs LATERAL VIEW explode(CAST(raw AS ARRAY<INT>)) e AS item;
 CREATE MATERIALIZED VIEW preserved AS
 SELECT id, item FROM docs LATERAL VIEW OUTER explode(CAST(raw AS ARRAY<INT>)) AS item;
 CREATE MATERIALIZED VIEW pairs AS
 SELECT id, e.label, e.quantity FROM docs LATERAL VIEW explode(map('n', size(CAST(raw AS ARRAY<INT>)))) e AS label, quantity;`)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := bind.Files(&bind.Config{Views: map[string]plan.Node{"docs": plan.Scan{Source: portSource{"docs", schema, true}}}}, file)
	if err != nil {
		t.Fatal(err)
	}
	program, err := plan.Compile(t.Context(), &plan.Pipeline{Name: "lateral", Tables: tables})
	if err != nil {
		t.Fatal(err)
	}
	inputs := []row.Value{row.Null(), row.String("[]"), row.String("[1,1,null]"), row.String("[2]")}
	elements := map[row.Value][]row.Value{inputs[2]: {row.Int(1), row.Int(1), row.Null()}, inputs[3]: {row.Int(2)}}
	random := rand.New(rand.NewPCG(27, 44))
	live := newPortRun(t, program)
	current := bag{}
	for step := range 60 {
		delta := randomChange(random, current, true, func() row.Row { return row.Make(row.Int(random.Int64N(4)), inputs[random.IntN(len(inputs))]) })
		live.step(map[string]plan.Batch{"docs": delta.batch(schema)})
		expanded, preserved, pairs := bag{}, bag{}, bag{}
		for record, weight := range current {
			key, raw := record.Get(0), record.Get(1)
			items := elements[raw]
			for _, item := range items {
				expanded.add(row.Make(key, item), weight)
				preserved.add(row.Make(key, item), weight)
			}
			if len(items) == 0 {
				preserved.add(row.Make(key, row.Null()), weight)
			}
			count := row.Int(int64(len(items)))
			if raw.IsNull() {
				count = row.Null()
			}
			pairs.add(row.Make(key, row.String("n"), count), weight)
		}
		for name, want := range map[string]bag{"direct": expanded, "expanded": expanded, "preserved": preserved, "pairs": pairs} {
			if got := live.tables[name]; !maps.Equal(got, want) {
				t.Fatalf("step %d %s: got %v, want %v", step, name, got.text(), want.text())
			}
		}
	}
}
