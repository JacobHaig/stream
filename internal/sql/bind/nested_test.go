package bind_test

import (
	"context"
	"errors"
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
