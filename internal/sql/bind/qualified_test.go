package bind_test

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/plan"
)

// bindIn binds a query in a pipeline that is catalog.schema, with the
// given views.
func bindIn(t *testing.T, catalog, schema, src string, views map[string]plan.Node) (string, error) {
	t.Helper()
	c := &bind.Config{Sources: fakeSources{}, Catalog: catalog, Schema: schema, Views: views}
	n, err := bind.Query(c, "q", src)
	if err != nil {
		return "", err
	}
	return plan.Format(n), nil
}

// A query may name a table of its own pipeline in full, and a table of
// another pipeline by the name it is registered under. Unqualified names
// keep working.
func TestQualifiedTableNames(t *testing.T) {
	views := map[string]plan.Node{
		"orders":             plan.Scan{Source: fakeSource{"orders_feed", "table(orders)"}},
		"ingest.orders":      plan.Scan{Source: fakeSource{"orders_feed", "table(orders)"}},
		"main.ingest.orders": plan.Scan{Source: fakeSource{"orders_feed", "table(orders)"}},
	}
	cases := []struct{ sql, want string }{
		{"SELECT * FROM t", "scan t"},
		{"SELECT * FROM shop.t", "scan t"},
		{"SELECT * FROM main.shop.t", "scan t"},
		{"SELECT * FROM main.shop.t AS x", "scan t AS x"},
		{"SELECT * FROM STREAM(main.shop.t)", "scan t"},
		{"SELECT * FROM orders", "scan source orders_feed = table(orders) AS orders"},
		{"SELECT * FROM ingest.orders", "scan source orders_feed = table(orders) AS ingest.orders"},
		{"SELECT * FROM main.ingest.orders", "scan source orders_feed = table(orders) AS main.ingest.orders"},
	}
	for _, c := range cases {
		got, err := bindIn(t, "main", "shop", c.sql, views)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		if strings.TrimSpace(got) != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.sql, strings.TrimSpace(got), c.want)
		}
	}
}

// A qualified name that names nothing says so, and names what the
// pipeline is.
func TestQualifiedTableNameErrors(t *testing.T) {
	cases := []struct{ sql, want string }{
		{"SELECT * FROM nope.t", "unknown table nope.t"},
		{"SELECT * FROM other.catalog.t", "unknown table other.catalog.t"},
		{"SELECT * FROM main.other.t", "unknown table main.other.t"},
	}
	for _, c := range cases {
		_, err := bindIn(t, "main", "shop", c.sql, nil)
		if err == nil {
			t.Errorf("%s: no error", c.sql)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %q, want it to hold %q", c.sql, err.Error(), c.want)
		}
		if !strings.Contains(err.Error(), "this pipeline is main.shop") {
			t.Errorf("%s: error %q, want the hint to name the pipeline", c.sql, err.Error())
		}
	}
	// A binder that was given no catalog refuses a qualified name, as
	// before.
	if _, err := bindIn(t, "", "", "SELECT * FROM a.b", nil); err == nil || !strings.Contains(err.Error(), "unknown table a.b") {
		t.Errorf("without a catalog: %v", err)
	}
}
