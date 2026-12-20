package server_test

import (
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/observe"
)

const qualityYAML = `log: { level: error }
defaults: { trigger: manual }
pipelines:
  - name: shop
    sql: shop
`

// qualitySQL promises NOT NULL ids, unique by id, no later than an hour,
// and checks the status and the ids with rules that only warn.
const qualitySQL = `CREATE STREAMING TABLE orders (
  CONSTRAINT known_status EXPECT (status IN ('new', 'paid')),
  CONSTRAINT first_id GATE (range(id, 1, 1))
)
CONTRACT (id BIGINT NOT NULL, status STRING, KEYS (id), FRESHNESS (error_after = '1h', unachievable = 'warn'))
AS SELECT * FROM STREAM read_files('landing/', format => 'json');

CREATE MATERIALIZED VIEW per_status AS SELECT status, count(*) AS orders FROM orders GROUP BY status;
`

type qualityDimension struct {
	Name   string
	Status string
	Rules  []struct {
		Name, Source, Rule string
		Enforced           bool
	}
	Passed, Failed int64
	Detail         string
}

type qualityAnswer struct {
	Pipeline string
	Tables   []struct {
		Table      string
		Dimensions []qualityDimension
	}
}

func dimensionsByName(dimensions []qualityDimension) map[string]qualityDimension {
	found := map[string]qualityDimension{}
	for _, dimension := range dimensions {
		found[dimension.Name] = dimension
	}
	return found
}

// TestQualityAPI: GET /api/pipelines/{p}/quality and the quality of GET
// /api/tables/{p}/{t} sort each table's rules into the four dimensions,
// unmeasured before the first update and measured after it.
func TestQualityAPI(t *testing.T) {
	dir := settingsProject(t, map[string]string{"stream.yaml": qualityYAML, "shop/shop.sql": qualitySQL,
		"landing/1.json": "{\"id\":1,\"status\":\"new\"}\n{\"id\":2,\"status\":\"void\"}\n"})
	srv, base, _ := serveProject(t, dir)

	var before qualityAnswer
	if status := sendJSON(t, http.MethodGet, base+"/api/pipelines/shop/quality", nil, &before); status != http.StatusOK {
		t.Fatalf("status %d", status)
	}
	if before.Pipeline != "shop" || len(before.Tables) != 2 || before.Tables[0].Table != "orders" {
		t.Fatalf("answer: %+v", before)
	}
	orders := dimensionsByName(before.Tables[0].Dimensions)
	if len(orders) != 4 || orders["completeness"].Status != "unmeasured" || orders["validity"].Status != "unmeasured" {
		t.Fatalf("before the first update: %+v", orders)
	}
	if rules := orders["uniqueness"].Rules; len(rules) != 1 || rules[0].Source != "contract" || rules[0].Rule != "KEYS (id)" {
		t.Errorf("uniqueness rules: %+v", rules)
	}
	if rules := orders["validity"].Rules; len(rules) != 3 || rules[2].Source != "gate" || rules[2].Name != "first_id" || rules[2].Enforced {
		t.Errorf("validity rules: %+v", rules)
	}
	if rules := orders["timeliness"].Rules; len(rules) != 1 || !strings.Contains(rules[0].Rule, "error after 1h0m0s") {
		t.Errorf("timeliness rules: %+v", rules)
	}
	for _, dimension := range before.Tables[1].Dimensions {
		if dimension.Status != "none" {
			t.Errorf("per_status declares nothing, and %s is %s", dimension.Name, dimension.Status)
		}
	}

	if err := srv.Service().RunNow("shop"); err != nil {
		t.Fatal(err)
	}
	update := waitUpdate(t, srv, func(update observe.Update) bool { return update.State == observe.UpdateCompleted })

	var after qualityAnswer
	sendJSON(t, http.MethodGet, base+"/api/pipelines/shop/quality", nil, &after)
	orders = dimensionsByName(after.Tables[0].Dimensions)
	if orders["completeness"].Status != "ok" || orders["uniqueness"].Status != "ok" {
		t.Errorf("after the update: completeness %s, uniqueness %s; want ok", orders["completeness"].Status, orders["uniqueness"].Status)
	}
	validity := orders["validity"]
	if validity.Status != "warn" || validity.Passed != 1 || validity.Failed != 1 ||
		validity.Detail != "1 of 2 rows broke known_status; gate first_id (warn) failed in update "+strconv.FormatInt(update.ID, 10) {
		t.Errorf("validity: %+v", validity)
	}
	if status := orders["timeliness"].Status; status != "ok" && status != "unmeasured" {
		t.Errorf("timeliness: %s, want ok or unmeasured", status)
	}

	var table struct {
		Name    string
		Quality []qualityDimension
	}
	sendJSON(t, http.MethodGet, base+"/api/tables/shop/orders", nil, &table)
	if table.Name != "orders" || dimensionsByName(table.Quality)["validity"].Status != "warn" {
		t.Errorf("the table answer: %+v", table)
	}
	var missing struct{ Error string }
	if status := sendJSON(t, http.MethodGet, base+"/api/pipelines/nope/quality", nil, &missing); status != http.StatusNotFound {
		t.Errorf("an unknown pipeline: status %d, want 404", status)
	}
}
