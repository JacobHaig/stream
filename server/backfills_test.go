package server_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

// backfillYAML is a pipeline that reads one folder per day.
const backfillYAML = `log: { level: error }
defaults: { trigger: manual }
pipelines:
  - name: shop
    sql: shop
    parameters: { day: { type: date, default: 2026-12-19 } }
`

const backfillSQL = `CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('landing/{{day}}/', format => 'json');
CREATE MATERIALIZED VIEW totals AS SELECT region, COUNT(*) AS orders FROM orders GROUP BY region;
`

type backfillPlan struct {
	Value   string
	Sources []struct {
		Source, Reads string
		ReadsAs       string `json:"as"`
	}
	Changes []struct{ Table, Decision, Reason string }
	Refused string
}

type backfillReply struct {
	DryRun   bool `json:"dry_run"`
	Plan     []backfillPlan
	Backfill *observe.Backfill
	Message  string
	Error    string
}

func writeBackfillFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for path, text := range files {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, path), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func ownOffsets(t *testing.T, srv *server.Server) []byte {
	t.Helper()
	checkpoint, err := engine.ReadCheckpoint(t.Context(), srv.Service().Checkpoints(), "shop")
	if err != nil {
		t.Fatal(err)
	}
	return checkpoint.Ends["orders_files"]
}

func waitBackfill(t *testing.T, base, backfillID string) observe.Backfill {
	t.Helper()
	var backfill observe.Backfill
	waitFor(t, "backfill "+backfillID+" to end", func() bool {
		backfill = observe.Backfill{}
		if status := sendJSON(t, http.MethodGet, base+"/api/pipelines/shop/backfills/"+backfillID, nil, &backfill); status != http.StatusOK {
			t.Fatalf("get backfill: %d", status)
		}
		return backfill.State.Done()
	})
	return backfill
}

// A backfill over three dates reads each date's folder into the
// pipeline's tables, records one update per date, and leaves the
// pipeline's own offsets as they were; the pipeline's next update
// recomputes nothing.
func TestBackfillAPI(t *testing.T) {
	dir := t.TempDir()
	writeBackfillFiles(t, dir, map[string]string{"stream.yaml": backfillYAML, "shop/shop.sql": backfillSQL,
		"landing/2026-12-19/1.json": "{\"id\":1,\"region\":\"eu\"}\n{\"id\":2,\"region\":\"us\"}\n",
		"landing/2026-12-01/1.json": "{\"id\":3,\"region\":\"eu\"}\n",
		"landing/2026-12-02/1.json": "{\"id\":4,\"region\":\"eu\"}\n",
		"landing/2026-12-03/1.json": "{\"id\":5,\"region\":\"us\"}\n",
		"landing/2026-12-04/1.json": "{\"id\":6,\"region\":\"us\",\"coupon\":\"x\"}\n"})
	t.Chdir(dir)
	srv, base, stop := settingsServer(t, dir)
	backfills := base + "/api/pipelines/shop/backfills"

	// Before the pipeline ever ran, a backfill has nothing to add to.
	var early backfillReply
	if status := sendJSON(t, http.MethodPost, backfills, map[string]any{"parameter": "day", "values": []string{"2026-12-01"}}, &early); status != http.StatusConflict ||
		!strings.Contains(early.Message, "has not committed an update yet") {
		t.Fatalf("backfill before a first update: %d %+v", status, early)
	}

	runAndWait(t, srv, base, nil)
	own := ownOffsets(t, srv)

	// Bad requests.
	for _, body := range []map[string]any{
		{"parameter": "nope", "values": []string{"1"}},
		{"parameter": "day", "values": []string{"yesterday"}},
		{"parameter": "day", "from": "2026-12-03", "to": "2026-12-01"},
		{"parameter": "day"},
	} {
		var reply backfillReply
		if status := sendJSON(t, http.MethodPost, backfills, body, &reply); status != http.StatusBadRequest {
			t.Fatalf("%v: %d %+v", body, status, reply)
		}
	}

	// The dry run lists the sources and the decisions of each value.
	var dry backfillReply
	if status := sendJSON(t, http.MethodPost, backfills, map[string]any{"parameter": "day", "from": "2026-12-01", "to": "2026-12-03", "dry_run": true}, &dry); status != http.StatusOK ||
		len(dry.Plan) != 3 || dry.Backfill != nil {
		t.Fatalf("dry run: %d %+v", status, dry)
	}
	for index, plan := range dry.Plan {
		if plan.Refused != "" || len(plan.Sources) != 1 || plan.Sources[0].Source != "orders_files" ||
			!strings.HasPrefix(plan.Sources[0].ReadsAs, "orders_files__backfill_") || !strings.Contains(plan.Sources[0].Reads, plan.Value) ||
			len(plan.Changes) != 2 || plan.Changes[0].Decision != "new_data" || plan.Changes[1].Decision != "new_data" {
			t.Fatalf("plan %d: %+v", index, plan)
		}
	}

	// Values the backfill refuses: one that reads the pipeline's own folder,
	// and one whose input changes a table's schema.
	for _, value := range []string{"2026-12-19", "2026-12-04"} {
		var refused backfillReply
		if status := sendJSON(t, http.MethodPost, backfills, map[string]any{"parameter": "day", "values": []string{value}}, &refused); status != http.StatusConflict ||
			len(refused.Plan) != 1 || refused.Plan[0].Refused == "" {
			t.Fatalf("value %s: %d %+v", value, status, refused)
		}
	}

	var started backfillReply
	if status := sendJSON(t, http.MethodPost, backfills, map[string]any{"parameter": "day", "from": "2026-12-01", "to": "2026-12-03", "reason": "files came late"}, &started); status != http.StatusAccepted ||
		started.Backfill == nil || started.Backfill.Number != 1 {
		t.Fatalf("start: %d %+v", status, started)
	}
	backfill := waitBackfill(t, base, "1")
	if backfill.State != observe.BackfillCompleted || backfill.Reason != "files came late" || len(backfill.Values) != 3 {
		t.Fatalf("backfill: %+v", backfill)
	}
	for _, value := range backfill.Values {
		update, found := srv.Recorder().Update("shop", value.UpdateID)
		if value.State != observe.ValueCompleted || value.RowsRead != 1 || value.SettingsHash == "" || !found ||
			!strings.Contains(update.Reason, "backfill 1: day="+value.Value) || update.SettingsHash != value.SettingsHash {
			t.Fatalf("value %+v, update %+v", value, update)
		}
	}
	if got := rowsOf(t, dir, "orders"); got != 5 {
		t.Fatalf("orders has %d rows, want 5", got)
	}
	if !bytes.Equal(ownOffsets(t, srv), own) {
		t.Fatal("the backfill moved the pipeline's own offsets")
	}

	// The pipeline's own update after the backfill recomputes nothing.
	writeBackfillFiles(t, dir, map[string]string{"landing/2026-12-19/2.json": "{\"id\":7,\"region\":\"eu\"}\n"})
	runAndWait(t, srv, base, nil)
	last := srv.Recorder().Updates("shop", 0, 1)[0]
	if last.RowsRead != 1 || len(last.Recomputed) != 0 {
		t.Fatalf("the pipeline's own update: %+v", last)
	}

	var list struct {
		Backfills []observe.Backfill
	}
	if status := sendJSON(t, http.MethodGet, backfills, nil, &list); status != http.StatusOK || len(list.Backfills) != 1 {
		t.Fatalf("list: %d %+v", status, list)
	}
	var reply backfillReply
	if status := sendJSON(t, http.MethodPost, backfills+"/1/cancel", nil, &reply); status != http.StatusConflict {
		t.Fatalf("cancel of an ended backfill: %d", status)
	}
	if status := sendJSON(t, http.MethodGet, backfills+"/9", nil, &reply); status != http.StatusNotFound {
		t.Fatalf("get of a missing backfill: %d", status)
	}

	// A backfill that runs when the server stops is interrupted, and can be
	// resumed; a value whose folder was read already reads nothing again.
	stop()
	path := filepath.Join(srv.Service().Checkpoints(), "_settings", "backfills", "shop.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var file map[string]any
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	saved := file["backfills"].([]any)[0].(map[string]any)
	saved["state"] = "running"
	saved["values"].([]any)[2].(map[string]any)["state"] = "running"
	if data, err = json.Marshal(file); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	_, base, _ = settingsServer(t, dir)
	backfills = base + "/api/pipelines/shop/backfills"
	var interrupted observe.Backfill
	if status := sendJSON(t, http.MethodGet, backfills+"/1", nil, &interrupted); status != http.StatusOK ||
		interrupted.State != observe.BackfillInterrupted || interrupted.Values[2].State != observe.ValueInterrupted {
		t.Fatalf("after a restart: %d %+v", status, interrupted)
	}
	var resumed backfillReply
	if status := sendJSON(t, http.MethodPost, backfills+"/1/resume", nil, &resumed); status != http.StatusAccepted {
		t.Fatalf("resume: %d %+v", status, resumed)
	}
	backfill = waitBackfill(t, base, "1")
	if backfill.State != observe.BackfillCompleted || backfill.Values[2].RowsRead != 0 || backfill.Values[0].UpdateID != interrupted.Values[0].UpdateID {
		t.Fatalf("resumed: %+v", backfill)
	}
	if got := rowsOf(t, dir, "orders"); got != 6 {
		t.Fatalf("orders has %d rows after the resume, want 6", got)
	}
}
