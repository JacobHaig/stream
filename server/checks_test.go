package server_test

import (
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// The gates an update measured show on the update, on the table page and
// in the check runs; POST .../checks/run measures them again over the
// stored tables, with nothing recomputed, and the run joins the list.
func TestChecksAPI(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(t, 4)
	ingest := stream.NewPipeline("ingest", stream.Storage(testLake.storage))
	ingest.StreamingTable("views", ingest.ReadFiles("view_files", testLake.landing+"/", stream.JSON),
		stream.Gate("enough", "row_count() >= 1"),
		stream.Gate("small_ids", "range(user_id, 0, 2)", stream.WarnAt(1), stream.ErrorAt(0.9)))
	apiClient := startService(t, server.New(
		server.Pipeline(ingest, schedule.Every(30*time.Millisecond)),
		server.Checkpoints(testLake.checkpoints), server.Storage(testLake.storage),
		server.NoSignals(), server.Logger(quiet())))

	var checks observe.Checks
	waitFor(t, "a check run of an update", func() bool {
		checks = observe.Checks{}
		apiClient.get("/api/pipelines/ingest/checks", &checks)
		return len(checks.Runs) > 0
	})
	run := checks.Runs[0]
	if run.Source != observe.ChecksOfUpdate || run.UpdateID == 0 || len(run.Tables) != 1 || run.Summary.Warn != 1 ||
		run.Summary.Passed != 1 || run.Summary.Worst != "warn" {
		t.Fatalf("first run %+v", run)
	}
	var update observe.Update
	apiClient.get("/api/pipelines/ingest/updates/"+strconv.FormatInt(run.UpdateID, 10), &update)
	if update.Checks == nil || update.Checks.Worst != "warn" {
		t.Errorf("update checks %+v, want the worst level warn", update.Checks)
	}
	var page observe.Table
	apiClient.get("/api/tables/ingest/views", &page)
	if len(page.Checks) == 0 || len(page.Checks[0].Gates) != 2 {
		t.Errorf("table checks %+v, want the two gates", page.Checks)
	}

	code, body := apiClient.do("POST", "/api/pipelines/ingest/checks/run?table=views", nil)
	if code != http.StatusOK {
		t.Fatalf("POST checks/run = %d %s", code, body)
	}
	var rerun observe.CheckRun
	if err := json.Unmarshal(body, &rerun); err != nil {
		t.Fatal(err)
	}
	if rerun.Source != observe.ChecksRerun || len(rerun.Tables) != 1 || rerun.Tables[0].Version == 0 ||
		rerun.Tables[0].Rows != 4 || rerun.Summary.Warn != 1 {
		t.Fatalf("rerun %+v", rerun)
	}
	waitFor(t, "the rerun in the list", func() bool {
		checks = observe.Checks{}
		apiClient.get("/api/pipelines/ingest/checks", &checks)
		for _, listed := range checks.Runs {
			if listed.Source == observe.ChecksRerun {
				return true
			}
		}
		return false
	})

	for path, want := range map[string]int{
		"/api/pipelines/ingest/checks/run?table=nope": http.StatusNotFound,
		"/api/pipelines/nope/checks/run":              http.StatusNotFound,
	} {
		if code, body := apiClient.do("POST", path, nil); code != want {
			t.Errorf("POST %s = %d %s, want %d", path, code, body, want)
		}
	}
	if code, body := apiClient.do("GET", "/api/pipelines/ingest/checks?limit=0", nil); code != http.StatusBadRequest {
		t.Errorf("GET checks?limit=0 = %d %s, want 400", code, body)
	}
	if code, _ := apiClient.do("POST", "/api/pipelines/ingest/checks/run", map[string]string{"Origin": "http://evil.example"}); code != http.StatusForbidden {
		t.Errorf("a checks run from another origin = %d, want 403", code)
	}
}

// A checks-only run needs the operator role; a viewer reads the runs.
func TestChecksRunNeedsAnOperator(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(t, 2)
	ingest := stream.NewPipeline("ingest", stream.Storage(testLake.storage))
	ingest.StreamingTable("views", ingest.ReadFiles("view_files", testLake.landing+"/", stream.JSON),
		stream.Gate("enough", "row_count() >= 1"))
	apiClient := startService(t, server.New(
		server.Pipeline(ingest, schedule.Every(30*time.Millisecond)),
		server.Checkpoints(testLake.checkpoints), server.Storage(testLake.storage),
		server.RoleToken("vera", "viewer-token", config.RoleViewer),
		server.RoleToken("otto", "operator-token", config.RoleOperator),
		server.NoSignals(), server.Logger(quiet())))
	apiClient.token = "viewer-token"
	waitFor(t, "a check run", func() bool {
		var checks observe.Checks
		apiClient.get("/api/pipelines/ingest/checks", &checks)
		return len(checks.Runs) > 0
	})
	if code, body := apiClient.do("POST", "/api/pipelines/ingest/checks/run", nil); code != http.StatusForbidden {
		t.Errorf("a viewer's checks run = %d %s, want 403", code, body)
	}
	apiClient.token = "operator-token"
	if code, body := apiClient.do("POST", "/api/pipelines/ingest/checks/run", nil); code != http.StatusOK {
		t.Errorf("an operator's checks run = %d %s, want 200", code, body)
	}
}
