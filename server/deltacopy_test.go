package server_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

// TestTheTablePageShowsTheDeltaCopy runs a SQL project whose table has a
// Delta copy, on a real server. The table's API shows the copy and the
// table version its latest commit holds; a table without the property
// shows no copy.
func TestTheTablePageShowsTheDeltaCopy(t *testing.T) {
	dir := project(t, `name: shop
storage: ./lake
checkpoints: ./ckpt
log: { level: error }
pipelines:
  - name: ingest
    sql: pipelines/ingest
    trigger: { every: 20ms }
`)
	t.Chdir(dir)
	sql := `CREATE OR REFRESH STREAMING TABLE views
TBLPROPERTIES ('delta.copy' = 'true')
AS SELECT * FROM STREAM read_files('landing/', format => 'json');

CREATE OR REFRESH MATERIALIZED VIEW pages
AS SELECT page, count(*) AS hits FROM views GROUP BY page;`
	if err := os.WriteFile("pipelines/ingest/bronze.sql", []byte(sql), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll("pipelines/analytics"); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("stream.yaml")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.FromConfig(cfg, server.NoSignals(), server.Logger(quiet()), server.EngineOptions(engine.HistoryInterval(0)))
	if err != nil {
		t.Fatal(err)
	}
	api := &client{t: t, base: startServer(t, srv)}
	var detail observe.Table
	for round := 1; round <= 2; round++ {
		content := fmt.Sprintf(`{"user_id": %d, "page": "p%d"}`+"\n", round, round)
		if err := os.WriteFile(filepath.Join("landing", fmt.Sprintf("part-%03d.json", round)), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		waitFor(t, fmt.Sprintf("round %d in the copy", round), func() bool {
			detail = observe.Table{}
			api.get("/api/tables/ingest/views", &detail)
			return detail.DeltaCopy != nil && detail.DeltaCopy.Rows == int64(round)
		})
	}
	copied := detail.DeltaCopy
	if !copied.Written || copied.Error != "" || copied.Weights != "rows" || copied.Location != detail.Location+"_delta" {
		t.Fatalf("delta copy: %+v (table at %s)", copied, detail.Location)
	}
	if copied.DeltaVersion < 1 || copied.TableVersion < 2 || copied.Epoch == 0 || copied.Files == 0 || copied.Bytes == 0 || copied.Time == nil {
		t.Fatalf("delta copy: %+v", copied)
	}
	var other observe.Table
	api.get("/api/tables/ingest/pages", &other)
	if other.DeltaCopy != nil {
		t.Fatalf("a table without delta.copy shows a copy: %+v", other.DeltaCopy)
	}
}
