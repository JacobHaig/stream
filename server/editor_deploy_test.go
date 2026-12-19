package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/editor"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
	"github.com/uhstray-io/stream/storage"
)

type deployment struct {
	Revision, Path, SQL, Pipeline, Error string
	UpdateID                             string `json:"update_id"`
}

func deployProject(t *testing.T) (*config.Config, string) {
	t.Helper()
	initial, root := editorServer(t)
	t.Chdir(root)
	response := postEditor(t, initial.URL, "/api/editor/save", map[string]any{"document": editorDocument("landing/orders")})
	saved := decodeEditor[deployment](t, response)
	if saved.Revision == "" {
		t.Fatalf("save: %+v", saved)
	}
	cfg, err := config.Discover(root)
	if err != nil {
		t.Fatal(err)
	}
	pipeline := cfg.Pipelines[0]
	pipeline.Trigger = config.Trigger{Kind: config.TriggerManual}
	pipeline.Budget = budget.Of(budget.RowsPerEpochLimit(100, budget.Pause))
	pipeline.Parallelism = 1
	pipeline.Lineage = config.Lineage{Set: true, Capture: true}
	pipeline.SchemaEvolution = "rescue"
	return cfg, saved.Revision
}

func serveDeploy(t *testing.T, cfg *config.Config, opts ...server.Option) (*server.Server, string, func()) {
	t.Helper()
	srv, err := server.FromConfig(cfg, append([]server.Option{server.NoSignals(), server.Logger(quiet()), server.Token("")}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	live := httptest.NewServer(srv.Handler())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.RunService(ctx) }()
	stop := sync.OnceFunc(func() {
		live.Close()
		cancel()
		if err := <-done; err != nil {
			t.Errorf("RunService: %v", err)
		}
	})
	t.Cleanup(stop)
	waitFor(t, "shop ready", func() bool {
		select {
		case err := <-done:
			done <- err
			t.Fatalf("RunService: %v", err)
		default:
		}
		ready, _ := srv.Service().Ready()
		return ready
	})
	return srv, live.URL, stop
}

func deployDraft(t *testing.T, base, revision string, document map[string]any, status int) deployment {
	t.Helper()
	var result deployment
	waitFor(t, "idle pipeline", func() bool {
		resp := postEditor(t, base, "/api/editor/deploy", map[string]any{"base_revision": revision, "document": document})
		result = decodeEditor[deployment](t, resp)
		if resp.StatusCode == http.StatusConflict && strings.Contains(result.Error, schedule.ErrBusy.Error()) {
			return false
		}
		if resp.StatusCode != status {
			t.Fatalf("deploy: %s %+v", resp.Status, result)
		}
		return true
	})
	return result
}

func deployUpdate(t *testing.T, srv *server.Server, result deployment) observe.Update {
	t.Helper()
	return deployedPipelineUpdate(t, srv, "shop", result)
}

func deployedPipelineUpdate(t *testing.T, srv *server.Server, name string, result deployment) observe.Update {
	t.Helper()
	updateID, err := strconv.ParseInt(result.UpdateID, 10, 64)
	if err != nil || updateID <= 0 || result.Pipeline != name || result.Path != name+"/"+name+".sql" || result.Revision == "" {
		t.Fatalf("response: %+v", result)
	}
	var update observe.Update
	waitFor(t, "deployed update", func() bool {
		var found bool
		update, found = srv.Recorder().Update(name, updateID)
		return found && update.Ended != nil
	})
	if update.Cause != observe.CauseManual || update.Reason != "deploy revision "+result.Revision {
		t.Fatalf("wrong update: %+v", update)
	}
	return update
}

func TestEditorDeployRecomputesAndRestarts(t *testing.T) {
	cfg, base := deployProject(t)
	srv, url, stop := serveDeploy(t, cfg)
	var catalog struct{ Editable, Deployable bool }
	(&client{t: t, base: url}).get("/api/editor/catalog", &catalog)
	if !catalog.Editable || !catalog.Deployable {
		t.Fatalf("catalog: %+v", catalog)
	}
	document := editorDocument("landing/orders")
	first := deployDraft(t, url, base, document, http.StatusOK)
	if update := deployUpdate(t, srv, first); update.State != observe.UpdateCompleted || update.RowsAdded != 2 {
		t.Fatalf("initial: %+v", update)
	}
	nodes := document["nodes"].([]map[string]any)
	nodes[1]["fields"].(map[string]string)["condition"] = "amount > 800"
	next := deployDraft(t, url, first.Revision, document, http.StatusOK)
	update := deployUpdate(t, srv, next)
	if update.State != observe.UpdateCompleted || update.RowsRemoved != 1 || len(update.Flows) != 1 || update.Flows[0].Decision == nil || update.Flows[0].Decision.Kind != "recompute" {
		t.Fatalf("swap: %+v", update)
	}
	current, _ := srv.Service().Pipeline("shop")
	definition := current.(*sqlproject.Pipeline)
	logical, err := definition.Plan()
	capture, set := definition.LineageCapture()
	if err != nil || logical.Parallelism != 1 || !capture || !set || definition.Defaults.SchemaEvolution != "rescue" || !definition.Budget().Equal(cfg.Pipelines[0].Budget) || definition.Src[0] != next.SQL {
		t.Fatalf("replacement settings: %+v %v", definition, err)
	}
	deployDraft(t, url, first.Revision, document, http.StatusPreconditionFailed)
	nodes[1]["kind"] = "select"
	nodes[1]["fields"] = map[string]string{"columns": "id"}
	failure := deployDraft(t, url, next.Revision, document, http.StatusConflict)
	if !strings.Contains(failure.Error, "amount") || !strings.Contains(failure.Error, "full refresh") {
		t.Fatalf("breaking change: %+v", failure)
	}
	_, revision, err := (editor.Project{Root: cfg.Dir}).Load("shop")
	after, _ := srv.Service().Pipeline("shop")
	if err != nil || revision != next.Revision || after != current {
		t.Fatalf("refused change: %s %v", revision, err)
	}
	stop()
	const dayTwo = `{"id":4,"country":"NL","amount":750,"rate":0.2}
{"id":5,"country":"UK","amount":850,"rate":0.2}
`
	if err := os.WriteFile("landing/orders/day2.json", []byte(dayTwo), 0644); err != nil {
		t.Fatal(err)
	}
	restarted, _, _ := serveDeploy(t, cfg)
	if err := restarted.Service().RunNow("shop"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "post-restart update", func() bool {
		updates := restarted.Recorder().Updates("shop", 0, 1)
		return len(updates) > 0 && updates[0].ID > update.ID && updates[0].State == observe.UpdateCompleted
	})
	snapshot, err := stream.ReadSnapshot(t.Context(), filepath.Join(cfg.Storage, "big_orders"))
	if rows := snapshot.Lines(); err != nil || len(rows) != 2 || !strings.HasPrefix(rows[0], "id=1 ") || !strings.HasPrefix(rows[1], "id=5 ") {
		t.Fatalf("after restart: %v %v", rows, err)
	}
}

func TestEditorDeployRollsBackOnSchedulerConflict(t *testing.T) {
	cfg, base := deployProject(t)
	other := stream.NewPipeline("other", stream.Storage(cfg.Storage))
	other.SQLFile("other.sql", "CREATE MATERIALIZED VIEW taken AS SELECT * FROM read_files('landing/orders', format => 'json');")
	srv, url, _ := serveDeploy(t, cfg, server.Pipeline(other, schedule.Manual()))
	before, _ := srv.Service().Pipeline("shop")
	document := editorDocument("landing/orders")
	document["nodes"].([]map[string]any)[2]["fields"].(map[string]string)["name"] = "taken"
	refused := deployDraft(t, url, base, document, http.StatusConflict)
	if !strings.Contains(refused.Error, "both write") {
		t.Fatalf("expected conflict after persistence: %+v", refused)
	}
	_, revision, err := (editor.Project{Root: cfg.Dir}).Load("shop")
	after, _ := srv.Service().Pipeline("shop")
	if err != nil || revision != base || after != before || len(srv.Recorder().Updates("shop", 0, 1)) > 0 {
		t.Fatalf("rollback: %s %v", revision, err)
	}
}

func TestEditorDeployBusy(t *testing.T) {
	cfg, base := deployProject(t)
	srv, url, _ := serveDeploy(t, cfg)
	_, err := srv.Service().Replace(t.Context(), "shop", func() (engine.Pipeline, string, error) {
		response := postEditor(t, url, "/api/editor/deploy", map[string]any{"document": editorDocument("landing/orders"), "base_revision": base})
		if response.StatusCode != http.StatusConflict || !strings.Contains(decodeEditor[deployment](t, response).Error, schedule.ErrBusy.Error()) {
			t.Fatal("overlap not refused")
		}
		return nil, "", schedule.ErrBusy
	})
	if err != schedule.ErrBusy {
		t.Fatal(err)
	}
}

func TestEditorDeploySerializesConcurrentSave(t *testing.T) {
	cfg, base := deployProject(t)
	var armed atomic.Bool
	preparing, saving, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var started sync.Once
	srv, _, _ := serveDeploy(t, cfg, server.Opener(func(ctx context.Context, path string) (storage.Bucket, error) {
		if path == filepath.Join(cfg.Dir, "landing", "orders") {
			if armed.CompareAndSwap(true, false) {
				close(preparing)
				<-release
			} else {
				started.Do(func() { close(saving) })
			}
		}
		return storage.Open(ctx, path)
	}))
	defer unblock()
	submit := func(action, condition string) <-chan *httptest.ResponseRecorder {
		document := editorDocument("landing/orders")
		document["nodes"].([]map[string]any)[1]["fields"].(map[string]string)["condition"] = condition
		body, err := json.Marshal(map[string]any{"document": document, "base_revision": base})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest("POST", "http://localhost/api/editor/"+action, bytes.NewReader(body))
		result := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			response := httptest.NewRecorder()
			srv.Handler().ServeHTTP(response, request)
			result <- response
		}()
		return result
	}
	armed.Store(true)
	deployed := submit("deploy", "amount > 800")
	select {
	case <-preparing:
	case response := <-deployed:
		t.Fatalf("did not prepare: %s", response.Body)
	case <-time.After(5 * time.Second):
		t.Fatal("did not begin preparing")
	}
	if response := <-submit("deploy", "amount > 400"); response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), schedule.ErrBusy.Error()) {
		t.Fatalf("overlap: %d %s", response.Code, response.Body)
	}
	saved := submit("save", "amount > 200")
	select {
	case <-saving:
	case response := <-saved:
		t.Fatalf("save completed during prepare: %s", response.Body)
	case <-time.After(5 * time.Second):
		t.Fatal("did not start saving")
	}
	unblock()
	response := <-deployed
	if response.Code != http.StatusOK {
		t.Fatalf("deploy: %s", response.Body)
	}
	if result := <-saved; result.Code != http.StatusPreconditionFailed {
		t.Fatalf("save: %d %s", result.Code, result.Body)
	}
	var accepted deployment
	if err := json.Unmarshal(response.Body.Bytes(), &accepted); err != nil {
		t.Fatal(err)
	}
	if update := deployUpdate(t, srv, accepted); update.State != observe.UpdateCompleted || update.RowsAdded != 1 {
		t.Fatalf("winner: %+v", update)
	}
	_, revision, err := (editor.Project{Root: cfg.Dir}).Load("shop")
	if err != nil || revision != accepted.Revision {
		t.Fatalf("disk: %s %v", revision, err)
	}
}

func TestEditorDeployKeepsRevisionWhenRunFails(t *testing.T) {
	cfg, base := deployProject(t)
	srv, url, _ := serveDeploy(t, cfg)
	if err := os.WriteFile(filepath.Join(cfg.Storage, "blocked"), []byte("not a table directory"), 0644); err != nil {
		t.Fatal(err)
	}
	document := editorDocument("landing/orders")
	document["nodes"].([]map[string]any)[2]["fields"].(map[string]string)["name"] = "blocked"
	accepted := deployDraft(t, url, base, document, http.StatusOK)
	if update := deployUpdate(t, srv, accepted); update.State != observe.UpdateFailed {
		t.Fatalf("update: %+v", update)
	}
	current, _ := srv.Service().Pipeline("shop")
	_, revision, err := (editor.Project{Root: cfg.Dir}).Load("shop")
	if err != nil || revision != accepted.Revision || base == revision || current.(*sqlproject.Pipeline).Src[0] != accepted.SQL {
		t.Fatalf("lost accepted revision: %s %v", revision, err)
	}
}

func TestEditorDeployGuards(t *testing.T) {
	cfg, base := deployProject(t)
	for _, test := range []struct {
		label   string
		option  server.Option
		status  int
		headers map[string]string
	}{
		{"read-only", server.Address("0.0.0.0:0"), http.StatusForbidden, nil},
		{"token", server.Token("secret"), http.StatusUnauthorized, nil},
		{"origin", server.Token(""), http.StatusForbidden, map[string]string{"Origin": "https://another.host"}},
	} {
		t.Run(test.label, func(t *testing.T) {
			_, url, _ := serveDeploy(t, cfg, test.option)
			browser := client{t: t, base: url}
			if status, _ := browser.do("POST", "/api/editor/deploy", test.headers); status != test.status {
				t.Fatalf("status %d", status)
			}
			if test.label == "read-only" {
				var catalog struct{ Editable, Deployable bool }
				browser.get("/api/editor/catalog", &catalog)
				if catalog.Deployable || catalog.Editable {
					t.Fatal("read-only deploy enabled")
				}
			}
		})
	}
	_, url, _ := serveDeploy(t, cfg)
	document := editorDocument("landing/orders")
	document["pipeline"] = "unregistered"
	deployDraft(t, url, base, document, http.StatusConflict)
	document["pipeline"] = "../shop"
	deployDraft(t, url, base, document, http.StatusBadRequest)
	document["pipeline"] = "shop"
	if err := os.WriteFile("shop/other.sql", []byte("-- not owned"), 0644); err != nil {
		t.Fatal(err)
	}
	var catalog struct{ Deployable bool }
	(&client{t: t, base: url}).get("/api/editor/catalog", &catalog)
	if catalog.Deployable {
		t.Fatal("multi-file deployment enabled")
	}
	deployDraft(t, url, base, document, http.StatusConflict)
}

func TestEditorDeployAfterExternalRewrite(t *testing.T) {
	cfg, base := deployProject(t)
	srv, url, _ := serveDeploy(t, cfg)
	before, _ := srv.Service().Pipeline("shop")
	path := filepath.Join(cfg.Dir, "shop", "shop.sql")
	for _, body := range []string{"-- changed\n" + before.(*sqlproject.Pipeline).Src[0], "incomplete SQL"} {
		if err := os.WriteFile(path, []byte(body), 0644); err != nil {
			t.Fatal(err)
		}
		result := deployDraft(t, url, base, editorDocument("landing/orders"), http.StatusPreconditionFailed)
		after, _ := srv.Service().Pipeline("shop")
		data, err := os.ReadFile(path)
		if err != nil || string(data) != body || before != after || result.UpdateID != "" {
			t.Fatalf("stale deployment changed disk or live pipeline: %+v %s %v", result, data, err)
		}
	}
}

func chainedOrdersDraft() map[string]any {
	document := editorDocument("landing/orders")
	nodes := document["nodes"].([]map[string]any)
	document["nodes"] = append(nodes, map[string]any{
		"id": "n_report", "kind": "materialized_view", "position": map[string]any{"x": 820, "y": 40},
		"fields": map[string]string{"name": "report"},
	})
	document["edges"] = append(document["edges"].([]map[string]any), map[string]any{
		"from": "n_sink", "from_port": "rows", "to": "n_report", "to_port": "rows",
	})
	return document
}

func TestEditorDeployRejectsImpossibleFreshness(t *testing.T) {
	cfg, base := deployProject(t)
	cfg.Pipelines[0].Trigger = config.Trigger{Kind: config.TriggerEvery, Every: time.Hour}
	cfg.Pipelines[0].Freshness.ErrorAfter = 2 * time.Hour
	srv, url, stop := serveDeploy(t, cfg)
	waitFor(t, "initial shop commit", func() bool {
		updates := srv.Recorder().Updates("shop", 0, 1)
		return len(updates) == 1 && updates[0].State == observe.UpdateCompleted
	})
	read := func(path string) []byte {
		t.Helper()
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return content
	}
	const sqlPath, layoutPath = "shop/shop.sql", "_editor/shop.json"
	sql, layout := read(sqlPath), read(layoutPath)
	before, _ := srv.Service().Pipeline("shop")
	initial := srv.Recorder().Updates("shop", 0, 1)[0]
	document := chainedOrdersDraft()
	document["nodes"].([]map[string]any)[1]["fields"].(map[string]string)["condition"] = "amount > 800"
	result := deployDraft(t, url, base, document, http.StatusConflict)
	if result.UpdateID != "" || !strings.Contains(result.Error, "table report") || !strings.Contains(result.Error, "shop.big_orders") {
		t.Fatalf("expected refusal of the new dependency, got %+v", result)
	}
	if !bytes.Equal(sql, read(sqlPath)) || !bytes.Equal(layout, read(layoutPath)) {
		t.Fatal("failed deployment changed the SQL or editor layout")
	}
	after, _ := srv.Service().Pipeline("shop")
	status, _ := srv.Service().Snapshot("shop")
	if after != before || status.Queued != nil || status.CurrentUpdate != nil || status.LastUpdate == nil || status.LastUpdate.ID != initial.ID {
		t.Fatalf("failed deployment changed the pipeline or queued an update: %+v", status)
	}
	// Only the old filter accepts this order. Running it also checks that
	// the engine and the scheduler still have the same definition.
	if err := os.WriteFile("landing/orders/day2.json", []byte(`{"id":4,"country":"NL","amount":750,"rate":0.2}`+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := srv.Service().RunNow("shop"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "old definition to process new input", func() bool {
		latest := srv.Recorder().Updates("shop", 0, 1)[0]
		return latest.ID == initial.ID+1 && latest.State == observe.UpdateCompleted && latest.RowsAdded == 1
	})
	stop()
	if _, err := server.FromConfig(cfg); err != nil {
		t.Fatalf("cannot restart after refusal: %v", err)
	}
}

func TestEditorDeployWarnsOnImpossibleFreshness(t *testing.T) {
	cfg, base := deployProject(t)
	cfg.Pipelines[0].Trigger = config.Trigger{Kind: config.TriggerEvery, Every: time.Hour}
	cfg.Pipelines[0].Freshness.ErrorAfter = 2 * time.Hour
	cfg.Pipelines[0].Freshness.Unachievable = "warn"
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	srv, url, stop := serveDeploy(t, cfg, server.Logger(logger))
	result := deployDraft(t, url, base, chainedOrdersDraft(), http.StatusOK)
	if update := deployUpdate(t, srv, result); update.State != observe.UpdateCompleted {
		t.Fatalf("deploy with warning: %+v", update)
	}
	stop()
	if !strings.Contains(logs.String(), "table report") || !strings.Contains(logs.String(), "shop.big_orders") {
		t.Fatalf("missing warning: %s", logs.String())
	}
	if _, err := server.FromConfig(cfg, server.Logger(quiet())); err != nil {
		t.Fatalf("cannot restart after deployment with warning: %v", err)
	}
}

func TestEditorDeployFirstPipeline(t *testing.T) {
	_, root := editorServer(t)
	t.Chdir(root)
	if err := os.WriteFile("stream.yaml", []byte("defaults: { trigger: manual, parallelism: 1 }\n"), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.ForService(root)
	if err != nil {
		t.Fatal(err)
	}
	srv, address, stop := serveDeploy(t, cfg)
	var catalog struct{ Discover bool }
	(&client{t: t, base: address}).get("/api/editor/catalog", &catalog)
	if !catalog.Discover {
		t.Fatal("cannot create the first pipeline")
	}
	draft := editorDocument("landing/orders")
	refused := deployDraft(t, address, "", draft, http.StatusConflict)
	if !strings.Contains(refused.Error, "Save") {
		t.Fatalf("missing next step: %+v", refused)
	}
	saved := decodeEditor[deployment](t, postEditor(t, address, "/api/editor/save", map[string]any{"document": draft}))
	if saved.Revision == "" || len(srv.Service().Names()) != 0 {
		t.Fatalf("save: %+v", saved)
	}
	deployDraft(t, address, "stale", draft, http.StatusPreconditionFailed)
	first := deployDraft(t, address, saved.Revision, draft, http.StatusOK)
	if update := deployUpdate(t, srv, first); update.State != observe.UpdateCompleted || update.RowsAdded != 2 {
		t.Fatalf("new pipeline: %+v", update)
	}
	live, found := srv.Service().Pipeline("shop")
	if !found {
		t.Fatal("pipeline missing after deploy")
	}
	logical, err := live.(*sqlproject.Pipeline).Plan()
	if err != nil || logical.Parallelism != 1 {
		t.Fatalf("lost project settings: %+v %v", logical, err)
	}
	draft["nodes"].([]map[string]any)[1]["fields"].(map[string]string)["condition"] = "amount > 800"
	next := deployDraft(t, address, first.Revision, draft, http.StatusOK)
	if update := deployUpdate(t, srv, next); update.State != observe.UpdateCompleted || update.RowsRemoved != 1 {
		t.Fatalf("replacement: %+v", update)
	}
	stop()
	fresh, err := config.Discover(root)
	if err != nil {
		t.Fatal(err)
	}
	restarted, _, _ := serveDeploy(t, fresh)
	loaded, exists := restarted.Service().Pipeline("shop")
	if !exists || loaded.(*sqlproject.Pipeline).Src[0] != next.SQL {
		t.Fatal("restart lost the new pipeline")
	}
}

func TestEditorExplicitListCannotAddUndeclaredPipeline(t *testing.T) {
	cfg, _ := deployProject(t)
	if err := os.WriteFile("stream.yaml", cfg.YAML(), 0644); err != nil {
		t.Fatal(err)
	}
	declared, err := config.Discover(cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	srv, address, _ := serveDeploy(t, declared)
	draft := editorDocument("landing/orders")
	draft["pipeline"] = "second"
	draft["nodes"].([]map[string]any)[2]["fields"].(map[string]string)["name"] = "other_orders"
	saved := decodeEditor[deployment](t, postEditor(t, address, "/api/editor/save", map[string]any{"document": draft}))
	if saved.Revision == "" {
		t.Fatal(saved.Error)
	}
	refused := deployDraft(t, address, saved.Revision, draft, http.StatusConflict)
	if !strings.Contains(refused.Error, "configuration") || len(srv.Service().Names()) != 1 {
		t.Fatalf("refusal: %+v", refused)
	}
}

func TestEditorSaveRefusesLiveOutputCollision(t *testing.T) {
	cfg, _ := deployProject(t)
	_, address, _ := serveDeploy(t, cfg)
	draft := editorDocument("landing/orders")
	draft["pipeline"] = "second"
	response := postEditor(t, address, "/api/editor/save", map[string]any{"document": draft})
	failure := decodeEditor[deployment](t, response)
	if response.StatusCode != 409 || !strings.Contains(failure.Error, "big_orders") || !strings.Contains(failure.Error, "shop") {
		t.Fatalf("%s: %+v", response.Status, failure)
	}
	if _, err := os.Stat("second/second.sql"); !os.IsNotExist(err) {
		t.Fatalf("unexpected file: %v", err)
	}
}

// A pipeline in pipelines/<name>/<name>.sql deploys from that file, the
// way it runs, and the editor writes no second copy of it.
func TestEditorDeploysAPipelineInASubfolder(t *testing.T) {
	project := t.TempDir()
	example := filepath.Join("..", "examples", "sql-many-pipelines")
	for _, folder := range []string{"pipelines", "landing"} {
		if err := os.CopyFS(filepath.Join(project, folder), os.DirFS(filepath.Join(example, folder))); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(project)
	cfg, err := config.Discover(project)
	if err != nil {
		t.Fatal(err)
	}
	for _, pipeline := range cfg.Pipelines {
		pipeline.Trigger = config.Trigger{Kind: config.TriggerManual}
	}
	_, address, _ := serveDeploy(t, cfg)
	response, err := http.Get(address + "/api/editor/document/audit")
	if err != nil {
		t.Fatal(err)
	}
	document := decodeEditor[map[string]any](t, response)
	revision := document["revision"].(string)
	if document["path"] != "pipelines/audit/audit.sql" {
		t.Fatalf("path %v", document["path"])
	}
	delete(document, "revision")
	delete(document, "path")
	for _, item := range document["nodes"].([]any) {
		node := item.(map[string]any)
		if node["kind"] == "filter" {
			node["fields"].(map[string]any)["condition"] = "amount >= 200"
		}
	}
	deployed := deployDraft(t, address, revision, document, http.StatusOK)
	if deployed.Path != "pipelines/audit/audit.sql" || !strings.Contains(deployed.SQL, "amount >= 200") {
		t.Fatalf("deployed: %+v", deployed)
	}
	if _, err := os.Stat(filepath.Join(project, "audit")); !os.IsNotExist(err) {
		t.Fatalf("the deployment wrote a second copy: %v", err)
	}
	written, err := os.ReadFile(filepath.Join(project, "pipelines", "audit", "audit.sql"))
	if err != nil || !strings.Contains(string(written), "amount >= 200") {
		t.Fatalf("file: %s %v", written, err)
	}
}
