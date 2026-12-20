package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// The tests in this file hold every per-pipeline key of stream.yaml
// (config.Settings) to what it says, for `stream run` and `stream serve`
// alike: a key that one of them reads and drops changes nothing, and
// nothing else would say so.

// settingsProject writes a project with one folder of SQL per pipeline,
// each reading landing/, and makes it the working folder.
func settingsProject(t *testing.T, yaml string, queries map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	write(t, filepath.Join(dir, "stream.yaml"), "log: { level: error }\n"+yaml)
	for name, query := range queries {
		write(t, filepath.Join(dir, name, name+".sql"), query)
	}
	t.Chdir(dir)
	return dir
}

// copyOf is a streaming table that copies the landing files.
func copyOf(name string) string {
	return "CREATE STREAMING TABLE " + name + " AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n"
}

// land adds one landing file.
func land(t *testing.T, dir, name string, rows ...string) {
	t.Helper()
	write(t, filepath.Join(dir, "landing", name), strings.Join(rows, "\n")+"\n")
}

// rowCount is the number of rows of a table, 0 before it exists.
func rowCount(t *testing.T, dir, name string) int {
	t.Helper()
	snapshot, err := table.Read(t.Context(), filepath.Join(dir, "_lake", name))
	if err != nil {
		return 0
	}
	return len(snapshot.Rows)
}

// tableColumns are the names of a table's columns.
func tableColumns(t *testing.T, dir, name string) []string {
	t.Helper()
	snapshot, err := table.Read(t.Context(), filepath.Join(dir, "_lake", name))
	if err != nil {
		t.Fatal(err)
	}
	return snapshot.Schema.Names()
}

// serveUntil runs `stream serve` on the project until every named pipeline
// satisfies reached, and stops it.
func serveUntil(t *testing.T, dir, what string, reached func(observe.Pipeline) bool, names ...string) {
	t.Helper()
	serveUntilWithFlags(t, dir, nil, what, reached, names...)
}

func serveUntilWithFlags(t *testing.T, dir string, flags []string, what string, reached func(observe.Pipeline) bool, names ...string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stdout, stderr := &syncBuffer{}, &syncBuffer{}
	code := make(chan int, 1)
	args := append([]string{"serve", dir, "--addr", "127.0.0.1:0"}, flags...)
	go func() { code <- Main(ctx, args, stdout, stderr) }()
	address := regexp.MustCompile(`dashboard\s+(http://127\.0\.0\.1:\d+/)`)
	for _, name := range names {
		waitUntil(t, name+": "+what, 20*time.Second, func() bool {
			select {
			case exit := <-code:
				t.Fatalf("serve exited with %d\n%s\n%s", exit, stdout, stderr)
			default:
			}
			found := address.FindStringSubmatch(stdout.String())
			if found == nil {
				return false
			}
			response, err := http.Get(found[1] + "api/pipelines/" + name)
			if err != nil {
				return false
			}
			defer response.Body.Close()
			var detail observe.PipelineDetail
			return response.StatusCode == http.StatusOK &&
				json.NewDecoder(response.Body).Decode(&detail) == nil && reached(detail.Pipeline)
		})
	}
	cancel()
	if exit := <-code; exit != 0 {
		t.Fatalf("serve exited with %d\n%s\n%s", exit, stdout, stderr)
	}
}

// budgetYAML gives both pipelines a limit of one row an epoch that pauses,
// and one of them a limit of its own that nothing here reaches.
const budgetYAML = `defaults:
  trigger: { every: 50ms }
  budget:
    rows_per_epoch: { limit: 1, action: pause }
pipelines:
  - { name: tight, sql: tight }
  - name: loose
    sql: loose
    budget:
      rows_per_epoch: { limit: 1000, action: pause }
`

// budgetProject is the project of the budget tests, with one file of three
// rows waiting.
func budgetProject(t *testing.T) string {
	t.Helper()
	dir := settingsProject(t, budgetYAML, map[string]string{"tight": copyOf("tight"), "loose": copyOf("loose")})
	land(t, dir, "1.json", `{"id":1}`, `{"id":2}`, `{"id":3}`)
	return dir
}

// A budget of stream.yaml pauses a pipeline under `stream run`. The epoch
// that passes the limit commits whole, and no later run reads anything
// until the limit is raised. A pipeline's own limit replaces the default.
func TestRunEnforcesTheConfigBudget(t *testing.T) {
	dir := budgetProject(t)
	output := runCLI(t, "run", dir, "--once")
	if !strings.Contains(output, "budget: rows_per_epoch used 3") {
		t.Errorf("the run does not say that the budget paused it:\n%s", output)
	}
	land(t, dir, "2.json", `{"id":4}`)
	output = runCLI(t, "run", dir, "--once")
	if got := rowCount(t, dir, "tight"); got != 3 {
		t.Errorf("tight has %d rows, want the 3 of the epoch that passed the limit", got)
	}
	if got := rowCount(t, dir, "loose"); got != 4 {
		t.Errorf("loose has %d rows, want all 4: its own limit is 1000", got)
	}
	if !strings.Contains(output, "tight: paused by its budget (rows_per_epoch)") ||
		strings.Contains(output, "loose: paused") {
		t.Errorf("the second run does not say which pipeline its budget holds:\n%s", output)
	}

	// Raising the limit is how a pipeline that `stream run` runs goes on.
	write(t, filepath.Join(dir, "stream.yaml"), strings.Replace(budgetYAML, "limit: 1,", "limit: 100,", 1))
	runCLI(t, "run", dir, "--once")
	if got := rowCount(t, dir, "tight"); got != 4 {
		t.Errorf("tight has %d rows after its limit was raised, want 4", got)
	}
}

// The same budget pauses the pipeline under `stream serve`, and the API
// says that it is held.
func TestServeEnforcesTheConfigBudget(t *testing.T) {
	dir := budgetProject(t)
	serveUntil(t, dir, "the budget pause", func(snapshot observe.Pipeline) bool {
		return snapshot.Paused && snapshot.Budget != nil && snapshot.Budget.HeldBy == "rows_per_epoch"
	}, "tight")
	land(t, dir, "2.json", `{"id":4}`)
	serveUntil(t, dir, "its own limit, and every row", func(snapshot observe.Pipeline) bool {
		return !snapshot.Paused && snapshot.Budget != nil &&
			len(snapshot.Budget.Limits) == 1 && snapshot.Budget.Limits[0].Limit == 1000 &&
			rowCount(t, dir, "loose") == 4
	}, "loose")
	if got := rowCount(t, dir, "tight"); got != 3 {
		t.Errorf("tight has %d rows, want the 3 of the epoch that passed the limit", got)
	}
}

// bothCommands runs check once with `stream run --once` as the way to bring
// the project up to date, and once with `stream serve`.
func bothCommands(t *testing.T, check func(t *testing.T, update func(dir, table string, rows int))) {
	t.Run("run", func(t *testing.T) {
		check(t, func(dir, _ string, _ int) { runCLI(t, "run", dir, "--once") })
	})
	t.Run("serve", func(t *testing.T) {
		check(t, func(dir, name string, rows int) {
			serveUntil(t, dir, "its rows", func(observe.Pipeline) bool { return rowCount(t, dir, name) == rows }, name)
		})
	})
}

// expectations.on_violation is what an expectation with no ON VIOLATION
// clause does. The default would keep the failing row.
func TestConfigOnViolationApplies(t *testing.T) {
	bothCommands(t, func(t *testing.T, update func(dir, table string, rows int)) {
		dir := settingsProject(t, `defaults: { trigger: { every: 50ms } }
pipelines: [{ name: checked, sql: checked, expectations: { on_violation: drop } }]
`, map[string]string{"checked": "CREATE STREAMING TABLE checked (CONSTRAINT positive EXPECT (id > 0))\n" +
			"AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n"})
		land(t, dir, "1.json", `{"id":1}`, `{"id":-1}`)
		update(dir, "checked", 1)
		if got := rowCount(t, dir, "checked"); got != 1 {
			t.Errorf("checked has %d rows, want 1: the failing row is dropped", got)
		}
	})
}

// schema_evolution is what a new column in the files does. The default
// would add it to the table.
func TestConfigSchemaEvolutionApplies(t *testing.T) {
	bothCommands(t, func(t *testing.T, update func(dir, table string, rows int)) {
		dir := settingsProject(t, `defaults: { trigger: { every: 50ms } }
pipelines: [{ name: fixed, sql: fixed, schema_evolution: none }]
`, map[string]string{"fixed": copyOf("fixed")})
		land(t, dir, "1.json", `{"id":1}`)
		update(dir, "fixed", 1)
		land(t, dir, "2.json", `{"id":2,"extra":"x"}`)
		update(dir, "fixed", 2)
		if got := tableColumns(t, dir, "fixed"); slices.Contains(got, "extra") {
			t.Errorf("columns %v: schema_evolution none must not add extra", got)
		}
	})
}

// refresh_policy is what a changed definition does to the rows already
// there. The default would compute them again.
func TestConfigRefreshPolicyApplies(t *testing.T) {
	bothCommands(t, func(t *testing.T, update func(dir, table string, rows int)) {
		dir := settingsProject(t, `defaults: { trigger: { every: 50ms } }
pipelines: [{ name: kept, sql: kept, refresh_policy: new_data_only }]
`, map[string]string{"kept": copyOf("kept")})
		land(t, dir, "1.json", `{"id":1}`, `{"id":2}`)
		update(dir, "kept", 2)
		write(t, filepath.Join(dir, "kept", "kept.sql"), strings.Replace(copyOf("kept"), ";", " WHERE id > 2;", 1))
		land(t, dir, "2.json", `{"id":1}`, `{"id":3}`)
		update(dir, "kept", 3)
		if got := rowCount(t, dir, "kept"); got != 3 {
			t.Errorf("kept has %d rows, want 3: the two from before the change and the new one", got)
		}
	})
}

// history.retention is how long the event log keeps the events of an
// update: both commands delete older ones, and neither deletes one that a
// longer retention than the default covers. The update that the command runs
// is the newest one that ended, so no older one is kept in its place.
func TestConfigHistoryRetentionApplies(t *testing.T) {
	for setting, want := range map[string][]string{
		"":                               nil, // the default, 30 days
		"history: { retention: 7d }\n":   nil,
		"history: { retention: 365d }\n": {"old 1", "old 2"},
		"history: { retention: 0 }\n":    {"old 1", "old 2"},
	} {
		t.Run(setting, func(t *testing.T) {
			bothCommands(t, func(t *testing.T, update func(dir, table string, rows int)) {
				dir := settingsProject(t, setting+`defaults: { trigger: { every: 50ms } }
pipelines: [{ name: kept, sql: kept }]
`, map[string]string{"kept": copyOf("kept")})
				checkpoints := filepath.Join(dir, "_lake", "_checkpoints")
				old := time.Now().Add(-40 * 24 * time.Hour).UTC()
				stamp := old.Format(time.RFC3339Nano)
				for _, reason := range []string{"old 1", "old 2"} {
					file := filepath.Join(checkpoints, "kept", "events",
						old.Format("20060102T150405.000000000Z")+"-0000000"+reason[len(reason)-1:]+".jsonl")
					write(t, file, `{"time":"`+stamp+`","pipeline":"kept","type":"run_started","reason":"`+reason+`"}`+"\n"+
						`{"time":"`+stamp+`","pipeline":"kept","type":"run_completed"}`+"\n")
					if err := os.Chtimes(file, old, old); err != nil {
						t.Fatal(err)
					}
				}
				land(t, dir, "1.json", `{"id":1}`)
				update(dir, "kept", 1)
				events, err := engine.ReadEvents(t.Context(), checkpoints, "kept")
				if err != nil {
					t.Fatal(err)
				}
				var got []string
				for _, event := range events {
					if strings.HasPrefix(event.Reason, "old ") {
						got = append(got, event.Reason)
					}
				}
				if !slices.Equal(got, want) {
					t.Errorf("old updates kept = %v, want %v", got, want)
				}
			})
		})
	}
}

// parallelism reaches the plan that each command gives the engine, and
// --parallelism is over it.
func TestConfigParallelismApplies(t *testing.T) {
	dir := settingsProject(t, "defaults: { parallelism: 2 }\npipelines: [{ name: one, sql: one }, { name: two, sql: two, parallelism: 3 }]\n",
		map[string]string{"one": copyOf("one"), "two": copyOf("two")})
	for _, testCase := range []struct {
		flag int
		want []int
	}{{0, []int{2, 3}}, {5, []int{5, 5}}} {
		loaded, err := loadProjectConfig(dir, loadOptions{parallelism: testCase.flag})
		if err != nil {
			t.Fatal(err)
		}
		for index, pipeline := range loaded.pipelines {
			planned, err := pipeline.p.Plan()
			if err != nil {
				t.Fatal(err)
			}
			if planned.Parallelism != testCase.want[index] {
				t.Errorf("run --parallelism %d: %s has %d, want %d", testCase.flag, pipeline.name, planned.Parallelism, testCase.want[index])
			}
		}
	}
}

// parameters fill the {{name}} references of the SQL before it is parsed,
// for both commands, and a pipeline's own value wins over the defaults.
func TestConfigParametersApply(t *testing.T) {
	bothCommands(t, func(t *testing.T, update func(dir, table string, rows int)) {
		dir := settingsProject(t, `defaults:
  trigger: { every: 50ms }
  parameters: { folder: elsewhere, smallest: { type: int, default: 100 } }
pipelines: [{ name: picked, sql: picked, parameters: { folder: landing } }]
`, map[string]string{"picked": "-- reads {{folder}}, keeps ids over {{smallest}}\n" +
			"CREATE STREAMING TABLE picked AS SELECT * FROM STREAM read_files('{{ folder }}/', format => 'json') WHERE id > {{smallest}};\n"})
		land(t, dir, "1.json", `{"id":1}`, `{"id":200}`, `{"id":300}`)
		update(dir, "picked", 2)
		if got := rowCount(t, dir, "picked"); got != 2 {
			t.Errorf("picked has %d rows, want 2: the ids over 100 from landing/", got)
		}
	})
}

// --param sets a parameter for one `stream run`, over stream.yaml; a
// reference to a parameter nobody set is an error that names its place.
func TestRunParamFlag(t *testing.T) {
	dir := settingsProject(t, "pipelines: [{ name: picked, sql: picked, parameters: { smallest: { type: int, default: 100 } } }]\n",
		map[string]string{"picked": "CREATE STREAMING TABLE picked AS SELECT * FROM STREAM read_files('landing/', format => 'json') WHERE id > {{smallest}};\n"})
	land(t, dir, "1.json", `{"id":1}`, `{"id":200}`, `{"id":300}`)
	var stdout, stderr syncBuffer
	if code := Main(t.Context(), []string{"run", dir, "--once", "--param", "smallest=250"}, &stdout, &stderr); code != 0 {
		t.Fatalf("run exited %d\n%s", code, &stderr)
	}
	if got := rowCount(t, dir, "picked"); got != 1 {
		t.Errorf("picked has %d rows, want 1: --param smallest=250 keeps only 300", got)
	}

	missing := settingsProject(t, "pipelines: [{ name: lost, sql: lost }]\n",
		map[string]string{"lost": "CREATE STREAMING TABLE lost AS\nSELECT * FROM STREAM read_files('landing/', format => 'json') WHERE id > {{ nowhere }};\n"})
	var problems syncBuffer
	if code := Main(t.Context(), []string{"run", missing, "--once"}, &stdout, &problems); code == 0 ||
		!strings.Contains(problems.String(), "lost/lost.sql:2:") || !strings.Contains(problems.String(), "{{nowhere}} is not set") {
		t.Errorf("run with an unset parameter exited %d, stderr:\n%s", code, &problems)
	}
}

// compute names a pool that fills the parallelism of its pipelines that
// set none; --compute moves every pipeline of a run to another pool, and
// serve shows each pipeline's pool.
func TestConfigComputeApplies(t *testing.T) {
	dir := settingsProject(t, `compute:
  small: { parallelism: 2 }
  large: { parallelism: 6, max_concurrent_updates: 1 }
defaults: { trigger: { every: 50ms }, compute: small }
pipelines: [{ name: one, sql: one }, { name: two, sql: two, compute: large }, { name: three, sql: three, compute: large, parallelism: 3 }]
`, map[string]string{"one": copyOf("one"), "two": copyOf("two"), "three": copyOf("three")})
	large := "large"
	for _, testCase := range []struct {
		overrides config.Overrides
		want      []int
	}{{config.Overrides{}, []int{2, 6, 3}}, {config.Overrides{Compute: &large}, []int{6, 6, 3}}} {
		loaded, err := loadProjectConfig(dir, loadOptions{overrides: testCase.overrides})
		if err != nil {
			t.Fatal(err)
		}
		for index, pipeline := range loaded.pipelines {
			planned, err := pipeline.p.Plan()
			if err != nil {
				t.Fatal(err)
			}
			if planned.Parallelism != testCase.want[index] {
				t.Errorf("%+v: %s has parallelism %d, want %d", testCase.overrides, pipeline.name, planned.Parallelism, testCase.want[index])
			}
		}
	}
	land(t, dir, "1.json", `{"id":1}`)
	serveUntil(t, dir, "its compute pool", func(snapshot observe.Pipeline) bool {
		return snapshot.Compute == "large" && snapshot.LastUpdate != nil
	}, "two")
}

// timeout bounds an update of run and serve; retries and priority are
// the service's: run tries nothing again, and has no pool to wait in.
func TestConfigPolicyApplies(t *testing.T) {
	dir := settingsProject(t, `defaults: { trigger: { every: 50ms }, timeout: 1ms, retries: { count: 0 } }
pipelines: [{ name: bounded, sql: bounded, priority: 3 }]
`, map[string]string{"bounded": copyOf("bounded")})
	land(t, dir, "1.json", `{"id":1}`)
	var stdout, stderr bytes.Buffer
	if code := Main(t.Context(), []string{"run", dir, "--once"}, &stdout, &stderr); code == 0 ||
		!strings.Contains(stderr.String(), "longer than its timeout of 1ms") {
		t.Fatalf("run: exit %d, want the timeout\n%s\n%s", code, stdout.String(), stderr.String())
	}
	serveUntil(t, dir, "a timed-out update and no retry", func(snapshot observe.Pipeline) bool {
		return snapshot.LastUpdate != nil && snapshot.LastUpdate.ErrorKind == "timeout" && snapshot.RetriesStopped != "" &&
			snapshot.Priority == 3
	}, "bounded")
}

// run_as limits what a pipeline reads in run and serve: the identity's
// secrets and storage. Neither writes the secret's value to a file.
func TestConfigRunAsApplies(t *testing.T) {
	const value = "run-as-secret-5821"
	t.Setenv("STREAM_SECRET_RUN_KEY", value)
	query := "CREATE STREAMING TABLE guarded AS SELECT id FROM STREAM read_files('landing/', format => 'json') WHERE '{{secret:run_key}}' <> 'x';\n"
	project := func(runAs string) string {
		return `defaults: { trigger: { every: 50ms } }
identities:
  reader: { secrets: [run_key], storage: [landing] }
  no_secret: { storage: [landing] }
  no_storage: { secrets: ["run_*"] }
pipelines: [{ name: guarded, sql: guarded, run_as: ` + runAs + ` }, { name: broken, sql: broken, run_as: reader }]
`
	}
	// broken fails with the secret's value in the engine's error, which
	// the event log must not keep.
	broken := "CREATE STREAMING TABLE broken AS SELECT id FROM STREAM read_files('landing/', format => 'json') WHERE id > {{secret:run_key}};\n"
	dir := settingsProject(t, project("reader"), map[string]string{"guarded": query, "broken": broken})
	land(t, dir, "1.json", `{"id":1}`)
	var stdout, stderr bytes.Buffer
	code := Main(t.Context(), []string{"run", dir, "--once"}, &stdout, &stderr)
	if code == 0 || rowCount(t, dir, "guarded") != 1 || !strings.Contains(stdout.String()+stderr.String(), "<secret:run_key>") {
		t.Fatalf("run as reader: exit %d, %d rows\n%s\n%s", code, rowCount(t, dir, "guarded"), stdout.String(), stderr.String())
	}
	serveUntil(t, dir, "an update as reader", func(snapshot observe.Pipeline) bool {
		return snapshot.RunAs == "reader" && snapshot.LastUpdate != nil && snapshot.LastUpdate.RunAs == "reader"
	}, "guarded")
	masked := 0
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err == nil && bytes.Contains(data, []byte(value)) {
			t.Errorf("%s holds the secret's value", path)
		}
		if strings.Contains(filepath.ToSlash(path), "/events/") && bytes.Contains(data, []byte("secret:run_key")) {
			masked++
		}
		return err
	})
	if err != nil || masked == 0 {
		t.Fatalf("no event file holds the masked error (%v)", err)
	}

	for runAs, want := range map[string]string{
		"no_secret":  "runs as identity no_secret",
		"no_storage": "the identity may not use this storage location",
	} {
		write(t, filepath.Join(dir, "stream.yaml"), "log: { level: error }\n"+project(runAs))
		land(t, dir, runAs+".json", `{"id":2}`)
		stdout.Reset()
		stderr.Reset()
		code := Main(t.Context(), []string{"run", dir, "--once"}, &stdout, &stderr)
		if code == 0 || !strings.Contains(stdout.String()+stderr.String(), want) {
			t.Errorf("run as %s: exit %d, want %q\n%s\n%s", runAs, code, want, stdout.String(), stderr.String())
		}
		if strings.Contains(stdout.String()+stderr.String(), value) {
			t.Errorf("run as %s printed the secret's value", runAs)
		}
	}
}

// freshness is watched by the service. `stream run` has no service to watch
// with, and `stream validate` checks the declaration.
func TestServeAppliesTheConfigFreshness(t *testing.T) {
	dir := settingsProject(t, `defaults: { trigger: { every: 50ms } }
pipelines: [{ name: watched, sql: watched, freshness: { error_after: 7m } }]
`, map[string]string{"watched": copyOf("watched")})
	land(t, dir, "1.json", `{"id":1}`)
	serveUntil(t, dir, "the declared bound", func(snapshot observe.Pipeline) bool {
		return len(snapshot.Freshness) == 1 && snapshot.Freshness[0].ErrorAfterSeconds == 420
	}, "watched")
}

// A new setting has to be applied by `stream run` and `stream serve`, or
// said to belong to one of them. This fails when config.Settings gets a
// field that this file does not cover yet.
func TestEverySettingIsCovered(t *testing.T) {
	covered := []string{
		"Trigger",         // serve only: TestServe; run has --once and --continuous
		"Parallelism",     // TestConfigParallelismApplies, sqlproject.TestFromConfigDefaults
		"RefreshPolicy",   // TestConfigRefreshPolicyApplies
		"SchemaEvolution", // TestConfigSchemaEvolutionApplies
		"Ingestion",       // TestConfigIngestionApplies
		"Expectations",    // TestConfigOnViolationApplies
		"Budget",          // TestRunEnforcesTheConfigBudget, TestServeEnforcesTheConfigBudget
		"Freshness",       // serve only: TestServeAppliesTheConfigFreshness
		"Lineage",         // TestRunTakesCaptureFromTheConfig, server.TestLineageCaptureFromConfig
		"Compute",         // TestConfigComputeApplies
		"Parameters",      // TestConfigParametersApply, TestRunParamFlag
		"ParameterTypes",  // TestConfigParametersApply (an int), TestRunParamFlag
		"Timeout",         // TestConfigPolicyApplies
		"Retries",         // serve only: TestConfigPolicyApplies; run runs one update
		"Priority",        // serve only: TestConfigPolicyApplies; run has no pools to wait in
		"RunAs",           // TestConfigRunAsApplies
	}
	for _, field := range reflect.VisibleFields(reflect.TypeFor[config.Settings]()) {
		if !slices.Contains(covered, field.Name) {
			t.Errorf("config.Settings.%s: no test shows that run and serve apply it", field.Name)
		}
	}
}

// Each pair of lines fills one 18-byte piece. The damaged middle piece
// loses both its rows. Record skipping would keep five, file skipping two.
func TestConfigIngestionApplies(t *testing.T) {
	bothCommands(t, func(t *testing.T, update func(dir, table string, rows int)) {
		dir := settingsProject(t, `defaults:
  trigger: { every: 50ms }
  ingestion: { mode: permissive, skip_mode: file, chunk_retries: 3, memory_bound: 18 }
pipelines:
  - name: events
    sql: events
    ingestion: { skip_mode: segment, chunk_retries: 0, schema_policy: growOnce }
`, map[string]string{"events": copyOf("events")})
		land(t, dir, "1.json", `{"id":1}`, `{"id":2}`, `{"id":?}`, `{"id":4}`, `{"id":5}`, `{"id":6}`)
		loaded, err := loadProjectConfig(dir, loadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		planned, err := loaded.pipelines[0].p.Plan()
		if err != nil {
			t.Fatal(err)
		}
		description := plan.Format(planned.Tables[0].Query)
		for _, want := range []string{"chunkretries => '0'", "schemapolicy => 'grow once'"} {
			if !strings.Contains(description, want) {
				t.Errorf("%s missing from %s", want, description)
			}
		}
		update(dir, "events", 4)
		if got := rowCount(t, dir, "events"); got != 4 {
			t.Errorf("events has %d rows, want four from the undamaged pieces", got)
		}
	})
}

func TestValidateShowsBudgetAndLineage(t *testing.T) {
	dir := settingsProject(t, `pipelines:
  - name: shop
    sql: shop
    budget:
      rows_per_epoch: { limit: 2, action: pause }
    lineage: { capture: true }
`, map[string]string{"shop": copyOf("orders")})
	land(t, dir, "input.json", `{"id":1}`)
	report, code, stderr := runValidate(t, dir)
	if code != 0 || len(report.Pipelines) != 1 {
		t.Fatalf("validate: %d, %s, %+v", code, stderr, report)
	}
	pipeline := report.Pipelines[0]
	if pipeline.Capture == nil || !*pipeline.Capture || len(pipeline.Budget) != 1 || pipeline.Budget[0].Value != 2 || pipeline.Budget[0].Action != "pause" {
		t.Fatalf("pipeline guarantees: %+v", pipeline)
	}
	output := runCLI(t, "validate", dir)
	if !strings.Contains(output, "rows_per_epoch 2") || !strings.Contains(output, "pause when passed") || !strings.Contains(output, "file lineage capture  true") {
		t.Fatalf("validate missing guarantees:\n%s", output)
	}
}
