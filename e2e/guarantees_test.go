package e2e

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/table"
)

// This file breaks each guarantee that examples/guarantees declares, with
// the real stream binary, and checks what a user sees before, during and
// after the recovery. The five are the contract, the gate, the budget, the
// freshness bound and file lineage.

// shop is the pipeline of examples/guarantees.
const shop = "shop"

const (
	order101Again = `{"order_id":101,"amount":20}` + "\n"
	orderNoID     = `{"order_id":null,"amount":20}` + "\n"
	order104      = `{"order_id":104,"amount":35}` + "\n"
)

// firstOrders are the rows of examples/guarantees/landing/orders.jsonl that
// the table keeps. Order 102 is held in quarantine.
var firstOrders = lines("order_id=101 amount=120", "order_id=103 amount=80")

// guaranteesProject copies the example. Its budget of two rows pauses the
// pipeline after the first file, so a test of another guarantee raises it.
func guaranteesProject(t *testing.T, rowLimit string) project {
	t.Helper()
	root := project{dir: t.TempDir()}
	from := filepath.Join("..", "examples", "guarantees")
	for _, name := range []string{"sql", "landing"} {
		copyTree(t, filepath.Join(from, name), filepath.Join(root.dir, name))
	}
	must(t, os.Mkdir(filepath.Join(root.dir, "_incoming"), 0o755))
	copyFile(t, filepath.Join(from, "stream.yaml"), filepath.Join(root.dir, "stream.yaml"))
	root.edit(t, "stream.yaml", "limit: 2,", "limit: "+rowLimit+",")
	return root
}

// edit replaces text that must be in a project file exactly once.
func (root project) edit(t *testing.T, name, old, changed string) {
	t.Helper()
	path := filepath.Join(root.dir, filepath.FromSlash(name))
	data, err := os.ReadFile(path)
	must(t, err)
	if count := strings.Count(string(data), old); count != 1 {
		t.Fatalf("%s holds %q %d times, want once", name, old, count)
	}
	must(t, os.WriteFile(path, []byte(strings.Replace(string(data), old, changed, 1)), 0o644))
}

// stream runs the binary in the project folder and returns its exit status
// and everything it printed.
func (root project) stream(t *testing.T, args ...string) (int, string) {
	t.Helper()
	command := exec.CommandContext(t.Context(), streamBinary(t), args...)
	command.Dir = root.dir
	// A binary built with -race sleeps for a second when it exits.
	command.Env = append(os.Environ(), "GORACE=atexit_sleep_ms=0")
	output, err := command.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatalf("stream %s: %v", strings.Join(args, " "), err)
	}
	if bytes.Contains(output, []byte("DATA RACE")) {
		t.Errorf("stream %s reported a data race:\n%s", strings.Join(args, " "), output)
	}
	return command.ProcessState.ExitCode(), string(output)
}

// succeed runs the binary and fails the test unless it exits with 0.
func (root project) succeed(t *testing.T, args ...string) string {
	t.Helper()
	code, output := root.stream(t, args...)
	if code != 0 {
		t.Fatalf("stream %s: exit %d\n%s", strings.Join(args, " "), code, output)
	}
	return output
}

// refuse checks the exit code and the diagnostic from one failed run.
func (root project) refuse(t *testing.T, reason string, details ...string) {
	t.Helper()
	code, output := root.stream(t, "run", ".", "--once")
	if code != 1 || !strings.Contains(output, reason) {
		t.Fatalf("exit %d, want 1 and %q:\n%s", code, reason, output)
	}
	for _, detail := range details {
		if !strings.Contains(output, detail) {
			t.Errorf("missing %q in diagnostic:\n%s", detail, output)
		}
	}
}

// decode runs the binary and decodes the JSON it prints.
func (root project) decode(t *testing.T, result any, args ...string) {
	t.Helper()
	output := root.succeed(t, args...)
	if err := json.Unmarshal([]byte(output), result); err != nil {
		t.Fatalf("stream %s: %v\n%s", strings.Join(args, " "), err, output)
	}
}

// committed is what a reader can see of the pipeline: its committed epoch
// and the newest version of both tables.
type committed struct {
	epoch              uint64
	orders, quarantine int
}

func (root project) committed(t *testing.T) committed {
	t.Helper()
	checkpoint, err := engine.ReadCheckpoint(t.Context(), filepath.Join(root.lake(), "_checkpoints"), shop)
	must(t, err)
	seen := committed{epoch: checkpoint.Epoch}
	for name, versions := range map[string]*int{"orders": &seen.orders, "orders_quarantine": &seen.quarantine} {
		commits, err := table.Log(t.Context(), filepath.Join(root.lake(), name))
		must(t, err)
		*versions = len(commits)
	}
	return seen
}

// heldOrder is one record of `stream quarantine --json`.
type heldOrder struct {
	Epoch  uint64
	Weight int64
	Row    struct {
		Rules   string `json:"_rules"`
		File    string `json:"_source_file"`
		Offset  int64  `json:"_source_offset"`
		OrderID *int64 `json:"order_id"`
		Amount  int64  `json:"amount"`
	}
}

// held returns the quarantine history, and checks that every coordinate
// names the record it claims: the bytes of the landing file at that offset
// decode to the held row.
func (root project) held(t *testing.T) []heldOrder {
	t.Helper()
	var report struct{ Changes []heldOrder }
	root.decode(t, &report, "quarantine", ".", "orders", "--json")
	for _, change := range report.Changes {
		data, err := os.ReadFile(filepath.Join(root.dir, "landing", change.Row.File))
		must(t, err)
		if change.Row.Offset < 0 || change.Row.Offset >= int64(len(data)) {
			t.Fatalf("%s has no byte %d", change.Row.File, change.Row.Offset)
		}
		if change.Row.Offset > 0 && data[change.Row.Offset-1] != '\n' {
			t.Errorf("%s: offset %d is inside a record", change.Row.File, change.Row.Offset)
		}
		var record struct {
			OrderID *int64 `json:"order_id"`
			Amount  int64  `json:"amount"`
		}
		must(t, json.NewDecoder(bytes.NewReader(data[change.Row.Offset:])).Decode(&record))
		sameID := (record.OrderID == nil) == (change.Row.OrderID == nil) &&
			(record.OrderID == nil || *record.OrderID == *change.Row.OrderID)
		if !sameID || record.Amount != change.Row.Amount {
			t.Errorf("%s at %d holds %+v, the quarantine says %+v", change.Row.File, change.Row.Offset, record, change.Row)
		}
	}
	return report.Changes
}

// checkHeld compares the quarantine history with "file@offset rule +weight"
// lines.
func (root project) checkHeld(t *testing.T, want ...string) {
	t.Helper()
	var got []string
	for _, change := range root.held(t) {
		got = append(got, fmt.Sprintf("%s@%d %s %+d", change.Row.File, change.Row.Offset, change.Row.Rules, change.Weight))
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("quarantine history:\n got %v\nwant %v", got, want)
	}
}

// ordersVersion returns `stream lineage orders --version N`.
func (root project) ordersVersion(t *testing.T, number int) lineage.Version {
	t.Helper()
	var versions []lineage.Version
	root.decode(t, &versions, "lineage", ".", "orders", "--version", fmt.Sprint(number), "--json")
	if len(versions) != 1 || versions[0].Version != int64(number) {
		t.Fatalf("lineage of version %d: %+v", number, versions)
	}
	return versions[0]
}

// fileNames lists the files a version read, over all its epochs.
func fileNames(version lineage.Version) []string {
	var names []string
	for _, read := range version.Files() {
		for _, file := range read.Files {
			names = append(names, file.Key)
		}
	}
	return names
}

// Every declaration is checked by `stream validate`, with input waiting and
// before any of it is stored.
func TestGuaranteesAreCheckedBeforeData(t *testing.T) {
	root := guaranteesProject(t, "2")
	var report struct {
		Pipelines []struct {
			Budget []struct {
				Dimension, Action string
				Value             float64
			}
			Capture *bool `json:"lineage_capture"`
			Tables  []struct {
				Gates    []string
				Contract *struct {
					Version     string
					OnViolation string `json:"on_violation"`
				}
				Freshness *struct {
					ErrorAfter string `json:"error_after"`
				}
			}
		}
	}
	root.decode(t, &report, "validate", ".", "--json")
	if len(report.Pipelines) != 1 || len(report.Pipelines[0].Tables) != 1 {
		t.Fatalf("expected one pipeline and one table: %+v", report)
	}
	declared := report.Pipelines[0]
	orders := declared.Tables[0]
	if len(declared.Budget) != 1 || declared.Budget[0].Dimension != "rows_per_epoch" ||
		declared.Budget[0].Value != 2 || declared.Budget[0].Action != "pause" {
		t.Errorf("budget: %+v", declared.Budget)
	}
	if declared.Capture == nil || !*declared.Capture {
		t.Errorf("lineage capture: %v", declared.Capture)
	}
	if len(orders.Gates) != 1 || !strings.Contains(orders.Gates[0], "unique(order_id)") {
		t.Errorf("gates: %v", orders.Gates)
	}
	if orders.Contract == nil || orders.Contract.Version != "1.0" || orders.Contract.OnViolation != "fail" {
		t.Errorf("contract: %+v", orders.Contract)
	}
	if orders.Freshness == nil || orders.Freshness.ErrorAfter != "2s" {
		t.Errorf("freshness: %+v", orders.Freshness)
	}

	for _, test := range []struct{ name, file, old, changed, want string }{
		{"contract", "sql/orders.sql", "amount BIGINT NOT NULL", "price BIGINT NOT NULL", "price"},
		{"gate", "sql/orders.sql", "unique(order_id)", "unique(missing)", "missing"},
		{"budget", "stream.yaml", "action: pause", "action: explode", "explode"},
		{"freshness", "stream.yaml", "every: 500ms", "every: 1h", "freshness error_after 2s cannot be met"},
		{"lineage", "stream.yaml", "capture: true", "capture: sometimes", "capture"},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := guaranteesProject(t, "2")
			root.edit(t, test.file, test.old, test.changed)
			code, output := root.stream(t, "validate", ".")
			if code != 1 || !strings.Contains(output, test.want) {
				t.Errorf("exit %d, want 1 and %q:\n%s", code, test.want, output)
			}
			if _, err := os.Stat(root.lake()); err == nil {
				if stored := regularFiles(t, root.lake()); len(stored) != 0 {
					t.Errorf("validate stored %v", stored)
				}
			}
		})
	}
}

// A contract and a gate refuse a whole epoch. The good row beside the bad
// one, the row a rule would hold and every version stay as they were, and
// the pipeline stays stopped until someone acts. Correcting the file in
// place is not enough, because the refused epoch still names the file as it
// was. A full refresh starts over from the corrected file.
func TestGuaranteesRefuseAnEpoch(t *testing.T) {
	for _, test := range []struct{ name, bad, reason string }{
		{"contract", orderNoID, `column "order_id": the value is NULL and the column is declared NOT NULL`},
		{"gate", order101Again, "gate one_per_order failed at level error: unique(order_id), measured 1 (first duplicate key (101))"},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := guaranteesProject(t, "100")
			orders := filepath.Join(root.lake(), "orders")
			root.succeed(t, "run", ".", "--once")
			before := root.committed(t)
			if before != (committed{epoch: 1, orders: 1, quarantine: 1}) {
				t.Fatalf("first run: %+v", before)
			}

			const held = `{"order_id":105,"amount":-1}` + "\n"
			root.drop(t, "second.jsonl", order104+held+test.bad)
			// Input that arrives later does not get past the refused epoch.
			root.refuse(t, test.reason)
			root.drop(t, "third.jsonl", `{"order_id":106,"amount":60}`+"\n")
			root.refuse(t, test.reason)
			if after := root.committed(t); after != before {
				t.Errorf("a refused epoch changed %+v to %+v", before, after)
			}
			checkRows(t, "orders", orders, firstOrders)
			root.checkHeld(t, "orders.jsonl@30 positive_amount +1")

			recovery := []string{
				"attempt 3 failed, retrying", "original file", "preserve the full input history",
				"full refresh", "--full-refresh TABLE", "remaining files only",
			}
			must(t, os.Remove(filepath.Join(root.dir, "landing", "second.jsonl")))
			root.refuse(t, "planned file second.jsonl is missing", recovery...)
			if after := root.committed(t); after != before {
				t.Errorf("a missing file changed %+v to %+v", before, after)
			}
			root.drop(t, "second.jsonl", order104+held)
			root.refuse(t, "second.jsonl changed after it was planned", recovery...)
			if after := root.committed(t); after != before {
				t.Errorf("a changed file changed %+v to %+v", before, after)
			}

			root.succeed(t, "run", ".", "--once", "--full-refresh", "orders")
			checkRows(t, "orders", orders, append(lines("order_id=104 amount=35", "order_id=106 amount=60"), firstOrders...))
			root.checkHeld(t, "orders.jsonl@30 positive_amount +1", "second.jsonl@29 positive_amount +1")
			// The refresh starts a new history, read from all three files.
			version := root.ordersVersion(t, 1)
			if len(version.Epochs) != 1 || version.Epochs[0].Cause != lineage.CauseRefresh {
				t.Errorf("expected one refresh epoch: %+v", version.Epochs)
			}
			if got, want := fileNames(version), []string{"orders.jsonl", "second.jsonl", "third.jsonl"}; !slices.Equal(got, want) {
				t.Errorf("version 1 read %v, want %v", got, want)
			}
		})
	}
}

// A file read in pieces is still one epoch. The last record of this one is a
// second order 1000, pieces after the first, and the gate refuses them all.
// The corrected file then commits as one version, and a record near its end
// is held at its place in the whole file, not in its piece.
func TestGuaranteesRefuseAFileReadInPieces(t *testing.T) {
	root := guaranteesProject(t, "100000")
	root.edit(t, "sql/orders.sql", "format => 'json'", "format => 'json', memoryBound => '4KiB'")
	must(t, os.Remove(filepath.Join(root.dir, "landing", "orders.jsonl")))
	var large strings.Builder
	heldAt := 0
	for number := range 600 {
		amount := 10
		if number == 590 {
			amount, heldAt = -1, large.Len()
		}
		fmt.Fprintf(&large, "{\"order_id\":%d,\"amount\":%d}\n", 1000+number, amount)
	}
	root.drop(t, "large.jsonl", large.String()+`{"order_id":1000,"amount":10}`+"\n")
	root.refuse(t, "gate one_per_order failed at level error: unique(order_id), measured 1 (first duplicate key (1000))")
	if after := root.committed(t); after != (committed{}) {
		t.Errorf("a refused file left %+v", after)
	}

	root.drop(t, "large.jsonl", large.String())
	root.succeed(t, "run", ".", "--once", "--full-refresh", "orders")
	if after := root.committed(t); after.orders != 1 || after.quarantine != 1 {
		t.Errorf("one file made %+v, want one version of each table", after)
	}
	commits, err := table.Log(t.Context(), filepath.Join(root.lake(), "orders"))
	must(t, err)
	if len(commits[0].Adds) < 2 || commits[0].RowsAdded != 599 {
		t.Errorf("version 1 added %d rows in %d data files, want 599 in several", commits[0].RowsAdded, len(commits[0].Adds))
	}
	root.checkHeld(t, fmt.Sprintf("large.jsonl@%d positive_amount +1", heldAt))
}

// The other way out of a refused contract keeps the stored history: declare
// that a violation goes to quarantine. The same input then commits, and the
// record that stopped the pipeline is held with its place in the file.
func TestGuaranteesRefusedRowCanBeQuarantined(t *testing.T) {
	root := guaranteesProject(t, "100")
	root.succeed(t, "run", ".", "--once")
	root.drop(t, "second.jsonl", order104+orderNoID)
	root.refuse(t, "declared NOT NULL")
	root.edit(t, "sql/orders.sql", "ON VIOLATION FAIL\n", "ON VIOLATION QUARANTINE\n")
	root.succeed(t, "run", ".", "--once")
	checkRows(t, "orders", filepath.Join(root.lake(), "orders"), append(lines("order_id=104 amount=35"), firstOrders...))
	root.checkHeld(t, "orders.jsonl@30 positive_amount +1", "second.jsonl@29 contract.order_id +1")
	if after := root.committed(t); after.orders != 2 || after.quarantine != 2 {
		t.Errorf("expected the history to continue at version 2: %+v", after)
	}
}

// The budget pauses the pipeline after the epoch that passed it has
// committed whole. While it is paused the freshness bound goes on being
// checked, so the waiting file is reported. Both outlast a restart, and
// resuming clears both without losing or repeating a row.
func TestServeGuaranteesBudgetAndFreshness(t *testing.T) {
	root := guaranteesProject(t, "2")
	orders := filepath.Join(root.lake(), "orders")
	server := startServe(t, root, "")
	detail := func() (found observe.PipelineDetail, err error) {
		return found, server.tryGet("/api/pipelines/"+shop, &found)
	}
	// held waits until the budget holds the pipeline and the freshness of
	// orders is at level.
	held := func(level string) observe.PipelineDetail {
		t.Helper()
		var found observe.PipelineDetail
		server.waitFor(t, 30*time.Second, "a budget pause with freshness "+level, func() (bool, string) {
			var err error
			if found, err = detail(); err != nil {
				return false, err.Error()
			}
			return found.Paused && found.Budget != nil && found.Budget.Held && found.CurrentUpdate == nil &&
				len(found.Freshness) == 1 && found.Freshness[0].Level == level, jsonSummary(found)
		})
		return found
	}
	checkPause := func(found observe.PipelineDetail) {
		t.Helper()
		limit := found.Budget.Limits[0]
		if found.Budget.HeldBy != "rows_per_epoch" || limit.Used != 3 || limit.Limit != 2 || limit.Action != "pause" || limit.Estimated {
			t.Errorf("budget: %+v", found.Budget)
		}
		// One epoch over the limit, and all of it is stored: two rows in
		// the table and the third in quarantine.
		if after := root.committed(t); after != (committed{epoch: 1, orders: 1, quarantine: 1}) {
			t.Errorf("paused at %+v", after)
		}
		checkRows(t, "orders", orders, firstOrders)
	}
	checkPause(held("ok"))

	root.drop(t, "second.jsonl", order104)
	late := held("breach")
	checkPause(late)
	if status := late.Freshness[0]; status.Table != "orders" || status.AgeSeconds < 2 || status.ErrorAfterSeconds != 2 || status.Cause == "" {
		t.Errorf("breach: %+v", status)
	}
	if late.LastUpdate == nil || late.LastUpdate.State != "completed" {
		t.Errorf("a freshness breach must not fail an update: %+v", late.LastUpdate)
	}
	server.waitFor(t, 10*time.Second, "the breach in the log", func() (bool, string) {
		output := server.out.String()
		return strings.Contains(output, "freshness_breach"), output
	})

	server.stopClean(t)
	server = startServe(t, root, "")
	checkPause(held("breach"))

	code, body, _, err := server.request(http.MethodPost, "/api/pipelines/"+shop+"/resume", "")
	must(t, err)
	if code/100 != 2 {
		t.Fatalf("resume: %d %s", code, body)
	}
	server.waitFor(t, 30*time.Second, "the waiting file and a fresh table", func() (bool, string) {
		found, err := detail()
		if err != nil {
			return false, err.Error()
		}
		return !found.Paused && !found.Budget.Held && found.Freshness[0].Level == "ok" &&
			root.committed(t).orders == 2, jsonSummary(found)
	})
	server.stopClean(t)
	checkRows(t, "orders", orders, append(lines("order_id=104 amount=35"), firstOrders...))
	if got := fileNames(root.ordersVersion(t, 2)); !slices.Equal(got, []string{"second.jsonl"}) {
		t.Errorf("version 2 read %v, want second.jsonl alone", got)
	}
}

// jsonSummary prints the parts of a pipeline that the budget test waits on.
func jsonSummary(found observe.PipelineDetail) string {
	text, err := json.Marshal(map[string]any{"paused": found.Paused, "budget": found.Budget,
		"freshness": found.Freshness, "current": found.CurrentUpdate, "last": found.LastUpdate})
	if err != nil {
		return err.Error()
	}
	return string(text)
}

// A lineage record that cannot be written does not stop the data: the epoch
// commits and its version says that nothing was recorded. Once the cause is
// gone, later versions have their files and the old one stays without. A
// pipeline that turns capture off leaves the same gap.
func TestGuaranteesLineageGapIsPermanent(t *testing.T) {
	for _, test := range []struct {
		name         string
		damage, mend func(t *testing.T, root project)
	}{
		{"write fails", func(t *testing.T, root project) {
			// A file where the folder of records should be.
			must(t, os.MkdirAll(filepath.Join(root.lake(), "orders"), 0o755))
			must(t, os.WriteFile(filepath.Join(root.lake(), "orders", "_lineage"), nil, 0o644))
		}, func(t *testing.T, root project) {
			must(t, os.Remove(filepath.Join(root.lake(), "orders", "_lineage")))
		}},
		{"capture off", func(t *testing.T, root project) {
			root.edit(t, "stream.yaml", "capture: true", "capture: false")
		}, func(t *testing.T, root project) {
			root.edit(t, "stream.yaml", "capture: false", "capture: true")
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := guaranteesProject(t, "100")
			test.damage(t, root)
			root.succeed(t, "run", ".", "--once")
			checkRows(t, "orders", filepath.Join(root.lake(), "orders"), firstOrders)
			test.mend(t, root)
			root.drop(t, "second.jsonl", order104)
			root.succeed(t, "run", ".", "--once")

			if gap := root.ordersVersion(t, 1); len(gap.Epochs) != 0 {
				t.Errorf("version 1 claims reads that were never recorded: %+v", gap.Epochs)
			}
			if output := root.succeed(t, "lineage", ".", "orders.amount", "--version", "1"); !strings.Contains(output, "no recorded reads for this version") {
				t.Errorf("the gap is not reported:\n%s", output)
			}
			if got := fileNames(root.ordersVersion(t, 2)); !slices.Equal(got, []string{"second.jsonl"}) {
				t.Errorf("version 2 read %v, want second.jsonl alone", got)
			}
		})
	}
}

// columnReport is `stream lineage TABLE.COLUMN --version N --json`.
type columnReport struct {
	CurrentTrace           []lineage.Step      `json:"current_trace"`
	CurrentColumnsBySource map[string][]string `json:"current_columns_by_source"`
	TableVersion           *lineage.Version    `json:"table_version"`
}

// sourceColumns lists the source columns a trace ends in, sorted.
func sourceColumns(steps []lineage.Step) []string {
	var names []string
	for _, step := range steps {
		if step.Terminal && !slices.Contains(names, step.Column) {
			names = append(names, step.Column)
		}
	}
	slices.Sort(names)
	return names
}

// A column report mixes two times and two scopes, and each part must say
// which it is. The trace follows today's SQL whichever version is asked
// for. The files are those of the whole version, including one that gave
// the table no row. The quarantine is the only place that ties one row to
// one file. The column definition of an old version is readable only from
// the snapshot of its fingerprint, when one was written.
func TestGuaranteesLineageOldVersionsAndCurrentSQL(t *testing.T) {
	root := guaranteesProject(t, "100")
	orders := filepath.Join(root.lake(), "orders")
	// Every record of held.jsonl is held, so no row of orders is from it.
	root.drop(t, "held.jsonl", `{"order_id":107,"amount":-7}`+"\n")
	root.succeed(t, "run", ".", "--once")
	first := root.ordersVersion(t, 1)
	checkRows(t, "orders", orders, firstOrders)
	if got, want := fileNames(first), []string{"held.jsonl", "orders.jsonl"}; !slices.Equal(got, want) {
		t.Errorf("version 1 read %v, want %v", got, want)
	}
	heldRows := lines("orders.jsonl@30 positive_amount +1", "held.jsonl@0 positive_amount +1")
	root.checkHeld(t, heldRows...)

	// `stream run` writes no snapshot. This command does, as serve does.
	store := lineage.Open(root.lake())
	if _, found, err := store.Read(t.Context(), shop, "orders", first.DefinitionFingerprint); err != nil || found {
		t.Fatalf("a snapshot before one was asked for: found %v, %v", found, err)
	}
	root.succeed(t, "lineage", ".", "--write")

	// A column report at either version, before and after the edit.
	report := func(number int) columnReport {
		t.Helper()
		var found columnReport
		root.decode(t, &found, "lineage", ".", "orders.amount", "--version", fmt.Sprint(number), "--json")
		return found
	}
	if got := sourceColumns(report(1).CurrentTrace); !slices.Equal(got, []string{"amount"}) {
		t.Errorf("orders.amount comes from %v, want amount", got)
	}
	root.edit(t, "sql/orders.sql", "SELECT order_id, amount FROM", "SELECT order_id, amount + order_id AS amount FROM")
	root.edit(t, "sql/orders.sql", "EXPECT (amount > 0)", "EXPECT (amount > order_id)")
	root.succeed(t, "run", ".", "--once")
	checkRows(t, "orders", orders, lines("order_id=101 amount=221", "order_id=103 amount=183"))

	second := root.ordersVersion(t, 2)
	if second.DefinitionFingerprint == first.DefinitionFingerprint {
		t.Error("the edit left the fingerprint as it was")
	}
	if len(second.Epochs) != 1 || second.Epochs[0].Cause != lineage.CauseRecompute {
		t.Errorf("expected one recompute epoch: %+v", second.Epochs)
	}
	for number, version := range map[int]lineage.Version{1: first, 2: second} {
		found := report(number)
		if got, want := sourceColumns(found.CurrentTrace), []string{"amount", "order_id"}; !slices.Equal(got, want) {
			t.Errorf("version %d: the current trace ends in %v, want %v", number, got, want)
		}
		if found.TableVersion == nil || found.TableVersion.DefinitionFingerprint != version.DefinitionFingerprint ||
			!slices.Equal(fileNames(*found.TableVersion), []string{"held.jsonl", "orders.jsonl"}) {
			t.Errorf("version %d: %+v", number, found.TableVersion)
		}
	}
	output := root.succeed(t, "lineage", ".", "orders.amount", "--version", "1")
	for _, want := range []string{"Current definition", "Recorded reads for the whole table version"} {
		if !strings.Contains(output, want) {
			t.Errorf("missing %q:\n%s", want, output)
		}
	}

	// The definition of version 1 is the snapshot under its fingerprint.
	// Version 2 has none yet, and nothing offers today's in its place.
	old, found, err := store.Read(t.Context(), shop, "orders", first.DefinitionFingerprint)
	must(t, err)
	if !found {
		t.Fatal("the snapshot of version 1 is gone")
	}
	graph := &lineage.Graph{}
	graph.Add(*old)
	if got := sourceColumns(graph.Trace(lineage.TableRef(shop, "orders"), "amount")); !slices.Equal(got, []string{"amount"}) {
		t.Errorf("version 1 computed amount from %v, want amount", got)
	}
	if _, found, err := store.Read(t.Context(), shop, "orders", second.DefinitionFingerprint); err != nil || found {
		t.Errorf("a snapshot of version 2: found %v, %v", found, err)
	}
}
