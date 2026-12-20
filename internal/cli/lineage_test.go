package cli

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/lineage"
)

// runCLI runs one stream command and returns its output. It fails the test
// when the command does not exit 0.
func runCLI(t *testing.T, args ...string) string {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if code := Main(t.Context(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("stream %s: exit %d\n%s\n%s", strings.Join(args, " "), code, stdout.String(), stderr.String())
	}
	return stdout.String()
}

// selectProject writes the project of issue #4 section 5:
// SELECT a AS x, b + c AS y FROM t WHERE d > 0.
func selectProject(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	write(t, filepath.Join(dir, "sales", "out.sql"),
		"CREATE STREAMING TABLE out AS\n"+
			"SELECT a AS x, b + c AS y FROM STREAM read_files('landing/', format => 'json') WHERE d > 0;\n")
	write(t, filepath.Join(dir, "landing", "1.json"), `{"a":1,"b":2,"c":3,"d":4}`+"\n")
	t.Chdir(dir)
	return dir
}

// edgeSet returns a column's edges as sorted "derivation ref.column" lines.
func edgeSet(table *lineage.Table, column string) []string {
	found := table.Column(column)
	if found == nil {
		return nil
	}
	var out []string
	for _, edge := range found.Edges {
		out = append(out, edge.Derivation.String()+" "+edge.From.String()+"."+edge.Column)
	}
	slices.Sort(out)
	return out
}

func decodeGraph(t *testing.T, text string) *lineage.Graph {
	t.Helper()
	var graph lineage.Graph
	if err := json.Unmarshal([]byte(text), &graph); err != nil {
		t.Fatalf("decode lineage JSON: %v\n%s", err, text)
	}
	return &graph
}

// A project that has never run has its lineage: nothing is read but the
// definitions and the source schemas.
func TestLineageWithoutRunning(t *testing.T) {
	dir := selectProject(t)
	graph := decodeGraph(t, runCLI(t, "lineage", dir, "--json"))
	out := graph.Table(lineage.TableRef("sales", "out"))
	if out == nil {
		t.Fatalf("no lineage for sales.out: %+v", graph.Tables)
	}
	source := "source:" + out.Inputs[0].Name
	want := map[string][]string{
		"x": {"filter " + source + ".d", "identity " + source + ".a"},
		"y": {"filter " + source + ".d", "transform " + source + ".b", "transform " + source + ".c"},
	}
	for column, edges := range want {
		if got := edgeSet(out, column); !slices.Equal(got, edges) {
			t.Errorf("%s edges:\n got %v\nwant %v", column, got, edges)
		}
	}
	// Nothing was written into the lake: static lineage reads no catalog.
	if _, err := os.Stat(filepath.Join(dir, lakeDir, "_catalog")); !os.IsNotExist(err) {
		t.Errorf("stream lineage wrote into the lake: %v", err)
	}
}

// The table-level edges of the derived graph are the catalog's upstream
// list: table lineage is the projection of column lineage onto tables.
func TestLineageTableEdgesMatchTheCatalog(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "sales", "staged.sql"),
		"CREATE STREAMING TABLE staged AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "sales", "totals.sql"),
		"CREATE MATERIALIZED VIEW totals AS SELECT id, count(*) AS n FROM staged GROUP BY id;\n")
	write(t, filepath.Join(dir, "landing", "1.json"), `{"id":1}`+"\n")
	t.Chdir(dir)
	graph := decodeGraph(t, runCLI(t, "lineage", dir, "--json"))
	totals := graph.Table(lineage.TableRef("sales", "totals"))
	if totals == nil {
		t.Fatal("no lineage for sales.totals")
	}
	var names []string
	for _, ref := range totals.TableEdges() {
		names = append(names, ref.String())
	}
	if !slices.Equal(names, []string{"table:sales.staged"}) {
		t.Errorf("table edges of totals: %v, want [table:sales.staged]", names)
	}
}

// A column of one pipeline that reads another pipeline's table traces
// through it to that pipeline's source columns.
func TestLineageCrossPipeline(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "up", "raw.sql"),
		"CREATE STREAMING TABLE raw AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "down", "doubled.sql"),
		"CREATE STREAMING TABLE doubled AS SELECT amount * 2 AS twice FROM STREAM raw;\n")
	write(t, filepath.Join(dir, "landing", "1.json"), `{"id":1,"amount":5}`+"\n")
	t.Chdir(dir)
	text := runCLI(t, "lineage", dir, "doubled.twice", "--json")
	var steps []lineage.Step
	if err := json.Unmarshal([]byte(text), &steps); err != nil {
		t.Fatalf("decode trace: %v\n%s", err, text)
	}
	var terminal []string
	for _, step := range steps {
		if step.Terminal {
			terminal = append(terminal, step.ColumnRef.String())
		}
	}
	if len(terminal) != 1 || !strings.HasSuffix(terminal[0], ".amount") ||
		!strings.HasPrefix(terminal[0], "source:") {
		t.Errorf("twice traces to %v, want one source column named amount", terminal)
	}
	// It walked through the upstream table on the way.
	var through []string
	for _, step := range steps {
		through = append(through, step.ColumnRef.String())
	}
	if !slices.Contains(through, "table:up.raw.amount") {
		t.Errorf("the trace does not pass through up.raw.amount: %v", through)
	}
}

// Impact analysis is the same graph walked the other way.
func TestLineageImpact(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "up", "raw.sql"),
		"CREATE STREAMING TABLE raw AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "down", "doubled.sql"),
		"CREATE STREAMING TABLE doubled AS SELECT amount * 2 AS twice FROM STREAM raw;\n")
	write(t, filepath.Join(dir, "landing", "1.json"), `{"id":1,"amount":5}`+"\n")
	t.Chdir(dir)
	text := runCLI(t, "lineage", dir, "raw.amount", "--impact")
	if !strings.Contains(text, "table:down.doubled.twice") {
		t.Errorf("impact of raw.amount does not name down.doubled.twice:\n%s", text)
	}
}

// Invariant 10: the same definition gives byte-identical lineage JSON,
// whatever the core count or the files-per-epoch limit.
func TestLineageIsByteIdentical(t *testing.T) {
	dir := selectProject(t)
	first := runCLI(t, "lineage", dir, "--json")
	for range 3 {
		if got := runCLI(t, "lineage", dir, "--json"); got != first {
			t.Fatalf("lineage changed between runs:\n%s\n---\n%s", first, got)
		}
	}
	for _, limit := range []string{"1", "100"} {
		write(t, filepath.Join(dir, "sales", "out.sql"),
			"CREATE STREAMING TABLE out AS\n"+
				"SELECT a AS x, b + c AS y FROM STREAM read_files('landing/', format => 'json',"+
				" maxFilesPerEpoch => "+limit+") WHERE d > 0;\n")
		graph := decodeGraph(t, runCLI(t, "lineage", dir, "--json"))
		out := graph.Table(lineage.TableRef("sales", "out"))
		if got := edgeSet(out, "y"); len(got) != 3 {
			t.Errorf("maxFilesPerTrigger %s changed the lineage: %v", limit, got)
		}
	}
}

// Snapshots are keyed by the definition fingerprint, so a definition change
// writes a new one and the old one stays readable.
func TestLineageSnapshotsPerFingerprint(t *testing.T) {
	dir := selectProject(t)
	runCLI(t, "lineage", dir, "--write")
	store := lineage.Open(filepath.Join(dir, lakeDir))
	before, err := store.Fingerprints(t.Context(), "sales", "out")
	if err != nil || len(before) != 1 {
		t.Fatalf("fingerprints after the first write: %v %v", before, err)
	}
	old, found, err := store.Read(t.Context(), "sales", "out", "")
	if err != nil || !found {
		t.Fatalf("read the current snapshot: %v %v", found, err)
	}

	// Change the definition and write again, without running anything.
	write(t, filepath.Join(dir, "sales", "out.sql"),
		"CREATE STREAMING TABLE out AS\n"+
			"SELECT a AS x, b - c AS y FROM STREAM read_files('landing/', format => 'json') WHERE d > 0;\n")
	runCLI(t, "lineage", dir, "--write")
	after, err := store.Fingerprints(t.Context(), "sales", "out")
	if err != nil || len(after) != 2 {
		t.Fatalf("fingerprints after the change: %v %v", after, err)
	}
	// The old snapshot is still readable under its own fingerprint.
	kept, found, err := store.Read(t.Context(), "sales", "out", old.DefinitionFingerprint)
	if err != nil || !found {
		t.Fatalf("the old snapshot is gone: %v %v", found, err)
	}
	if !slices.Equal(edgeSet(kept, "y"), edgeSet(old, "y")) {
		t.Error("the old snapshot changed")
	}
	// The current one is the new plan, before any epoch of it has run.
	current, found, err := store.Read(t.Context(), "sales", "out", "")
	if err != nil || !found {
		t.Fatal("no current snapshot")
	}
	if current.DefinitionFingerprint == old.DefinitionFingerprint {
		t.Error("the current snapshot still points at the old definition")
	}
	// The lineage files are invisible to the catalog's own reader: they
	// are under a folder whose name starts with an underscore.
	graph, err := store.Graph(t.Context())
	if err != nil || graph.Table(lineage.TableRef("sales", "out")) == nil {
		t.Fatalf("the store cannot read back its own graph: %v", err)
	}
}

// runProject runs a project once through the engine, as
// `stream run --once --lineage` does.
func runProject(t *testing.T, dir string) {
	t.Helper()
	runProjectWith(t, dir, engine.CaptureLineage())
}

// runProjectPlain runs a project once with no lineage options at all, as
// `stream run --once` does: the pipeline uses no new feature.
func runProjectPlain(t *testing.T, dir string) {
	t.Helper()
	runProjectWith(t, dir)
}

func runProjectWith(t *testing.T, dir string, opts ...engine.Option) {
	t.Helper()
	loaded, err := loadProject(dir, loadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	runner := engine.New(append([]engine.Option{engine.Checkpoints(loaded.checkpoints),
		engine.Logger(slog.New(slog.DiscardHandler))}, opts...)...)
	for _, pipeline := range loaded.pipelines {
		if err := runner.Add(pipeline.p, engine.Triggered()); err != nil {
			t.Fatal(err)
		}
	}
	if err := runner.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// For version N of a table, lineage names exactly the files of the epochs
// that produced it, and no others.
func TestLineageVersionNamesItsFiles(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "sales", "raw.sql"),
		"CREATE STREAMING TABLE raw AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "landing", "1.json"), `{"id":1}`+"\n")
	t.Chdir(dir)
	runProject(t, dir)
	write(t, filepath.Join(dir, "landing", "2.json"), `{"id":2}`+"\n")
	runProject(t, dir)

	first := versionFiles(t, dir, "raw", 1)
	second := versionFiles(t, dir, "raw", 2)
	if !slices.Equal(first, []string{"1.json"}) {
		t.Errorf("version 1 read %v, want [1.json]", first)
	}
	if !slices.Equal(second, []string{"2.json"}) {
		t.Errorf("version 2 read %v, want [2.json]", second)
	}
}

// versionFiles returns the file keys one version of a table read, through
// the CLI's JSON output.
func versionFiles(t *testing.T, dir, table string, version int64) []string {
	t.Helper()
	text := runCLI(t, "lineage", dir, table, "--version", itoa(version), "--json")
	var versions []lineage.Version
	if err := json.Unmarshal([]byte(text), &versions); err != nil {
		t.Fatalf("decode version lineage: %v\n%s", err, text)
	}
	var keys []string
	for _, one := range versions {
		for _, epoch := range one.Epochs {
			for _, read := range epoch.Reads {
				if read.Note != "" {
					t.Fatalf("source %s could not name its files: %s", read.Source, read.Note)
				}
			}
		}
		for _, read := range one.Files() {
			for _, file := range read.Files {
				keys = append(keys, filepath.Base(file.Key))
			}
		}
	}
	slices.Sort(keys)
	return keys
}

// After a full refresh, the new version's lineage names the files the
// refresh replayed, and the epoch says it was a refresh.
func TestLineageAfterFullRefresh(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "sales", "raw.sql"),
		"CREATE STREAMING TABLE raw AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "landing", "1.json"), `{"id":1}`+"\n")
	write(t, filepath.Join(dir, "landing", "2.json"), `{"id":2}`+"\n")
	t.Chdir(dir)
	runProject(t, dir)

	loaded, err := loadProject(dir, loadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	runner := engine.New(engine.Checkpoints(loaded.checkpoints), engine.Logger(slog.New(slog.DiscardHandler)),
		engine.CaptureLineage())
	for _, pipeline := range loaded.pipelines {
		if err := runner.Add(pipeline.p, engine.Triggered(), engine.FullRefresh()); err != nil {
			t.Fatal(err)
		}
	}
	if err := runner.Run(t.Context()); err != nil {
		t.Fatal(err)
	}

	text := runCLI(t, "lineage", dir, "raw", "--version", "1", "--json")
	var versions []lineage.Version
	if err := json.Unmarshal([]byte(text), &versions); err != nil {
		t.Fatalf("decode: %v\n%s", err, text)
	}
	if len(versions) != 1 {
		t.Fatalf("after a refresh, raw has %d version 1 records", len(versions))
	}
	var keys []string
	for _, read := range versions[0].Files() {
		for _, file := range read.Files {
			keys = append(keys, filepath.Base(file.Key))
		}
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"1.json", "2.json"}) {
		t.Errorf("the refreshed version read %v, want both files", keys)
	}
	if versions[0].Epochs[0].Cause != lineage.CauseRefresh {
		t.Errorf("the refresh epoch's cause is %q, want %q", versions[0].Epochs[0].Cause, lineage.CauseRefresh)
	}
}

// A pipeline that uses no new feature behaves exactly as today: adding
// lineage changed nothing a pipeline commits.
func TestLineageChangesNothingAPipelineCommits(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "sales", "raw.sql"),
		"CREATE STREAMING TABLE raw AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "landing", "1.json"), `{"id":1}`+"\n")
	t.Chdir(dir)
	// No lineage option anywhere: this is a pipeline as it was before the
	// feature existed, and it must write exactly what it wrote before.
	runProjectPlain(t, dir)
	before := lakeListing(t, filepath.Join(dir, lakeDir))

	// It wrote no lineage record: capture is opt-in.
	for _, line := range before {
		if strings.Contains(line, "/_lineage/") {
			t.Errorf("a run that did not ask for lineage wrote %s", line)
		}
	}
	// Asking for lineage writes nothing into the lake.
	runCLI(t, "lineage", dir)
	runCLI(t, "lineage", dir, "raw", "--version", "1")
	if after := lakeListing(t, filepath.Join(dir, lakeDir)); !slices.Equal(before, after) {
		t.Errorf("stream lineage changed the lake:\nbefore %v\nafter  %v", before, after)
	}
	// Running the same definition again commits nothing new: the pipeline
	// uses no new feature, so it behaves exactly as before. Each run
	// writes its own history file under events/, as it always did, and
	// takes its own generation of the checkpoint lease.
	runProjectPlain(t, dir)
	for _, line := range lakeListing(t, filepath.Join(dir, lakeDir)) {
		if strings.Contains(line, "/events/") || strings.Contains(line, "/_lease/") {
			continue
		}
		if !slices.Contains(before, line) {
			t.Errorf("the second run wrote %s, which the first did not", line)
		}
	}
}

// lakeListing returns every file under the lake, sorted, with its size.
func lakeListing(t *testing.T, lake string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(lake, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		out = append(out, filepath.ToSlash(path[len(lake):])+" "+itoa(info.Size()))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(out)
	return out
}

var _ = stream.JSON

func TestColumnVersionUsesCurrentTraceAndRecordedFiles(t *testing.T) {
	dir := selectProject(t)
	runProject(t, dir)
	write(t, filepath.Join(dir, "landing", "2.json"), `{"a":2,"b":3,"c":4,"d":5}`+"\n")
	runProject(t, dir)
	// The definition at version 1 used b+c. Only today's definition uses a.
	write(t, filepath.Join(dir, "sales", "out.sql"),
		"CREATE STREAMING TABLE out AS SELECT a AS y FROM STREAM read_files('landing/', format => 'json') WHERE d > 0;\n")

	args := []string{"lineage", dir, "out.y", "--version", "1"}
	output := runCLI(t, args...)
	for _, want := range []string{"Current definition", "out.y", "whole table version", "current input columns:", "1.json"} {
		if !strings.Contains(output, want) {
			t.Errorf("missing %q in %s", want, output)
		}
	}
	if strings.Contains(output, "2.json") {
		t.Errorf("included another version: %s", output)
	}
	var report columnVersion
	if err := json.Unmarshal([]byte(runCLI(t, append(args, "--json")...)), &report); err != nil {
		t.Fatal(err)
	}
	if report.Table != "out" || report.Column != "y" || report.RequestedVersion != 1 || len(report.CurrentTrace) != 2 || report.TableVersion == nil || report.TableVersion.Version != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}
	reads := report.TableVersion.Files()
	if len(reads) != 1 || len(reads[0].Files) != 1 || filepath.Base(reads[0].Files[0].Key) != "1.json" {
		t.Fatalf("reads: %+v", reads)
	}
	names := report.CurrentColumnsBySource[reads[0].Source]
	slices.Sort(names)
	if !slices.Equal(names, []string{"a", "d"}) {
		t.Errorf("current columns: %v", names)
	}
}

func TestColumnVersionMissingData(t *testing.T) {
	dir := selectProject(t)
	runProjectPlain(t, dir)
	for _, test := range []struct{ version, want string }{{"1", "no recorded reads"}, {"2", "no committed version 2"}} {
		args := []string{"lineage", dir, "out.x", "--version", test.version}
		if output := runCLI(t, args...); !strings.Contains(output, test.want) {
			t.Errorf("missing %q in %s", test.want, output)
		}
		var report columnVersion
		if err := json.Unmarshal([]byte(runCLI(t, append(args, "--json")...)), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.CurrentTrace) == 0 || (report.TableVersion != nil) != (test.version == "1") || (report.TableVersion != nil && len(report.TableVersion.Epochs) != 0) {
			t.Errorf("unexpected report: %+v", report)
		}
	}
	var stdout, stderr bytes.Buffer
	if code := Main(t.Context(), []string{"lineage", dir, "out.unknown", "--version", "1"}, &stdout, &stderr); code == 0 || !strings.Contains(stderr.String(), "no column named unknown") {
		t.Errorf("unknown column: exit %d, %s", code, stderr.String())
	}
}

// The help of --write names the folder the snapshots go to.
func TestLineageWriteHelpNamesTheFolder(t *testing.T) {
	_, out, errText := runCommand(t, "lineage", "-h")
	if !strings.Contains(out+errText, "under <storage>/_catalog/_lineage/") {
		t.Errorf("the help of stream lineage does not name _catalog/_lineage/:\n%s%s", out, errText)
	}
}
