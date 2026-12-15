package cli

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/lineage"
)

// `stream lineage TABLE --version N` names the contract the version was
// written under, as text and as JSON, after the contract has changed.
func TestLineageVersionShowsItsContract(t *testing.T) {
	root := contractProject(t, soundContract)
	t.Chdir(root)
	runCLI(t, "run", root, "--once")
	edited := strings.Replace(soundContract, "VERSION '1.2'", "VERSION '1.3'", 1)
	edited = strings.Replace(edited, "KEYS (order_id),\n  ON", "ON", 1) // no declared key any more
	edited = strings.Replace(edited, " KEYS (order_id)\n)", "\n)", 1)   // nor a consumer that needs it
	write(t, filepath.Join(root, "shop", "pipeline.sql"),
		strings.ReplaceAll(edited, "__LANDING__", filepath.ToSlash(filepath.Join(root, "landing"))))
	write(t, filepath.Join(root, "landing", "day2.json"), `{"order_id":3,"amount":7,"customer":"c"}`+"\n")
	runCLI(t, "run", root, "--once")

	for version, want := range map[string]string{"1": "1.2", "2": "1.3"} {
		text := runCLI(t, "lineage", root, "orders", "--version", version)
		if !strings.Contains(text, "  contract "+want+" (") {
			t.Errorf("version %s does not show contract %s:\n%s", version, want, text)
		}
		var versions []lineage.Version
		out := runCLI(t, "lineage", root, "orders", "--version", version, "--json")
		if err := json.Unmarshal([]byte(out), &versions); err != nil {
			t.Fatalf("decode: %v\n%s", err, out)
		}
		if len(versions) != 1 || versions[0].Contract == nil || versions[0].Contract.Version != want ||
			versions[0].Contract.ContractFingerprint == "" {
			t.Errorf("version %s as JSON, want contract %s:\n%s", version, want, out)
		}
	}
}

// lineage.capture in stream.yaml turns capture on for `stream run` with no
// flag, and --lineage does not turn it on for a pipeline that says no.
func TestRunTakesCaptureFromTheConfig(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"one", "two"} {
		write(t, filepath.Join(dir, name, name+".sql"),
			"CREATE STREAMING TABLE "+name+" AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	}
	write(t, filepath.Join(dir, "landing", "1.json"), `{"id":1}`+"\n")
	write(t, filepath.Join(dir, "stream.yaml"), `pipelines:
  - { name: one, sql: one, lineage: { capture: true } }
  - { name: two, sql: two, lineage: { capture: false } }
`)
	t.Chdir(dir)
	runCLI(t, "run", dir, "--once")
	if got := versionFiles(t, dir, "one", 1); len(got) != 1 {
		t.Errorf("one recorded %v, want its file", got)
	}
	write(t, filepath.Join(dir, "landing", "2.json"), `{"id":2}`+"\n")
	runCLI(t, "run", dir, "--once", "--lineage")
	for _, version := range []int64{1, 2} {
		if got := versionFiles(t, dir, "two", version); len(got) != 0 {
			t.Errorf("version %d of two recorded %v, want nothing", version, got)
		}
	}
}

// `stream serve --lineage` records what each epoch reads, like
// `stream run --lineage`.
func TestServeLineage(t *testing.T) {
	t.Chdir(t.TempDir()) // serve changes into the project; restore afterwards
	dir := serveProject(t, `log: { level: error }
defaults: { trigger: { every: 50ms } }
`)
	if err := os.WriteFile(filepath.Join(dir, "landing", "1.json"), []byte(`{"page":"a"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stdout, stderr := &syncBuffer{}, &syncBuffer{}
	code := make(chan int, 1)
	go func() {
		code <- Main(ctx, []string{"serve", dir, "--addr", "127.0.0.1:0", "--lineage"}, stdout, stderr)
	}()
	address := regexp.MustCompile(`dashboard\s+(http://127\.0\.0\.1:\d+/)`)
	var version lineage.Version
	waitUntil(t, "version 1 of views over the API", 20*time.Second, func() bool {
		select {
		case exit := <-code:
			t.Fatalf("serve exited with %d\n%s\n%s", exit, stdout, stderr)
		default:
		}
		found := address.FindStringSubmatch(stdout.String())
		if found == nil {
			return false
		}
		response, err := http.Get(found[1] + "api/lineage/ingest/views/versions/1")
		if err != nil {
			return false
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		return err == nil && response.StatusCode == http.StatusOK && json.Unmarshal(body, &version) == nil
	})
	if files := version.Files(); len(files) != 1 || len(files[0].Files) != 1 {
		t.Errorf("version 1 read %+v, want the one file", files)
	}
	cancel()
	select {
	case exit := <-code:
		if exit != 0 {
			t.Errorf("serve exited with %d\n%s", exit, stderr)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop")
	}
}
