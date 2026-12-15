package cli

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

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
