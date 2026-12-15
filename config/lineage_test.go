package config

import (
	"strings"
	"testing"
)

const lineageExample = `defaults:
  lineage: { capture: true }
pipelines:
  - name: inherits
    sql: a
  - name: opts_out
    sql: b
    lineage: { capture: false }
  - name: empty
    sql: c
    lineage:
      capture:
`

// A pipeline inherits lineage.capture from the defaults, and its own value
// replaces it, also when that value is false. A file that does not mention
// it leaves it to the engine.
func TestLineageCapture(t *testing.T) {
	parsed := mustParse(t, lineageExample, env())
	for name, want := range map[string]Lineage{
		"inherits": {Capture: true, Set: true},
		"opts_out": {Capture: false, Set: true},
		"empty":    {Capture: true, Set: true},
	} {
		if got := parsed.Pipeline(name).Lineage; got != want {
			t.Errorf("%s: lineage %+v, want %+v", name, got, want)
		}
	}
	bare := mustParse(t, "pipelines: [{ name: a, sql: a }]\n", env())
	if got := bare.Pipeline("a").Lineage; got != (Lineage{}) {
		t.Errorf("a file with no lineage key gave %+v, want nothing set", got)
	}
	if text := string(bare.YAML()); strings.Contains(text, "lineage") {
		t.Errorf("a config with no lineage setting writes one:\n%s", text)
	}
}
