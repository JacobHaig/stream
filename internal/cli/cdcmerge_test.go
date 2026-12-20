package cli

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/table"
)

// mergeQueries keeps one row per player from a feed of events, with a
// merge rule per column (ADR-0037). bonus is a parameter, so render shows
// it bound inside a rule.
const mergeQueries = `CREATE OR REFRESH STREAMING TABLE players;
CREATE FLOW players_cdc AS AUTO CDC INTO players
FROM STREAM read_files('landing/', format => 'json')
KEYS (id)
APPLY AS DELETE WHEN op = 'delete'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, score)
ON UPDATE SET
  joined = target.joined,
  best = GREATEST(target.best, source.score + {{bonus}}),
  email = COALESCE(source.email, target.email);
`

func mergeProject(t *testing.T, queries string) string {
	t.Helper()
	return settingsProject(t, "pipelines: [{ name: league, sql: league, parameters: { bonus: { type: int, default: 0 } } }]\n",
		map[string]string{"league": queries})
}

// tableLines returns the rows of a table as sorted text.
func tableLines(t *testing.T, dir, name string) []string {
	t.Helper()
	snapshot, err := table.Read(t.Context(), filepath.Join(dir, "_lake", name))
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, stored := range snapshot.Rows {
		lines = append(lines, stored.Row.String())
	}
	slices.Sort(lines)
	return lines
}

// validate and render show the rules, and run applies them in sequence
// order: a late event gives the row a full refresh gives.
func TestMergeRulesValidateRenderRun(t *testing.T) {
	dir := mergeProject(t, mergeQueries)
	land(t, dir, "1.json",
		`{"id":1,"seq":1,"joined":"jan","best":0,"score":10,"email":"a@x","op":"upsert"}`,
		`{"id":1,"seq":3,"joined":"mar","best":0,"score":7,"email":null,"op":"upsert"}`)

	out := runCLI(t, "validate", dir)
	for _, want := range []string{
		"ON UPDATE SET joined = target.joined, best = greatest(target.best, (source.score + 0)), email = coalesce(source.email, target.email)",
		"state     auto cdc KEYS (id) with merge rules: keeps every event of each key since its last delete (grows with every input row)",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("validate output lacks %q:\n%s", want, out)
		}
	}
	rendered := runCLI(t, "render", dir, "--param", "bonus=5")
	if want := "best = GREATEST(target.best, source.score + 5),"; !strings.Contains(rendered, want) {
		t.Errorf("render output lacks %q:\n%s", want, rendered)
	}

	runCLI(t, "run", dir, "--once")
	// The late event (seq 2) has the best score and an email.
	land(t, dir, "2.json", `{"id":1,"seq":2,"joined":"feb","best":0,"score":40,"email":"c@x","op":"upsert"}`)
	runCLI(t, "run", dir, "--once")
	incremental := tableLines(t, dir, "players")
	if want := []string{"(1, 3, jan, 40, c@x)"}; !slices.Equal(incremental, want) {
		t.Errorf("players = %v, want %v", incremental, want)
	}
	runCLI(t, "run", dir, "--once", "--full-refresh", "players")
	if refreshed := tableLines(t, dir, "players"); !slices.Equal(refreshed, incremental) {
		t.Errorf("after a full refresh players = %v, want %v as before", refreshed, incremental)
	}
}

// A rule that names an unknown column or does not type-check is an error
// at validate time, at its place in the file.
func TestMergeRuleErrorsAtValidate(t *testing.T) {
	for _, test := range []struct {
		rule string
		want string
	}{
		{"bset = target.best", "league/league.sql:9:3: table players: ON UPDATE SET: column bset does not exist"},
		{"best = source.email", "league/league.sql:9:10: table players: ON UPDATE SET best: the rule is STRING and the column is BIGINT; add a CAST"},
		{"best = best + 1", "league/league.sql:9:10: table players: ON UPDATE SET best: column best: say which row it is from"},
		{"id = source.id", "league/league.sql:9:3: table players: ON UPDATE SET id: id is a key column"},
	} {
		t.Run(test.rule, func(t *testing.T) {
			queries := strings.Replace(mergeQueries, "joined = target.joined,\n  best = GREATEST(target.best, source.score + {{bonus}}),\n  email = COALESCE(source.email, target.email)", test.rule, 1)
			dir := mergeProject(t, queries)
			land(t, dir, "1.json", `{"id":1,"seq":1,"joined":"jan","best":0,"score":10,"email":"a@x","op":"upsert"}`)
			code, out := runStream(t, "validate", dir)
			if code == 0 || !strings.Contains(out, test.want) {
				t.Errorf("validate exited %d, want an error %q:\n%s", code, test.want, out)
			}
		})
	}
}
