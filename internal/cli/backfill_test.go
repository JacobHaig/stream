package cli

import (
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const backfillCommandYAML = `server: { auth_token: settings-test-token }
pipelines:
  - name: shop
    sql: shop
    trigger: { every: 50ms }
    parameters: { day: { type: date, default: 2026-12-19 } }
`

const backfillCommandSQL = "CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('landing/{{day}}/', format => 'json');\n"

// `stream backfill` against a running server: a dry run, a backfill that
// waits to the end, the list and one backfill.
func TestBackfillCommand(t *testing.T) {
	isolateServerEnv(t)
	dir := settingsProject(t, backfillCommandYAML, map[string]string{"shop": backfillCommandSQL})
	for day, row := range map[string]string{"2026-12-19": `{"id":1}`, "2026-12-01": `{"id":2}`, "2026-12-02": `{"id":3}`} {
		write(t, filepath.Join(dir, "landing", day, "1.json"), row+"\n")
	}
	base := startServe(t, dir, "shop")
	remote := []string{"--server", strings.TrimPrefix(base, "http://"), "--token", "settings-test-token"}
	backfill := func(args ...string) (int, string, string) {
		t.Helper()
		return runCommand(t, append(append([]string{"backfill"}, args...), remote...)...)
	}

	if code, _, errText := backfill("start", "shop"); code != 2 || !strings.Contains(errText, "--param") {
		t.Fatalf("start without --param: exit %d\n%s", code, errText)
	}
	// The server runs no target, so a command for target prod stops.
	if code, _, errText := backfill("list", "shop", "--target", "prod"); code != 1 || !strings.Contains(errText, "the server runs no target") {
		t.Fatalf("list --target prod: exit %d\n%s", code, errText)
	}
	code, out, errText := backfill("start", "shop", "--param", "day", "--from", "2026-12-01", "--to", "2026-12-02", "--dry-run")
	if code != 0 || !strings.Contains(out, "dry run: nothing started") || !regexp.MustCompile(`orders\s+new_data`).MatchString(out) ||
		!strings.Contains(out, "as orders_files__backfill_") {
		t.Fatalf("dry run: exit %d\n%s%s", code, out, errText)
	}
	code, out, errText = backfill("start", "shop", "--param", "day", "--values", "2026-12-19")
	if code != 1 || !strings.Contains(out, "refused") || !strings.Contains(errText, "409") {
		t.Fatalf("a refused value: exit %d\n%s%s", code, out, errText)
	}
	code, out, errText = backfill("start", "shop", "--param", "day", "--from", "2026-12-01", "--to", "2026-12-02", "--reason", "late files", "--wait")
	if code != 0 || !strings.Contains(out, "backfill 1 of shop over day: completed, 2 of 2 values completed") ||
		!regexp.MustCompile(`2026-12-01\s+completed\s+\d+\s+1\s`).MatchString(out) {
		t.Fatalf("start --wait: exit %d\n%s%s", code, out, errText)
	}
	code, out, errText = backfill("list", "shop")
	if code != 0 || !regexp.MustCompile(`1\s+day\s+completed\s+2 of 2`).MatchString(out) || !strings.Contains(out, "late files") {
		t.Fatalf("list: exit %d\n%s%s", code, out, errText)
	}
	if code, _, errText := backfill("cancel", "shop", "1"); code != 1 || !strings.Contains(errText, "not running") {
		t.Fatalf("cancel of an ended backfill: exit %d\n%s", code, errText)
	}
	if got := rowCount(t, dir, "orders"); got != 3 {
		t.Fatalf("orders has %d rows, want 3", got)
	}
}
