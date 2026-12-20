package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Against a running server: history lists the saved versions with who
// saved them and why, diff --from --to compares two, and rollback saves an
// old one again.
func TestSettingsHistoryAgainstServer(t *testing.T) {
	isolateServerEnv(t)
	dir := settingsProject(t, settingsCommandYAML+"server: { auth_token: settings-test-token }\n", map[string]string{"shop": settingsCommandSQL})
	land(t, dir, "1.json", `{"id":1,"amount":5}`, `{"id":2,"amount":50}`)
	base := startServe(t, dir, "shop")
	remote := []string{"--server", base, "--token", "settings-test-token"}
	settings := func(args ...string) (int, string, string) {
		t.Helper()
		for attempt := 0; ; attempt++ {
			code, out, errText := runCommand(t, append(append([]string{"settings"}, args...), remote...)...)
			if code != 1 || !strings.Contains(errText, "pipeline busy") || attempt == 200 {
				return code, out, errText
			}
			time.Sleep(25 * time.Millisecond)
		}
	}

	if code, out, errText := settings("history", "shop"); code != 0 || !strings.Contains(out, "no saved versions") {
		t.Fatalf("history with nothing saved: exit %d\n%s%s", code, out, errText)
	}
	if code, out, errText := settings("set", "shop", "--trigger", "every", "--every", "1h", "--reason", "quiet nights"); code != 0 ||
		!regexp.MustCompile(`history version\s+1`).MatchString(out) {
		t.Fatalf("set --reason: exit %d\n%s%s", code, out, errText)
	}
	waitIdle(t, base, "shop")
	if code, out, errText := settings("set", "shop", "--param", "min_amount=100"); code != 0 {
		t.Fatalf("set: exit %d\n%s%s", code, out, errText)
	}
	waitIdle(t, base, "shop")

	code, out, errText := settings("history", "shop")
	if code != 0 || !strings.Contains(out, "2 saved versions, version 2 in effect") ||
		!regexp.MustCompile(`2 \*\s+\S+ \S+\s+default\s+set`).MatchString(out) ||
		!regexp.MustCompile(`1\s+\S+ \S+\s+default\s+set\s+\w+\s+quiet nights`).MatchString(out) {
		t.Fatalf("history: exit %d\n%s%s", code, out, errText)
	}
	code, out, _ = settings("history", "shop", "--json")
	var history historyAnswer
	if code != 0 || json.Unmarshal([]byte(out), &history) != nil || len(history.Versions) != 2 || history.Versions[1].Reason != "quiet nights" {
		t.Fatalf("history --json: exit %d\n%s", code, out)
	}

	code, out, errText = settings("diff", "shop", "--from", "1", "--to", "2", "--exit-code")
	if code != 1 || !strings.Contains(out, "version 1 to version 2") || !regexp.MustCompile(`parameters.min_amount\s+10\s+100`).MatchString(out) ||
		!regexp.MustCompile(`(?s)Saved.*parameters.min_amount\s+-\s+100`).MatchString(out) {
		t.Fatalf("diff --from --to: exit %d\n%s%s", code, out, errText)
	}
	if code, out, _ := settings("diff", "shop", "--from", "0", "--to", "1"); code != 0 || !strings.Contains(out, "stream.yaml to version 1") ||
		!regexp.MustCompile(`trigger.every\s+50ms\s+1h`).MatchString(out) {
		t.Fatalf("diff from stream.yaml: exit %d\n%s", code, out)
	}

	if code, out, errText := settings("rollback", "shop", "--version", "1", "--dry-run"); code != 0 || !strings.Contains(out, "dry run of rollback") ||
		!regexp.MustCompile(`orders\s+recompute`).MatchString(out) {
		t.Fatalf("rollback --dry-run: exit %d\n%s%s", code, out, errText)
	}
	if code, out, errText := settings("rollback", "shop", "--version", "1", "--reason", "too strict"); code != 0 ||
		!regexp.MustCompile(`history version\s+3`).MatchString(out) {
		t.Fatalf("rollback: exit %d\n%s%s", code, out, errText)
	}
	waitIdle(t, base, "shop")
	if code, out, _ := settings("history", "shop"); code != 0 || !regexp.MustCompile(`3 \*\s+\S+ \S+\s+default\s+rollback to 1\s+\w+\s+too strict`).MatchString(out) {
		t.Fatalf("history after the rollback: exit %d\n%s", code, out)
	}

	if code, _, errText := runCommand(t, "settings", "history", "shop"); code != 2 || !strings.Contains(errText, "needs a running server") {
		t.Errorf("history without a server: exit %d\n%s", code, errText)
	}
	if code, _, errText := runCommand(t, "settings", "diff", "shop", "--from", "1"); code != 2 || !strings.Contains(errText, "diff --from --to needs a running server") {
		t.Errorf("diff --from without a server: exit %d\n%s", code, errText)
	}
	if code, _, errText := runCommand(t, "settings", "rollback", "shop", "--server", base); code != 2 || !strings.Contains(errText, "rollback needs --version") {
		t.Errorf("rollback without --version: exit %d\n%s", code, errText)
	}
	if code, _, errText := runCommand(t, "settings", "show", "shop", "--reason", "x"); code != 2 || !strings.Contains(errText, "only set, reset and rollback take --reason") {
		t.Errorf("show --reason: exit %d\n%s", code, errText)
	}
}

// set, reset and rollback send the version they read in If-Match, and say
// what to do when the server refuses it.
func TestSettingsSendIfMatch(t *testing.T) {
	isolateServerEnv(t)
	var matches []string
	fake := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if request.Method == http.MethodGet {
			writer.Write([]byte(`{"pipeline":"shop","saved":{},"file":{},"effective":{},"parameters":[],"missing":[],"version":"3d00beacd9760b66"}`))
			return
		}
		matches = append(matches, request.Method+" "+request.URL.Path+" "+request.Header.Get("If-Match")+" "+request.URL.Query().Get("reason"))
		writer.WriteHeader(http.StatusPreconditionFailed)
		writer.Write([]byte(`{"error":"the settings changed since this page read them (version 5b4a1b612a4fd10a); load them again, then make the change","version":"5b4a1b612a4fd10a"}`))
	}))
	defer fake.Close()
	for _, args := range [][]string{
		{"settings", "set", "shop", "--compute", "large", "--reason", "more cores"},
		{"settings", "reset", "shop"},
		{"settings", "rollback", "shop", "--version", "2"},
	} {
		code, _, errText := runCommand(t, append(args, "--server", fake.URL)...)
		if code != 1 || !strings.Contains(errText, "412") || !strings.Contains(errText, "run it again") {
			t.Errorf("%v: exit %d\n%s", args, code, errText)
		}
	}
	want := []string{
		`PUT /api/pipelines/shop/settings "3d00beacd9760b66" more cores`,
		`DELETE /api/pipelines/shop/settings "3d00beacd9760b66" `,
		`POST /api/pipelines/shop/settings/rollback "3d00beacd9760b66" `,
	}
	if strings.Join(matches, "\n") != strings.Join(want, "\n") {
		t.Errorf("requests:\n%s\nwant:\n%s", strings.Join(matches, "\n"), strings.Join(want, "\n"))
	}
}
