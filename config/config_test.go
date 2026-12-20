package config

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/plan"
)

var update = flag.Bool("update", false, "rewrite the golden files in testdata")

// env returns a lookup function over a fixed environment.
func env(kv ...string) func(string) (string, bool) {
	m := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func mustParse(t *testing.T, src string, lookup func(string) (string, bool)) *Config {
	t.Helper()
	c, err := parse([]byte(src), "stream.yaml", lookup, "")
	if err != nil {
		t.Fatalf("parse:\n%s\nerror: %v", src, err)
	}
	return c
}

// The example of plan §2.1.
const planExample = `# stream.yaml
name: shop
storage: s3://lake/shop            # or ./data for local
checkpoints: s3://lake/_checkpoints

pipelines:
  - name: ingest
    sql: pipelines/ingest           # every *.sql in the folder
    trigger: { every: 30s }         # check sources every 30 seconds
  - name: analytics
    sql: pipelines/analytics
    trigger: { every: 1m }

server:
  address: 127.0.0.1:8080           # localhost by default
  dashboard: true
  metrics: true                     # Prometheus at /metrics
`

func TestPlanExample(t *testing.T) {
	c := mustParse(t, planExample, env())
	def := defaultSettings()
	ingest := def
	ingest.Trigger = Trigger{Kind: TriggerEvery, Every: 30 * time.Second}
	analytics := def
	analytics.Trigger = Trigger{Kind: TriggerEvery, Every: time.Minute}
	want := &Config{
		Name:        "shop",
		Storage:     "s3://lake/shop",
		Checkpoints: "s3://lake/_checkpoints",
		Server:      Server{Address: "127.0.0.1:8080", Dashboard: true, Metrics: true, ShutdownGrace: DefaultShutdownGrace},
		History:     History{MaxUpdates: DefaultMaxUpdates, Retention: DefaultRetention, SettingsVersions: DefaultSettingsVersions},
		Log:         Log{Level: "info", Format: "text"},
		Freshness:   FreshnessService{Check: DefaultFreshCheck},
		Defaults:    def,
		Pipelines: []*Pipeline{
			{Name: "ingest", SQL: []string{"pipelines/ingest"}, Line: 7, Settings: ingest},
			{Name: "analytics", SQL: []string{"pipelines/analytics"}, Line: 10, Settings: analytics},
		},
		SavedSettings: SavedSettingsAllow,
	}
	if !reflect.DeepEqual(c, want) {
		t.Errorf("got\n%s\nwant\n%s", dump(c), dump(want))
	}
}

func dump(c *Config) string {
	b, _ := json.MarshalIndent(c, "", "  ")
	return string(b)
}

// TestRoundTrip checks that YAML writes what Parse reads back.
// A token copied from the YAML output ("<redacted>") is an error, not a
// token that nobody knows.
func TestTokenPlaceholder(t *testing.T) {
	c := mustParse(t, "server: { auth_token: s3cret }\n", env())
	out := c.YAML()
	if !strings.Contains(string(out), "<redacted>") || strings.Contains(string(out), "s3cret") {
		t.Fatalf("YAML shows the token:\n%s", out)
	}
	if _, err := parse(out, "out.yaml", env(), ""); err == nil || !strings.Contains(err.Error(), "placeholder") {
		t.Errorf("reparse = %v, want a placeholder error", err)
	}
	for _, s := range []string{"<redacted>", "<token>", "REDACTED", "[Redacted]", "****", " <x> "} {
		if !placeholder(s) {
			t.Errorf("placeholder(%q) = false", s)
		}
	}
	for _, s := range []string{"", "s3cret", "<a", "a>", "*a*", "redacted-token"} {
		if placeholder(s) {
			t.Errorf("placeholder(%q) = true", s)
		}
	}
}

func TestMemoryLimit(t *testing.T) {
	for input, want := range map[string]int64{
		"": 0, "memory_limit: 0": 0, "memory_limit: 16777216": 16777216,
		"memory_limit: ${TARGET}": 256 << 20, `{"memory_limit":"2GiB"}`: 2 << 30,
	} {
		cfg := mustParse(t, input, env("TARGET", "256MiB"))
		again := mustParse(t, string(cfg.YAML()), env())
		if cfg.MemoryLimit != want || again.MemoryLimit != want {
			t.Errorf("%q: got %d, after YAML %d, want %d", input, cfg.MemoryLimit, again.MemoryLimit, want)
		}
	}
	for _, value := range []string{"-1", "1.5GiB", "8PB", "999999999999TiB", "[1]"} {
		_, err := Parse([]byte("name: test\nmemory_limit: " + value))
		if err == nil || !strings.Contains(err.Error(), "2:15: memory_limit") {
			t.Errorf("memory_limit %q: want a located error, got %v", value, err)
		}
	}
}

func TestRoundTrip(t *testing.T) {
	full := `name: "my lake"
storage: "s3://lake/shop?region=eu-west-1&endpoint=http://localhost:9000"
s3:
  endpoint: http://localhost:9000
  region: eu-west-1
  path_style: true
server:
  address: 0.0.0.0:9000
  allow_unauthenticated: true
  dashboard: false
  shutdown_grace: 2m
history: { max_updates: 50, retention: 36h }
log: { level: debug, format: json }
defaults:
  trigger: continuous
  parallelism: 4
  schema_evolution: rescue
  expectations: { on_violation: drop }
pipelines:
  - sql: [a.sql, 'b/*.sql']
    trigger: { cron: "*/5 9-17 * JAN-MAR mon-fri", timezone: UTC }
  - name: "lit $${HOME} \"q\" é"
    sql: dir
    refresh_policy: new_data_only
    trigger: manual
  - name: fast
    sql: f
    trigger: { every: 1m30s }
    budget:
      cpu: 30m
      memory: 4GiB
      storage:
        limit: 1TiB
        window: day
        action: pause
        warn_at: 90%
        auto_resume: true
      epoch_duration: { limit: 45s, action: throttle }
      rows_per_epoch: { limit: 1000000, action: fail }
      s3_requests: { limit: 500000, window: month }
      egress_bytes: { limit: 100GiB, window: month, action: pause }
`
	for _, src := range []string{planExample, full, lineageExample, ""} {
		c1 := mustParse(t, src, env())
		out := c1.YAML()
		c2, err := parse(out, "out.yaml", env(), "")
		if err != nil {
			t.Fatalf("reparse:\n%s\nerror: %v", out, err)
		}
		for i := range c1.Pipelines {
			c1.Pipelines[i].Line = 0
			c2.Pipelines[i].Line = 0
		}
		c1.discover, c2.discover = false, false
		if !reflect.DeepEqual(c1, c2) {
			t.Errorf("round trip changed the config\nfirst  %s\nsecond %s\nYAML:\n%s", dump(c1), dump(c2), out)
		}
	}
}

func TestDefaults(t *testing.T) {
	c := mustParse(t, "# nothing\n", env())
	if c.Storage != "_lake" || c.Checkpoints != "_lake/_checkpoints" {
		t.Errorf("storage %q checkpoints %q", c.Storage, c.Checkpoints)
	}
	if c.Server.Address != "127.0.0.1:8081" || !c.Server.Dashboard || !c.Server.Metrics || c.Server.ShutdownGrace != 10*time.Second {
		t.Errorf("server %+v", c.Server)
	}
	if got := c.Defaults.Trigger; got != (Trigger{Kind: TriggerEvery, Every: 10 * time.Second}) {
		t.Errorf("trigger %v", got)
	}
	if !c.discover || len(c.Pipelines) != 0 {
		t.Errorf("no pipelines key: discover %v, pipelines %d", c.discover, len(c.Pipelines))
	}
	c = mustParse(t, "storage: s3://b/p/\n", env())
	if c.Checkpoints != "s3://b/p/_checkpoints" {
		t.Errorf("checkpoints %q", c.Checkpoints)
	}
	// URL options stay at the end, as in stream.TableLocation.
	c = mustParse(t, "storage: 's3://b/p?region=eu-west-1&path_style=true'\n", env())
	if c.Checkpoints != "s3://b/p/_checkpoints?region=eu-west-1&path_style=true" {
		t.Errorf("checkpoints %q", c.Checkpoints)
	}
	// A local path keeps one separator form, as in stream.TableLocation. On
	// Windows `lake\sub` must not come back as `lake\sub/_checkpoints`.
	local := filepath.Join("lake", "sub")
	c = mustParse(t, "storage: '"+local+"'\n", env())
	if want := filepath.ToSlash(local) + "/_checkpoints"; c.Checkpoints != want {
		t.Errorf("checkpoints %q, want %q", c.Checkpoints, want)
	}
}

func TestInheritance(t *testing.T) {
	// defaults comes after pipelines in the file, but still applies.
	c := mustParse(t, `pipelines:
  - sql: a
  - sql: b
    parallelism: 2
    expectations: { on_violation: fail }
defaults:
  trigger: { every: 5m }
  parallelism: 8
  refresh_policy: new-data-only
  schema_evolution: FAIL_ON_NEW_COLUMNS
`, env())
	a, b := c.Pipeline("a"), c.Pipeline("b")
	if a == nil || b == nil {
		t.Fatalf("pipelines %v", c.Pipelines)
	}
	if a.Trigger.Every != 5*time.Minute || a.Parallelism != 8 || a.RefreshPolicy != plan.RefreshNewDataOnly ||
		a.SchemaEvolution != EvolutionFailOnNewColumns || a.Expectations.OnViolation != "warn" {
		t.Errorf("a %+v", a.Settings)
	}
	if b.Trigger.Every != 5*time.Minute || b.Parallelism != 2 || b.Expectations.OnViolation != "fail" {
		t.Errorf("b %+v", b.Settings)
	}
}

func TestTriggers(t *testing.T) {
	ok := []struct {
		in   string
		want Trigger
	}{
		{"continuous", Trigger{Kind: TriggerContinuous}},
		{"Manual", Trigger{Kind: TriggerManual}},
		{"{ every: 500ms }", Trigger{Kind: TriggerEvery, Every: 500 * time.Millisecond}},
		{"{ continuous: true }", Trigger{Kind: TriggerContinuous}},
		{"{ manual: true }", Trigger{Kind: TriggerManual}},
		{"{ every: 1m, manual: false }", Trigger{Kind: TriggerEvery, Every: time.Minute}},
		{`{ cron: "0 3 * * *" }`, Trigger{Kind: TriggerCron, Cron: "0 3 * * *"}},
		{`{ cron: "@daily", timezone: UTC }`, Trigger{Kind: TriggerCron, Cron: "@daily", Timezone: "UTC"}},
		{"on_arrival", Trigger{Kind: TriggerOnArrival}},
		{"{ on_arrival: 250ms }", Trigger{Kind: TriggerOnArrival, Every: 250 * time.Millisecond}},
		{"{ on_arrival: 1s, settle: 5s }", Trigger{Kind: TriggerOnArrival, Every: time.Second, Settle: 5 * time.Second}},
	}
	for _, tt := range ok {
		c := mustParse(t, "defaults:\n  trigger: "+tt.in+"\n", env())
		if c.Defaults.Trigger != tt.want {
			t.Errorf("trigger %s: got %+v, want %+v", tt.in, c.Defaults.Trigger, tt.want)
		}
	}
	bad := []struct{ in, want string }{
		{"30s", `stream.yaml:2:12: defaults.trigger "30s": write { every: 30s }`},
		{"sometimes", `stream.yaml:2:12: defaults.trigger must be continuous, manual, on_arrival, { every: <duration> }, { on_arrival: <duration> } or { cron: "<expression>" }, not "sometimes"`},
		{"{}", `stream.yaml:2:12: defaults.trigger needs one of every, on_arrival, cron, continuous: true or manual: true`},
		{"{ on_arrival: 0 }", `stream.yaml:2:26: defaults.trigger.on_arrival must be more than 0`},
		{"{ on_arrival: 1s, settle: 0 }", `stream.yaml:2:38: defaults.trigger.settle must be more than 0; for no settle window use { every: <duration> }`},
		{"{ every: 1m, settle: 2s }", `stream.yaml:2:33: defaults.trigger.settle is only used with on_arrival`},
		{"{ every: 1m, on_arrival: 1s }", `stream.yaml:2:12: defaults.trigger has both every and on_arrival; give only one`},
		{"{ every: 1m, cron: '* * * * *' }", `stream.yaml:2:12: defaults.trigger has both every and cron; give only one`},
		{"{ every: 0 }", `stream.yaml:2:21: defaults.trigger.every must be more than 0`},
		{"{ every: }", `stream.yaml:2:12: defaults.trigger.every needs a value`},
		{"{ every: 1m, timezone: UTC }", `stream.yaml:2:35: defaults.trigger.timezone is only used with cron`},
		{"{ cron: '* * * *' }", `stream.yaml:2:20: defaults.trigger.cron "* * * *": a cron expression has 5 fields (minute hour day-of-month month day-of-week), not 4`},
		{"{ cron: '0 3 * * *', timezone: Mars/Base }", `stream.yaml:2:43: defaults.trigger.timezone: unknown time zone "Mars/Base"`},
		{"{ evry: 1m }", `stream.yaml:2:14: unknown key "evry" in defaults.trigger; did you mean "every"?`},
	}
	for _, tt := range bad {
		_, err := parse([]byte("defaults:\n  trigger: "+tt.in+"\n"), "stream.yaml", env(), "")
		if err == nil || err.Error() != tt.want {
			t.Errorf("trigger %s:\n got %v\nwant %s", tt.in, err, tt.want)
		}
	}
}

func TestEnv(t *testing.T) {
	lookup := env("BUCKET", "lake", "EMPTY", "", "TOKEN", "s3cret")
	c := mustParse(t, `storage: s3://${BUCKET}/shop
checkpoints: "${MISSING:-./ck}"
name: ${EMPTY:-fallback}
server: { auth_token: "${TOKEN}", address: "127.0.0.1:80${EMPTY}" }
pipelines: [{ name: a$${LITERAL}, sql: x }]
s3: { access_key_id: "${TOKEN}", secret_access_key: "${TOKEN}-secret", session_token: "${EMPTY:-}" }
`, lookup)
	if c.S3.AccessKeyID != "s3cret" || c.S3.SecretAccessKey != "s3cret-secret" || c.S3.SessionToken != "" {
		t.Errorf("s3 %+v", c.S3)
	}
	if c.Storage != "s3://lake/shop" || c.Checkpoints != "./ck" || c.Name != "fallback" || c.Server.Address != "127.0.0.1:80" ||
		c.Pipelines[0].Name != "a${LITERAL}" || c.Server.AuthToken != "s3cret" {
		t.Errorf("got %s (token %q)", dump(c), string(c.Server.AuthToken))
	}

	// ${} works unquoted inside { } and [ ].
	c = mustParse(t, "defaults: { trigger: { every: ${EVERY:-45s} } }\n", lookup)
	if c.Defaults.Trigger.Every != 45*time.Second {
		t.Errorf("every %v", c.Defaults.Trigger.Every)
	}

	// The auth token defaults to STREAM_TOKEN.
	c = mustParse(t, "", env(AuthTokenEnv, "abc"))
	if c.Server.AuthToken != "abc" {
		t.Errorf("auth token %q", string(c.Server.AuthToken))
	}

	// Expanded values never change the structure.
	c = mustParse(t, "name: ${X}\n", env("X", "a: b\n- c"))
	if c.Name != "a: b\n- c" {
		t.Errorf("name %q", c.Name)
	}

	bad := []struct{ in, want string }{
		{"name: ${NOPE}", `stream.yaml:1:7: name: environment variable NOPE is not set (write ${NOPE:-} to allow it to be empty)`},
		{"name: ${1X}", `stream.yaml:1:7: name: ${1X}: "1X" is not a valid variable name`},
		{"name: ${X", `stream.yaml:1:7: name: "${X" has no closing }`},
		{"name: ${A:-${B}}", `stream.yaml:1:7: name: ${A:-${B}: nested ${...} is not supported`},
	}
	for _, tt := range bad {
		_, err := parse([]byte(tt.in), "stream.yaml", lookup, "")
		if err == nil || err.Error() != tt.want {
			t.Errorf("%s:\n got %v\nwant %s", tt.in, err, tt.want)
		}
	}
}

func TestServerAddress(t *testing.T) {
	ok := []string{
		"server: { address: 127.0.0.1:1 }",
		"server: { address: 'localhost:80' }",
		"server: { address: '[::1]:8081' }",
		"server: { address: 0.0.0.0:80, auth_token: x }",
		"server: { address: ':80', allow_unauthenticated: true }",
	}
	for _, in := range ok {
		mustParse(t, in, env())
	}
	bad := []struct{ in, want string }{
		{"server: { address: ':80' }", `stream.yaml:1:20: server.address ":80" can be reached from other machines, and the API can pause, refresh and cancel pipelines, so it needs an auth token. Fix it in one of these ways: (1) set the STREAM_TOKEN environment variable to a secret token, or add auth_token: ${MY_TOKEN} under server; (2) listen on this machine only with address: 127.0.0.1:80; (3) if anyone who can reach the port may control the pipelines, add allow_unauthenticated: true under server`},
		{"server: { address: localhost }", `stream.yaml:1:20: server.address "localhost" must be host:port, such as 127.0.0.1:8081`},
		{"server: { address: 'localhost:99999' }", `stream.yaml:1:20: server.address "localhost:99999" has a bad port "99999"`},
	}
	for _, tt := range bad {
		_, err := parse([]byte(tt.in), "stream.yaml", env(), "")
		if err == nil || err.Error() != tt.want {
			t.Errorf("%s:\n got %v\nwant %s", tt.in, err, tt.want)
		}
	}
}

// server.shutdown_grace takes a duration, 0 included, and nothing else.
func TestShutdownGrace(t *testing.T) {
	for source, want := range map[string]time.Duration{
		"server: { shutdown_grace: 45s }": 45 * time.Second,
		"server: { shutdown_grace: 0 }":   0,
		"server: { shutdown_grace: 1h }":  time.Hour,
	} {
		if got := mustParse(t, source+"\n", env()).Server.ShutdownGrace; got != want {
			t.Errorf("%s: grace %v, want %v", source, got, want)
		}
	}
	for source, want := range map[string]string{
		"server: { shutdown_grace: -1s }": `server.shutdown_grace: invalid duration "-1s"`,
		"server: { shutdown_grace: 10 }":  `server.shutdown_grace: invalid duration "10": a number needs a unit`,
		"server: { shutdown_grace: no }":  `server.shutdown_grace: invalid duration "no"`,
	} {
		if _, err := parse([]byte(source+"\n"), "stream.yaml", env(), ""); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %s", source, err, want)
		}
	}
}

func TestDuration(t *testing.T) {
	ok := map[string]time.Duration{
		"0": 0, "10s": 10 * time.Second, "5m": 5 * time.Minute, "2h": 2 * time.Hour,
		"7d": 7 * 24 * time.Hour, "1w": 7 * 24 * time.Hour, "1h30m": 90 * time.Minute,
		"500ms": 500 * time.Millisecond, "1.5s": 1500 * time.Millisecond, "250us": 250 * time.Microsecond,
		"3µs": 3 * time.Microsecond, "1d12h": 36 * time.Hour,
	}
	for in, want := range ok {
		got, err := parseDuration(in)
		if err != nil || got != want {
			t.Errorf("parseDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
		if back, err := parseDuration(formatDuration(got)); err != nil || back != got {
			t.Errorf("formatDuration(%v) = %q does not read back: %v, %v", got, formatDuration(got), back, err)
		}
	}
	bad := map[string]string{
		"":       "empty duration",
		"10":     `invalid duration "10": a number needs a unit (ms, s, m, h or d)`,
		"10x":    `invalid duration "10x": unknown unit "x" (use ms, s, m, h or d)`,
		"-1s":    `invalid duration "-1s": expected a number at "-1s"`,
		"s":      `invalid duration "s": expected a number at "s"`,
		"1..2s":  `invalid duration "1..2s": bad number "1..2"`,
		"30 d":   `invalid duration "30 d": remove the spaces (write durations like 30s, 7d or 1h30m)`,
		"99999w": `invalid duration "99999w": too long`,
	}
	for in, want := range bad {
		if _, err := parseDuration(in); err == nil || err.Error() != want {
			t.Errorf("parseDuration(%q): got %v, want %s", in, err, want)
		}
	}
	if got := formatDuration(90 * time.Second); got != "1m30s" {
		t.Errorf("formatDuration(90s) = %q", got)
	}
}

func TestCron(t *testing.T) {
	for _, in := range []string{
		"* * * * *", "*/5 * * * *", "0 0 1 1 0", "59 23 31 12 7", "0,15,30,45 9-17/2 * JAN-mar MON-FRI",
		"0 3 * * sun", "1-5/2 * * * *",
		"@hourly", "@daily", "@midnight", "@weekly", "@monthly", "@yearly", "@annually", "@Daily",
	} {
		if err := checkCron(in); err != nil {
			t.Errorf("checkCron(%q): %v", in, err)
		}
	}
	bad := map[string]string{
		"* * * *":       "a cron expression has 5 fields (minute hour day-of-month month day-of-week), not 4",
		"60 * * * *":    `minute field "60": "60" is not a number from 0 to 59`,
		"* 24 * * *":    `hour field "24": "24" is not a number from 0 to 23`,
		"* * 0 * *":     `day of month field "0": "0" is not a number from 1 to 31`,
		"* * * 13 *":    `month field "13": "13" is not a number from 1 to 12`,
		"* * * * 8":     `day of week field "8": "8" is not a number from 0 to 7`,
		"*/0 * * * *":   `minute field "*/0": bad step "0"`,
		"5-1 * * * *":   `minute field "5-1": range 5-1 is backwards`,
		"* * * FOO *":   `month field "FOO": "FOO" is not a number from 1 to 12`,
		"@every 5m":     "unknown cron macro; use @hourly, @daily (@midnight), @weekly, @monthly or @yearly (@annually), or 5 fields",
		"@reboot":       "unknown cron macro; use @hourly, @daily (@midnight), @weekly, @monthly or @yearly (@annually), or 5 fields",
		"* * * * * * *": "a cron expression has 5 fields (minute hour day-of-month month day-of-week), not 7",
	}
	for in, want := range bad {
		if err := checkCron(in); err == nil || err.Error() != want {
			t.Errorf("checkCron(%q): got %v, want %s", in, err, want)
		}
	}
}

func TestSuggest(t *testing.T) {
	known := []string{"address", "dashboard", "metrics", "auth_token", "allow_unauthenticated"}
	for in, want := range map[string]string{
		"adress": "address", "Address": "address", "auth-token": "auth_token", "authtoken": "auth_token",
		"metric": "metrics", "zzz": "", "port": "",
	} {
		if got := suggest(in, known); got != want {
			t.Errorf("suggest(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestGoldenErrors parses each testdata/errors/*.yaml and compares the
// error with the .golden file next to it. Run with -update to rewrite.
func TestGoldenErrors(t *testing.T) {
	files, err := filepath.Glob("testdata/errors/*.yaml")
	if err != nil || len(files) == 0 {
		t.Fatalf("no golden inputs: %v", err)
	}
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			data, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			_, perr := parse(data, filepath.Base(f), env("PRESENT", "yes"), "")
			if perr == nil {
				t.Fatalf("no error")
			}
			got := perr.Error() + "\n"
			golden := strings.TrimSuffix(f, ".yaml") + ".golden"
			if *update {
				if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatalf("%v (run go test -update)", err)
			}
			if got != string(want) {
				t.Errorf("got\n%s\nwant\n%s", got, want)
			}
		})
	}
}

func TestSecret(t *testing.T) {
	s := Server{AuthToken: "hunter2"}
	for _, out := range []string{fmt.Sprint(s), fmt.Sprintf("%+v", s), fmt.Sprintf("%#v", s), fmt.Sprintf("%v", s.AuthToken)} {
		if strings.Contains(out, "hunter2") {
			t.Errorf("secret printed: %s", out)
		}
	}
	b, _ := json.Marshal(s)
	if strings.Contains(string(b), "hunter2") {
		t.Errorf("secret in JSON: %s", b)
	}
	c := mustParse(t, "server: { auth_token: hunter2 }", env())
	if strings.Contains(string(c.YAML()), "hunter2") {
		t.Errorf("secret in YAML:\n%s", c.YAML())
	}
	if string(c.Server.AuthToken) != "hunter2" {
		t.Errorf("value lost")
	}
}

// TestBudgetDeclaration: the budget block parses into limits, a pipeline
// inherits the defaults it does not override, and an override replaces
// the default for that dimension only.
func TestBudgetDeclaration(t *testing.T) {
	parsed := mustParse(t, `defaults:
  budget:
    cpu: 2h
    memory: 8GiB
    storage: { limit: 1TiB, window: day, action: pause, warn_at: 90%, auto_resume: true }
pipelines:
  - name: plain
    sql: a
  - name: tight
    sql: b
    budget:
      cpu: 10m
      egress_bytes: { limit: 50GB, window: month, action: fail }
  - name: free
    sql: c
    budget: {}
`, env())
	plain, tight, free := parsed.Pipelines[0], parsed.Pipelines[1], parsed.Pipelines[2]

	// The defaults reach a pipeline that declares nothing of its own.
	if got := plain.Budget.Limits; len(got) != 3 {
		t.Fatalf("plain has %d limits, want the 3 defaults: %v", len(got), got)
	}
	cpu, declared := limitFor(plain.Budget, budget.CPU)
	if !declared || cpu.Value != (2*time.Hour).Seconds() || cpu.Action != budget.DefaultAction {
		t.Errorf("plain cpu %+v, want 2h with the default action", cpu)
	}
	storage, _ := limitFor(plain.Budget, budget.Storage)
	if storage.Value != 1<<40 || storage.Window != budget.Day || storage.Action != budget.Pause ||
		storage.WarnRatio != 0.9 || !storage.AutoResume {
		t.Errorf("plain storage %+v", storage)
	}

	// An override replaces one dimension and leaves the rest.
	if got := len(tight.Budget.Limits); got != 4 {
		t.Fatalf("tight has %d limits, want the 3 defaults with one replaced and one added", got)
	}
	tightCPU, _ := limitFor(tight.Budget, budget.CPU)
	if tightCPU.Value != (10 * time.Minute).Seconds() {
		t.Errorf("tight cpu %v seconds, want 600", tightCPU.Value)
	}
	egress, declared := limitFor(tight.Budget, budget.EgressBytes)
	if !declared || egress.Value != 50e9 || egress.Window != budget.Month || egress.Action != budget.Fail {
		t.Errorf("tight egress_bytes %+v", egress)
	}
	tightMemory, _ := limitFor(tight.Budget, budget.Memory)
	if tightMemory.Value != 8<<30 {
		t.Errorf("tight memory %v, want the inherited 8GiB", tightMemory.Value)
	}
	// The default is not changed by a pipeline that overrode part of it.
	defaultCPU, _ := limitFor(parsed.Defaults.Budget, budget.CPU)
	if defaultCPU.Value != (2 * time.Hour).Seconds() {
		t.Errorf("the default cpu limit became %v seconds", defaultCPU.Value)
	}
	// An empty block still inherits: it declares nothing, it does not
	// cancel the defaults.
	if len(free.Budget.Limits) != 3 {
		t.Errorf("an empty budget block gave %d limits, want the 3 defaults", len(free.Budget.Limits))
	}
	for _, pipeline := range parsed.Pipelines {
		if err := pipeline.Budget.Validate(); err != nil {
			t.Errorf("pipeline %s: %v", pipeline.Name, err)
		}
	}
}

// limitFor finds a declared limit by dimension.
func limitFor(declared budget.Budget, dimension budget.Dimension) (budget.Limit, bool) {
	for _, limit := range declared.Limits {
		if limit.Dimension == dimension {
			return limit, true
		}
	}
	return budget.Limit{}, false
}

func TestIngestionSettings(t *testing.T) {
	cfg := mustParse(t, `defaults:
  ingestion: { mode: permissive, skip_mode: segment, chunk_retries: 5, schema_policy: grow_once, memory_bound: 32MiB }
pipelines:
  - name: first
    sql: first
    ingestion: { chunk_retries: 0, mode: strict }
  - name: second
    sql: second
`, env())
	first, second := cfg.Pipelines[0].Ingestion, cfg.Pipelines[1].Ingestion
	if first.Mode != "strict" || first.SkipMode != "segment" || first.SchemaPolicy != "growOnce" || first.MemoryBound != 32<<20 || first.ChunkRetries == nil || *first.ChunkRetries != 0 {
		t.Fatalf("first pipeline got %+v", first)
	}
	if second.Mode != "permissive" || second.ChunkRetries == nil || *second.ChunkRetries != 5 || second.ChunkRetries == cfg.Defaults.Ingestion.ChunkRetries {
		t.Fatalf("second pipeline got %+v", second)
	}
	again := mustParse(t, string(cfg.YAML()), env())
	for index, pipeline := range cfg.Pipelines {
		if !reflect.DeepEqual(pipeline.Ingestion, again.Pipelines[index].Ingestion) {
			t.Fatalf("ingestion settings changed in YAML round trip\n%s", cfg.YAML())
		}
	}
}

func TestInvalidIngestionSettings(t *testing.T) {
	for field, value := range map[string]string{"mode": "lenient", "skip_mode": "page", "schema_policy": "never", "memory_bound": "0", "chunk_retries": "-1", "typo": "false"} {
		_, err := parse([]byte("defaults: { ingestion: { "+field+": "+value+" } }\n"), "stream.yaml", env(), "")
		if err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("%s: got %v", field, err)
		}
	}
}
