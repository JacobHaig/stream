package config

import (
	"reflect"
	"strings"
	"testing"
)

func TestNamedTokens(t *testing.T) {
	src := "server:\n  address: 0.0.0.0:8081\n  tokens:\n    alice: ${ALICE}\n    deploy-bot: ci-token\n"
	cfg := mustParse(t, src, env("ALICE", "alice-token"))
	// The short form gives the role admin on every pipeline, as before
	// roles existed.
	want := []NamedToken{{Name: "alice", Token: "alice-token", Role: RoleAdmin}, {Name: "deploy-bot", Token: "ci-token", Role: RoleAdmin}}
	if !reflect.DeepEqual(cfg.Server.Tokens, want) {
		t.Fatalf("tokens = %+v, want %+v", cfg.Server.Tokens, want)
	}
	// A named token is enough for a non-loopback address.
	if cfg.Server.AuthToken != "" {
		t.Errorf("auth_token = %q, want none", cfg.Server.AuthToken)
	}
	out := string(cfg.YAML())
	if strings.Contains(out, "alice-token") || strings.Contains(out, "ci-token") || !strings.Contains(out, "    alice: \"<redacted>\"") {
		t.Errorf("YAML shows a token or leaves a name out:\n%s", out)
	}
	if cfg.History.SettingsVersions != DefaultSettingsVersions {
		t.Errorf("settings_versions = %d, want %d", cfg.History.SettingsVersions, DefaultSettingsVersions)
	}
	if got := mustParse(t, "history: { settings_versions: 7 }", env()).History.SettingsVersions; got != 7 {
		t.Errorf("settings_versions = %d, want 7", got)
	}
}

func TestNamedTokensRefused(t *testing.T) {
	for _, test := range []struct{ src, want string }{
		{"server: { tokens: { alice: x, bob: x } }", "server.tokens.bob has the same token as alice"},
		{"server: { auth_token: x, tokens: { default: y } }", `the name "default" is auth_token's`},
		{"server: { tokens: { 9lives: x } }", "must start with a letter"},
		{"server: { tokens: { alice: '' } }", "server.tokens.alice is empty"},
		{"server: { tokens: { alice: '<redacted>' } }", "placeholder"},
		{"server: { tokens: [alice] }", "server.tokens must be a mapping"},
		{"history: { settings_versions: 0 }", "history.settings_versions"},
		{"server: { tokens: { alice: { token: x, role: owner } } }", `server.tokens.alice.role: role "owner" is not a role; the roles are viewer, operator, editor, admin`},
		{"server: { tokens: { alice: { role: editor } } }", "server.tokens.alice has no token"},
		{"server: { tokens: { alice: { token: '', role: editor } } }", "server.tokens.alice.token is empty"},
		{"server: { tokens: { alice: { token: x, pipelines: [] } } }", "server.tokens.alice.pipelines is empty"},
		{"server: { tokens: { alice: { token: x, pipelines: [a, a] } } }", "server.tokens.alice.pipelines names a twice"},
		{"server: { tokens: { alice: { token: x, roles: editor } } }", `unknown key "roles" in server.tokens.alice; did you mean "role"?`},
	} {
		_, err := parse([]byte(test.src), "stream.yaml", env(), "")
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: error %v, want it to say %q", test.src, err, test.want)
		}
	}
}

// The long form gives a role and, optionally, the pipelines it applies
// to; the printed config shows both and hides the token.
func TestTokenRoles(t *testing.T) {
	src := `server:
  tokens:
    alice: {token: ${ALICE}, role: editor}
    bob:
      token: bob-token
      role: Operator
      pipelines: [ingest, reports]
    carol: {token: carol-token}
`
	cfg := mustParse(t, src, env("ALICE", "alice-token"))
	want := []NamedToken{
		{Name: "alice", Token: "alice-token", Role: RoleEditor},
		{Name: "bob", Token: "bob-token", Role: RoleOperator, Pipelines: []string{"ingest", "reports"}},
		{Name: "carol", Token: "carol-token", Role: RoleAdmin},
	}
	if !reflect.DeepEqual(cfg.Server.Tokens, want) {
		t.Fatalf("tokens = %+v, want %+v", cfg.Server.Tokens, want)
	}
	out := string(cfg.YAML())
	for _, line := range []string{
		`    alice: {token: "<redacted>", role: editor}`,
		`    bob: {token: "<redacted>", role: operator, pipelines: ["ingest", "reports"]}`,
		`    carol: "<redacted>"`,
	} {
		if !strings.Contains(out, line+"\n") {
			t.Errorf("YAML has no line %q:\n%s", line, out)
		}
	}
	if strings.Contains(out, "-token") {
		t.Errorf("YAML shows a token:\n%s", out)
	}
	if err := CheckTokens(Server{Tokens: []NamedToken{{Name: "dave", Token: "x"}}}); err == nil || !strings.Contains(err.Error(), "server.tokens.dave.role") {
		t.Errorf("a token with no role: %v", err)
	}
}

// What a role allows, and what a token with a scope may do elsewhere.
func TestRoleAllows(t *testing.T) {
	for _, test := range []struct {
		role, needed Role
		allows       bool
	}{
		{RoleViewer, RoleViewer, true}, {RoleViewer, RoleOperator, false},
		{RoleOperator, RoleOperator, true}, {RoleOperator, RoleEditor, false},
		{RoleEditor, RoleEditor, true}, {RoleEditor, RoleAdmin, false},
		{RoleAdmin, RoleAdmin, true}, {RoleAdmin, RoleViewer, true}, {"", RoleViewer, false},
	} {
		if got := test.role.Allows(test.needed); got != test.allows {
			t.Errorf("%q allows %q = %v, want %v", test.role, test.needed, got, test.allows)
		}
	}
	scoped := NamedToken{Name: "bob", Role: RoleEditor, Pipelines: []string{"ingest"}}
	if scoped.RoleOn("ingest") != RoleEditor || scoped.RoleOn("reports") != RoleViewer || scoped.RoleOn("") != RoleViewer {
		t.Errorf("a scoped editor: %q on ingest, %q on reports, %q on none", scoped.RoleOn("ingest"), scoped.RoleOn("reports"), scoped.RoleOn(""))
	}
	everywhere := NamedToken{Name: "alice", Role: RoleOperator}
	if everywhere.RoleOn("reports") != RoleOperator || everywhere.RoleOn("") != RoleOperator {
		t.Errorf("an operator on every pipeline: %q", everywhere.RoleOn("reports"))
	}
}
