package config

import (
	"strings"
	"testing"
)

func TestNamedTokens(t *testing.T) {
	src := "server:\n  address: 0.0.0.0:8081\n  tokens:\n    alice: ${ALICE}\n    deploy-bot: ci-token\n"
	cfg := mustParse(t, src, env("ALICE", "alice-token"))
	want := []NamedToken{{Name: "alice", Token: "alice-token"}, {Name: "deploy-bot", Token: "ci-token"}}
	if len(cfg.Server.Tokens) != len(want) {
		t.Fatalf("tokens = %v, want %v", cfg.Server.Tokens, want)
	}
	for i, named := range want {
		if cfg.Server.Tokens[i] != named {
			t.Errorf("token %d = %v, want %v", i, cfg.Server.Tokens[i], named)
		}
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
	} {
		_, err := parse([]byte(test.src), "stream.yaml", env(), "")
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: error %v, want it to say %q", test.src, err, test.want)
		}
	}
}
