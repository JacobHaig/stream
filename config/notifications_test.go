package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const notificationsYAML = `notifications:
  rules:
    - on: [update_failed, freshness_breach]
      targets: [ops, chat]
    - on: settings_changed
      targets: ops
      pipelines: [one]
  targets:
    ops:
      url: ${OPS_WEBHOOK}
      secret: ${OPS_HMAC}
      timeout: 2s
      retries: 0
    chat:
      url_file: secrets/chat_url
      format: slack
    vaulted:
      url: "{{secret:pager_url}}"
      secret: "{{ secret:pager_key }}"
`

func TestNotifications(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "secrets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "secrets", "chat_url"), []byte("https://hooks.example.com/T1/B2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"OPS_WEBHOOK": "https://ops.example.com/hook?token=abc", "OPS_HMAC": "k3y"}
	cfg, err := parse([]byte(notificationsYAML), "stream.yaml", func(name string) (string, bool) {
		value, found := env[name]
		return value, found
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	cfg.resolveNotifications(dir)
	notifications := cfg.Notifications
	if len(notifications.Targets) != 3 || len(notifications.Rules) != 2 {
		t.Fatalf("notifications: %+v", notifications)
	}
	ops, chat := notifications.Targets[0], notifications.Targets[1]
	if ops.Name != "ops" || string(ops.URL) != env["OPS_WEBHOOK"] || string(ops.Secret) != "k3y" || ops.Timeout != 2*time.Second ||
		ops.Retries == nil || *ops.Retries != 0 {
		t.Fatalf("ops: %+v", ops)
	}
	target, err := chat.Notifier()
	if err != nil || target.URL != "https://hooks.example.com/T1/B2" || target.Format != "slack" || target.Retries != -1 {
		t.Fatalf("chat: %+v %v", target, err)
	}
	// A secret reference is kept as written: the server resolves it.
	if vaulted := notifications.Targets[2]; string(vaulted.URL) != "{{secret:pager_url}}" || string(vaulted.Secret) != "{{ secret:pager_key }}" {
		t.Fatalf("vaulted: %+v", vaulted)
	}
	rules := notifications.NotifyRules()
	if strings.Join(rules[0].Events, ",") != "update_failed,freshness_breach" || strings.Join(rules[0].Targets, ",") != "ops,chat" ||
		strings.Join(rules[1].Events, ",") != "settings_changed" || strings.Join(rules[1].Pipelines, ",") != "one" {
		t.Fatalf("rules: %+v", rules)
	}
	written := string(cfg.YAML())
	if strings.Contains(written, "token=abc") || strings.Contains(written, "k3y") {
		t.Fatalf("YAML shows a secret:\n%s", written)
	}
	if !strings.Contains(written, "format: slack") || !strings.Contains(written, "- on: [update_failed, freshness_breach]") {
		t.Fatalf("YAML:\n%s", written)
	}
}

func TestNotificationsErrors(t *testing.T) {
	for _, test := range []struct{ yaml, want string }{
		{"notifications: { targets: { ops: { format: json } } }", "needs url"},
		{"notifications: { targets: { ops: { url: ftp://x } } }", "http:// or https://"},
		{"notifications: { targets: { ops: { url: http://x, url_file: f } } }", "both url and url_file"},
		{"notifications: { targets: { ops: { url: http://x, format: email } } }", "must be one of json, slack"},
		{"notifications: { targets: { ops: { url: http://x } }, rules: [ { on: [on_fire], targets: [ops] } ] }", `unknown event "on_fire"`},
		{"notifications: { targets: { ops: { url: http://x } }, rules: [ { on: [update_failed], targets: [pager] } ] }", `unknown target "pager"`},
		{"notifications: { rules: [ { targets: [ops] } ] }", "needs on"},
		{"freshness: { webhook: http://x }", "replaced by notifications"},
	} {
		_, err := Parse([]byte(test.yaml))
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: err = %v, want %q", test.yaml, err, test.want)
		}
	}
	missing := &NotifyTarget{Name: "chat", URLFile: filepath.Join(t.TempDir(), "absent")}
	if _, err := missing.Notifier(); err == nil || !strings.Contains(err.Error(), "notifications.targets.chat.url_file") {
		t.Fatalf("a missing url_file: %v", err)
	}
}
