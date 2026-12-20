package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/notify"
)

// Notifications says where `stream serve` posts what happens to its
// pipelines: webhook targets, and rules that pick the events each target
// gets. See package notify for the body and the signature.
type Notifications struct {
	// Targets are the webhooks, in the file's order.
	Targets []*NotifyTarget
	// Rules send events to targets; an event no rule names goes nowhere.
	Rules []*NotifyRule
}

// NotifyTarget is one webhook.
type NotifyTarget struct {
	Name string
	// URL is the webhook's address, usually ${VAR} or {{secret:name}} (the
	// server resolves a secret reference at start): a Slack webhook's URL
	// is itself a secret, so it is never printed. URLFile names a file
	// that holds it instead (a mounted secret). Exactly one is set.
	URL     Secret
	URLFile string
	// Secret signs each request with HMAC-SHA256; it may be {{secret:name}}
	// too. SecretFile names a file that holds it. At most one is set; with neither, requests are not
	// signed.
	Secret     Secret
	SecretFile string
	// Format is notify.FormatJSON (the default) or notify.FormatSlack.
	Format string
	// Timeout bounds one attempt; 0 is notify.DefaultTimeout.
	Timeout time.Duration
	// Retries is how many times a failed delivery is tried again; nil is
	// notify.DefaultRetries.
	Retries *int
	// Line is the line of the target in the config file, or 0.
	Line int
}

// NotifyRule sends some events to some targets.
type NotifyRule struct {
	// Events are the events the rule matches (notify.Events): `on` in the
	// file.
	Events []string
	// Pipelines limits the rule to these pipelines; empty matches all.
	Pipelines []string
	// Targets are the names of the targets that get the events.
	Targets []string
	// Line is the line of the rule in the config file, or 0.
	Line int
}

// Endpoint returns the target's URL and signing secret, reading the files
// that hold them.
func (target *NotifyTarget) Endpoint() (address, secret string, err error) {
	read := func(path, what string) (string, error) {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("notifications.targets.%s.%s: %w", target.Name, what, err)
		}
		return strings.TrimSpace(string(data)), nil
	}
	address, secret = string(target.URL), string(target.Secret)
	if target.URLFile != "" {
		if address, err = read(target.URLFile, "url_file"); err != nil {
			return "", "", err
		}
		if err := checkWebhookURL(address); err != nil {
			return "", "", fmt.Errorf("notifications.targets.%s.url_file %s: %w", target.Name, target.URLFile, err)
		}
	}
	if target.SecretFile != "" {
		if secret, err = read(target.SecretFile, "secret_file"); err != nil {
			return "", "", err
		}
	}
	return address, secret, nil
}

// Notifier returns the notify target of the config's target.
func (target *NotifyTarget) Notifier() (notify.Target, error) {
	address, secret, err := target.Endpoint()
	if err != nil {
		return notify.Target{}, err
	}
	out := notify.Target{Name: target.Name, URL: address, Secret: secret, Format: target.Format, Timeout: target.Timeout,
		Retries: -1}
	if target.Retries != nil {
		out.Retries = *target.Retries
	}
	return out, nil
}

// NotifyRules returns the rules as package notify takes them.
func (notifications Notifications) NotifyRules() []notify.Rule {
	out := make([]notify.Rule, 0, len(notifications.Rules))
	for _, rule := range notifications.Rules {
		out = append(out, notify.Rule{Events: slices.Clone(rule.Events), Pipelines: slices.Clone(rule.Pipelines),
			Targets: slices.Clone(rule.Targets)})
	}
	return out
}

// checkWebhookURL checks that address is an http or https URL with a host.
func checkWebhookURL(address string) error {
	link, err := url.Parse(address)
	if err != nil || (link.Scheme != "http" && link.Scheme != "https") || link.Host == "" {
		return errors.New("must be an http:// or https:// URL")
	}
	return nil
}

// notifications decodes the notifications block.
func (dec *decoder) notifications(block *node, out *Notifications) {
	dec.mapping(block, "notifications", notificationsKeys, func(key string, value *node) {
		switch key {
		case "targets":
			dec.notifyTargets(value, out)
		case "rules":
			dec.notifyRules(value, out)
		}
	})
	if block.kind != mapNode {
		return
	}
	// Rules may come before the targets in the file: check them once both
	// are read.
	rules := block.get("rules")
	for i, rule := range out.Rules {
		place := &node{line: rule.Line, col: 1}
		if rules != nil && rules.kind == seqNode && i < len(rules.items) {
			place = rules.items[i]
		}
		for _, name := range rule.Targets {
			if !slices.ContainsFunc(out.Targets, func(target *NotifyTarget) bool { return target.Name == name }) {
				dec.errorf(place, "notifications.rules[%d].targets: unknown target %q (targets: %s)", i, name, strings.Join(targetNames(out), ", "))
			}
		}
	}
}

func targetNames(notifications *Notifications) []string {
	var names []string
	for _, target := range notifications.Targets {
		names = append(names, target.Name)
	}
	return names
}

// notifyTargets decodes the targets mapping: one mapping per target, by
// name.
func (dec *decoder) notifyTargets(block *node, out *Notifications) {
	if block.null {
		return
	}
	if block.kind != mapNode {
		dec.errorf(block, "notifications.targets must be a mapping of target names to targets, not %s", block.describe())
		return
	}
	for i, key := range block.keys {
		name := key.value
		if err := CheckPoolName(name); err != nil {
			dec.errorf(key, "notifications.targets: %s", strings.Replace(err.Error(), "compute pool", "target", 1))
			continue
		}
		what := "notifications.targets." + name
		target := &NotifyTarget{Name: name, Line: key.line}
		var address string
		dec.mapping(block.vals[i], what, notifyTargetKeys, func(field string, value *node) {
			if value.null {
				return
			}
			place := what + "." + field
			switch field {
			case "url":
				if dec.str(value, place, &address); address != "" {
					if _, reference := SecretReference(address); reference {
						break // {{secret:name}}: the server resolves it at start
					}
					if err := checkWebhookURL(address); err != nil {
						dec.errorf(value, "%s %v", place, err)
					}
				}
			case "url_file":
				dec.str(value, place, &target.URLFile)
			case "secret":
				var secret string
				dec.str(value, place, &secret)
				target.Secret = Secret(secret)
			case "secret_file":
				dec.str(value, place, &target.SecretFile)
			case "format":
				dec.oneOf(value, place, notify.Formats, &target.Format)
			case "timeout":
				if dec.duration(value, place, &target.Timeout); target.Timeout <= 0 {
					dec.errorf(value, "%s must be more than 0", place)
				}
			case "retries":
				count := 0
				dec.integer(value, place, 0, &count)
				target.Retries = &count
			}
		})
		target.URL = Secret(address)
		switch {
		case address == "" && target.URLFile == "":
			dec.errorf(key, "%s needs url (such as ${OPS_WEBHOOK}) or url_file", what)
		case address != "" && target.URLFile != "":
			dec.errorf(key, "%s has both url and url_file; give one", what)
		case target.Secret != "" && target.SecretFile != "":
			dec.errorf(key, "%s has both secret and secret_file; give one", what)
		}
		out.Targets = append(out.Targets, target)
	}
}

// notifyRules decodes the rules list.
func (dec *decoder) notifyRules(block *node, out *Notifications) {
	if block.null {
		return
	}
	if block.kind != seqNode {
		dec.errorf(block, "notifications.rules must be a list (- on: [...]), not %s", block.describe())
		return
	}
	for i, item := range block.items {
		what := "notifications.rules[" + strconv.Itoa(i) + "]"
		rule := &NotifyRule{Line: item.line}
		dec.mapping(item, what, notifyRuleKeys, func(field string, value *node) {
			place := what + "." + field
			switch field {
			case "on":
				for _, event := range dec.list(value, place) {
					if !slices.Contains(notify.Events, event) {
						dec.errorf(value, "%s: unknown event %q (events: %s)", place, event, strings.Join(notify.Events, ", "))
						continue
					}
					rule.Events = append(rule.Events, event)
				}
			case "targets":
				rule.Targets = dec.list(value, place)
			case "pipelines":
				rule.Pipelines = dec.list(value, place)
			}
		})
		if item.kind == mapNode && len(rule.Events) == 0 && item.get("on") == nil {
			dec.errorf(item, "%s needs on: a list of events (%s)", what, strings.Join(notify.Events, ", "))
		}
		if item.kind == mapNode && len(rule.Targets) == 0 && item.get("targets") == nil {
			dec.errorf(item, "%s needs targets: a list of target names", what)
		}
		out.Rules = append(out.Rules, rule)
	}
}

// resolveNotifications makes the files of the targets absolute, relative
// to the project folder.
func (cfg *Config) resolveNotifications(root string) {
	for _, target := range cfg.Notifications.Targets {
		if target.URLFile != "" && !filepath.IsAbs(target.URLFile) {
			target.URLFile = filepath.Join(root, target.URLFile)
		}
		if target.SecretFile != "" && !filepath.IsAbs(target.SecretFile) {
			target.SecretFile = filepath.Join(root, target.SecretFile)
		}
	}
}

// writeNotifications writes the notifications block, secrets redacted.
func writeNotifications(out *strings.Builder, notifications Notifications) {
	if len(notifications.Targets) == 0 && len(notifications.Rules) == 0 {
		return
	}
	out.WriteString("notifications:\n")
	if len(notifications.Targets) > 0 {
		out.WriteString("  targets:\n")
	}
	for _, target := range notifications.Targets {
		fmt.Fprintf(out, "    %s:\n", target.Name)
		if target.URL != "" {
			fmt.Fprintf(out, "      url: %s\n", quote(target.URL.String()))
		}
		if target.URLFile != "" {
			fmt.Fprintf(out, "      url_file: %s\n", quote(target.URLFile))
		}
		if target.Secret != "" {
			fmt.Fprintf(out, "      secret: %s\n", quote(target.Secret.String()))
		}
		if target.SecretFile != "" {
			fmt.Fprintf(out, "      secret_file: %s\n", quote(target.SecretFile))
		}
		if target.Format != "" {
			fmt.Fprintf(out, "      format: %s\n", target.Format)
		}
		if target.Timeout > 0 {
			fmt.Fprintf(out, "      timeout: %s\n", formatDuration(target.Timeout))
		}
		if target.Retries != nil {
			fmt.Fprintf(out, "      retries: %d\n", *target.Retries)
		}
	}
	if len(notifications.Rules) > 0 {
		out.WriteString("  rules:\n")
	}
	for _, rule := range notifications.Rules {
		fmt.Fprintf(out, "    - on: [%s]\n", strings.Join(rule.Events, ", "))
		fmt.Fprintf(out, "      targets: [%s]\n", strings.Join(rule.Targets, ", "))
		if len(rule.Pipelines) > 0 {
			quoted := make([]string, len(rule.Pipelines))
			for i, name := range rule.Pipelines {
				quoted[i] = quote(name)
			}
			fmt.Fprintf(out, "      pipelines: [%s]\n", strings.Join(quoted, ", "))
		}
	}
}
