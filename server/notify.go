package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/internal/secrets"
	"github.com/uhstray-io/stream/notify"
)

// Notifications gives the server webhook targets and the rules that pick
// what each gets (stream.yaml's notifications). The scheduler sends
// update_failed, freshness, budget_held and maintenance notices; the
// settings API sends settings_changed. A delivery that fails or is
// dropped is an event (notification_failed, notification_dropped) and
// counts in stream_notifications_total.
func Notifications(targets []notify.Target, rules []notify.Rule) Option {
	return func(settings *serverConfig) {
		settings.notifyTargets = append(settings.notifyTargets, targets...)
		settings.notifyRules = append(settings.notifyRules, rules...)
	}
}

// startNotifier builds the notifier of the configured targets, or none.
func (srv *Server) startNotifier() (*notify.Notifier, error) {
	if len(srv.cfg.notifyTargets) == 0 && len(srv.cfg.notifyRules) == 0 {
		return nil, nil
	}
	return notify.New(srv.cfg.name, srv.cfg.notifyTargets, srv.cfg.notifyRules, notify.OnResult(srv.notified))
}

// notified records the outcome of one delivery.
func (srv *Server) notified(result notify.Result) {
	srv.met.Notifications.With(result.Target, result.Notice.Event, result.Outcome).Inc()
	if result.Outcome == notify.Delivered {
		return
	}
	message := fmt.Sprintf("the %s notice to target %s was %s", result.Notice.Event, result.Target, result.Outcome)
	if result.Attempts > 1 {
		message += fmt.Sprintf(" after %d attempts", result.Attempts)
	}
	if result.Err != nil {
		message += ": " + result.Err.Error()
	}
	srv.rec.ServiceEvent(result.Notice.Pipeline, "notification_"+result.Outcome, "warn", message)
	srv.cfg.log.Warn("server: notification "+result.Outcome, "target", result.Target, "event", result.Notice.Event,
		"pipeline", result.Notice.Pipeline, "error", result.Err)
}

// closeNotifier delivers what is queued, for up to 10 seconds, after the
// service stopped.
func (srv *Server) closeNotifier(ctx context.Context) {
	if srv.notifier == nil {
		return
	}
	closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := srv.notifier.Close(closing); err != nil {
		srv.cfg.log.Warn("server: notices were still queued when the service stopped", "error", err)
	}
}

// notifySettings sends the settings_changed notice of a saved change.
func (srv *Server) notifySettings(plan *settingsPlan, message string) {
	if srv.notifier == nil {
		return
	}
	fields := changedFields(plan.previous, plan.overrides)
	details := map[string]any{"settings_hash": plan.result.SettingsHash, "fields": fields,
		"definition_changed": plan.result.DefinitionChanged, "full_refresh": plan.fullRefresh,
		"history_version": plan.entry, "action": plan.meta.action}
	if plan.meta.actor != "" {
		details["actor"] = plan.meta.actor
	}
	if plan.meta.restores > 0 {
		details["restores"] = plan.meta.restores
	}
	if plan.meta.reason != "" {
		details["reason"] = plan.meta.reason
	}
	srv.notifier.Send(notify.Notice{Event: notify.SettingsChanged, Level: "info", Pipeline: plan.name, Message: message,
		Details: details})
}

// changedFields lists the fields of the saved layer that differ between
// two versions, as the API names them. Values are left out: a parameter
// may hold something a webhook should not see.
func changedFields(before, after config.Overrides) []string {
	flat := func(overrides config.Overrides) map[string]string {
		out := map[string]string{}
		data, _ := json.Marshal(overrides)
		var fields map[string]json.RawMessage
		_ = json.Unmarshal(data, &fields)
		for field, value := range fields {
			if field != "parameters" {
				out[field] = string(value)
			}
		}
		for name, value := range overrides.Parameters {
			out["parameters."+name] = value
		}
		return out
	}
	old, next := flat(before), flat(after)
	var changed []string
	for _, field := range slices.Sorted(maps.Keys(next)) {
		if value, found := old[field]; !found || value != next[field] {
			changed = append(changed, field)
		}
	}
	for _, field := range slices.Sorted(maps.Keys(old)) {
		if _, found := next[field]; !found {
			changed = append(changed, field)
		}
	}
	slices.Sort(changed)
	return changed
}

// notificationsOf converts a config's notifications for the server,
// reading the files that hold URLs and secrets, and the values of
// {{secret:name}} references from vault. A rule that names a pipeline the
// config does not run is an error.
func notificationsOf(cfg *config.Config, names []string, vault *secrets.Store) ([]notify.Target, []notify.Rule, error) {
	var targets []notify.Target
	for _, declared := range cfg.Notifications.Targets {
		target, err := declared.Notifier()
		if err != nil {
			return nil, nil, err
		}
		resolve := func(text *string, field string) error {
			name, reference := config.SecretReference(*text)
			if !reference {
				return nil
			}
			value, err := vault.Value(name)
			if err != nil {
				return fmt.Errorf("notifications.targets.%s.%s: %w", declared.Name, field, err)
			}
			*text = value
			return nil
		}
		if err := errors.Join(resolve(&target.URL, "url"), resolve(&target.Secret, "secret")); err != nil {
			return nil, nil, err
		}
		targets = append(targets, target)
	}
	rules := cfg.Notifications.NotifyRules()
	for i, rule := range rules {
		for _, name := range rule.Pipelines {
			if !slices.Contains(names, name) {
				return nil, nil, fmt.Errorf("notifications.rules[%d].pipelines: unknown pipeline %q (pipelines: %v)", i, name, names)
			}
		}
	}
	return targets, rules, nil
}
