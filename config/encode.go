package config

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/freshness"
)

// YAML writes the effective config, with every default filled in, in the
// format Parse reads. Secrets are written as "<redacted>", which Parse
// rejects, so the output is for display; everything else round-trips. Pipelines found from the
// folder layout are written as a pipelines list. The chosen target is
// already merged in: a comment names it, and the output has no targets
// key.
func (cfg *Config) YAML() []byte {
	var b strings.Builder
	w := func(indent int, key, value string) {
		fmt.Fprintf(&b, "%s%s: %s\n", strings.Repeat("  ", indent), key, value)
	}
	section := func(key string) { fmt.Fprintf(&b, "%s:\n", key) }
	secret := func(s Secret) string { return quote(s.String()) }

	switch {
	case cfg.Target != "":
		fmt.Fprintf(&b, "# The file with target %s merged in (targets: %s).\n", cfg.Target, strings.Join(cfg.Targets, ", "))
	case len(cfg.Targets) > 0:
		fmt.Fprintf(&b, "# The file with no target (targets: %s).\n", strings.Join(cfg.Targets, ", "))
	}

	if cfg.Name != "" {
		w(0, "name", quote(cfg.Name))
	}
	w(0, "storage", quote(cfg.Storage))
	w(0, "checkpoints", quote(cfg.Checkpoints))
	w(0, "memory_limit", strconv.FormatInt(cfg.MemoryLimit, 10))
	if cfg.SavedSettings != "" {
		w(0, "saved_settings", cfg.SavedSettings)
	}
	if !cfg.S3.IsZero() {
		section("s3")
		w(1, "endpoint", quote(cfg.S3.Endpoint))
		w(1, "region", quote(cfg.S3.Region))
		w(1, "path_style", strconv.FormatBool(cfg.S3.PathStyle))
		w(1, "access_key_id", quote(cfg.S3.AccessKeyID))
		if cfg.S3.SecretAccessKey != "" {
			w(1, "secret_access_key", secret(cfg.S3.SecretAccessKey))
		}
		if cfg.S3.SessionToken != "" {
			w(1, "session_token", secret(cfg.S3.SessionToken))
		}
	}
	section("server")
	w(1, "address", quote(cfg.Server.Address))
	w(1, "dashboard", strconv.FormatBool(cfg.Server.Dashboard))
	w(1, "metrics", strconv.FormatBool(cfg.Server.Metrics))
	w(1, "auth_token", secret(cfg.Server.AuthToken))
	if len(cfg.Server.Tokens) > 0 {
		fmt.Fprintf(&b, "  tokens:\n")
		for _, named := range cfg.Server.Tokens {
			if named.Role == DefaultRole && len(named.Pipelines) == 0 {
				w(2, named.Name, secret(named.Token))
				continue
			}
			access := "{token: " + secret(named.Token) + ", role: " + string(named.Role)
			if len(named.Pipelines) > 0 {
				quoted := make([]string, len(named.Pipelines))
				for index, pipeline := range named.Pipelines {
					quoted[index] = quote(pipeline)
				}
				access += ", pipelines: [" + strings.Join(quoted, ", ") + "]"
			}
			w(2, named.Name, access+"}")
		}
	}
	w(1, "allow_unauthenticated", strconv.FormatBool(cfg.Server.AllowUnauthenticated))
	w(1, "shutdown_grace", formatDuration(cfg.Server.ShutdownGrace))
	section("history")
	w(1, "max_updates", strconv.Itoa(cfg.History.MaxUpdates))
	w(1, "retention", formatDuration(cfg.History.Retention))
	w(1, "settings_versions", strconv.Itoa(cfg.History.SettingsVersions))
	section("log")
	w(1, "level", cfg.Log.Level)
	w(1, "format", cfg.Log.Format)
	section("freshness")
	w(1, "check", formatDuration(cfg.Freshness.Check))
	if cfg.Secrets.File != "" {
		section("secrets")
		w(1, "file", quote(cfg.Secrets.File))
	}
	if len(cfg.Identities) > 0 {
		section("identities")
		for _, identity := range cfg.Identities {
			fmt.Fprintf(&b, "  %s:\n", identity.Name)
			if identity.Description != "" {
				w(2, "description", quote(identity.Description))
			}
			for _, list := range []struct {
				key     string
				entries []string
			}{{"secrets", identity.Secrets}, {"storage", identity.Storage}} {
				quoted := make([]string, len(list.entries))
				for index, entry := range list.entries {
					quoted[index] = quote(entry)
				}
				w(2, list.key, "["+strings.Join(quoted, ", ")+"]")
			}
		}
	}
	writeNotifications(&b, cfg.Notifications)
	if len(cfg.Compute) > 0 {
		section("compute")
		for _, pool := range cfg.Compute {
			fmt.Fprintf(&b, "  %s:\n", pool.Name)
			if pool.Description != "" {
				w(2, "description", quote(pool.Description))
			}
			w(2, "parallelism", strconv.Itoa(pool.Parallelism))
			if pool.MemoryBound != 0 {
				w(2, "memory_bound", strconv.FormatInt(pool.MemoryBound, 10))
			}
			w(2, "max_concurrent_updates", strconv.Itoa(pool.MaxConcurrentUpdates))
		}
	}
	writeMaintenance(&b, cfg.Maintenance)
	section("defaults")
	writeSettings(&b, 1, cfg.Defaults)
	if len(cfg.Pipelines) > 0 {
		section("pipelines")
		for _, p := range cfg.Pipelines {
			fmt.Fprintf(&b, "  - name: %s\n", quote(p.Name))
			sql := make([]string, len(p.SQL))
			for i, s := range p.SQL {
				sql[i] = quote(s)
			}
			w(2, "sql", "["+strings.Join(sql, ", ")+"]")
			writeSettings(&b, 2, p.Settings)
		}
	}
	return []byte(b.String())
}

func writeSettings(b *strings.Builder, indent int, s Settings) {
	pad := strings.Repeat("  ", indent)
	var trig string
	switch s.Trigger.Kind {
	case TriggerEvery:
		trig = "{ every: " + formatDuration(s.Trigger.Every) + " }"
	case TriggerOnArrival:
		trig = "{ on_arrival: " + formatDuration(s.Trigger.Every)
		if s.Trigger.Settle > 0 {
			trig += ", settle: " + formatDuration(s.Trigger.Settle)
		}
		trig += " }"
	case TriggerCron:
		trig = "{ cron: " + quote(s.Trigger.Cron)
		if s.Trigger.Timezone != "" {
			trig += ", timezone: " + quote(s.Trigger.Timezone)
		}
		trig += " }"
	default:
		trig = string(s.Trigger.Kind)
	}
	if s.Compute != "" {
		fmt.Fprintf(b, "%scompute: %s\n", pad, s.Compute)
	}
	if names := parameterNames(s); len(names) > 0 {
		fmt.Fprintf(b, "%sparameters:\n", pad)
		for _, name := range names {
			value, set := s.Parameters[name]
			kind, typed := s.ParameterTypes[name]
			switch {
			case typed && set:
				fmt.Fprintf(b, "%s  %s: { type: %s, default: %s }\n", pad, name, kind, quote(value))
			case typed:
				fmt.Fprintf(b, "%s  %s: { type: %s }\n", pad, name, kind)
			default:
				fmt.Fprintf(b, "%s  %s: %s\n", pad, name, quote(value))
			}
		}
	}
	fmt.Fprintf(b, "%strigger: %s\n", pad, trig)
	fmt.Fprintf(b, "%sparallelism: %d\n", pad, s.Parallelism)
	fmt.Fprintf(b, "%srefresh_policy: %s\n", pad, s.RefreshPolicy)
	fmt.Fprintf(b, "%sschema_evolution: %s\n", pad, s.SchemaEvolution)
	fmt.Fprintf(b, "%sexpectations:\n%s  on_violation: %s\n", pad, pad, s.Expectations.OnViolation)
	writeIngestion(b, pad, s.Ingestion)
	writeBudget(b, pad, s.Budget)
	writeFreshness(b, pad, s.Freshness)
	if s.Lineage.Set {
		fmt.Fprintf(b, "%slineage: { capture: %t }\n", pad, s.Lineage.Capture)
	}
	writeOperations(b, pad, s)
}

func writeIngestion(out *strings.Builder, pad string, options Ingestion) {
	if options == (Ingestion{}) {
		return
	}
	fmt.Fprintf(out, "%singestion:\n", pad)
	if options.Mode != "" {
		fmt.Fprintf(out, "%s  mode: %s\n", pad, options.Mode)
	}
	if options.SkipMode != "" {
		fmt.Fprintf(out, "%s  skip_mode: %s\n", pad, options.SkipMode)
	}
	if options.ChunkRetries != nil {
		fmt.Fprintf(out, "%s  chunk_retries: %d\n", pad, *options.ChunkRetries)
	}
	if options.SchemaPolicy != "" {
		fmt.Fprintf(out, "%s  schema_policy: %s\n", pad, options.SchemaPolicy)
	}
	if options.MemoryBound != 0 {
		fmt.Fprintf(out, "%s  memory_bound: %d\n", pad, options.MemoryBound)
	}
}

// writeBudget writes a budget back as the mapping the decoder reads, with
// every field spelled out: a value this file leaves out is one its reader
// has to go and look up.
func writeBudget(out *strings.Builder, pad string, declared budget.Budget) {
	if declared.IsZero() {
		return
	}
	fmt.Fprintf(out, "%sbudget:\n", pad)
	for _, limit := range declared.Limits {
		fmt.Fprintf(out, "%s  %s: { limit: %s, window: %s, action: %s, warn_at: %s",
			pad, limit.Dimension, budget.Format(limit.Dimension.Unit(), limit.Value),
			limit.Window, limit.Action, budget.FormatRatio(limit.WarnRatio))
		if limit.AutoResume {
			out.WriteString(", auto_resume: true")
		}
		out.WriteString(" }\n")
	}
}

// writeFreshness writes a pipeline's freshness block, and nothing at all
// when the pipeline declares none.
func writeFreshness(out *strings.Builder, pad string, declaration freshness.Declaration) {
	if !declaration.Declared() {
		return
	}
	fmt.Fprintf(out, "%sfreshness:\n", pad)
	if declaration.Bounded() {
		fmt.Fprintf(out, "%s  measure: %s\n", pad, declaration.Of())
		if declaration.WarnAfter > 0 {
			fmt.Fprintf(out, "%s  warn_after: %s\n", pad, formatDuration(declaration.WarnAfter))
		}
		fmt.Fprintf(out, "%s  error_after: %s\n", pad, formatDuration(declaration.ErrorAfter))
	}
	if declaration.EventColumn != "" {
		fmt.Fprintf(out, "%s  event_column: %s\n", pad, quote(declaration.EventColumn))
	}
	if declaration.Mode != freshness.ModeNone {
		fmt.Fprintf(out, "%s  mode: %s\n", pad, declaration.Mode)
	}
	if declaration.Every > 0 {
		fmt.Fprintf(out, "%s  every: %s\n", pad, formatDuration(declaration.Every))
	}
	if declaration.Unachievable != "" {
		fmt.Fprintf(out, "%s  unachievable: %s\n", pad, declaration.Unachievable)
	}
}

// quote writes s as a double-quoted scalar that Parse reads back as s,
// with "${" escaped so that it is not expanded.
func quote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"' || r == '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\t':
			b.WriteString(`\t`)
		case r < ' ' || r == 0x7f:
			fmt.Fprintf(&b, `\x%02x`, r)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return strings.ReplaceAll(b.String(), "${", "$${")
}

// parameterNames returns the parameters that have a value or a declared
// type, sorted.
func parameterNames(settings Settings) []string {
	names := slices.Collect(maps.Keys(settings.Parameters))
	for name := range settings.ParameterTypes {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}
