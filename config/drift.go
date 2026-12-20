package config

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// Drift and promotion: the settings saved while `stream serve` runs are an
// operator layer over stream.yaml. The file stays the source of truth, so
// stream says where the saved layer differs from the file (drift) and
// writes the stream.yaml keys that would make the file say the same
// (the patch to promote it). Both compare with the file as the chosen
// target makes it.

// Difference is one setting where the saved layer differs from the file.
type Difference struct {
	// Setting names the setting as the API does: trigger, compute,
	// ingestion.mode, parameters.region and so on.
	Setting string `json:"setting"`
	// File and Saved are the values in effect with the file alone and
	// with the saved layer, as text. An empty File means the file leaves
	// the setting to stream's default.
	File  string `json:"file"`
	Saved string `json:"saved"`
}

// Drift compares a pipeline's saved layer with the file: changed are the
// settings it gives another value, and same the ones it sets to the value
// the file already gives. A layer with no changed setting has no drift.
func (cfg *Config) Drift(pipeline *Pipeline, saved Overrides) (changed []Difference, same []string, err error) {
	file, err := cfg.Effective(pipeline)
	if err != nil {
		return nil, nil, err
	}
	effective, err := cfg.Effective(pipeline, saved)
	if err != nil {
		return nil, nil, err
	}
	before, after := settingTexts(file), settingTexts(effective)
	for _, field := range savedFields(saved) {
		if before[field] == after[field] {
			same = append(same, field)
			continue
		}
		changed = append(changed, Difference{Setting: field, File: before[field], Saved: after[field]})
	}
	return changed, same, nil
}

// savedFields are the settings a layer sets, in the order of
// OverridableFields, with ingestion and parameters field by field.
func savedFields(saved Overrides) []string {
	var out []string
	add := func(field string, set bool) {
		if set {
			out = append(out, field)
		}
	}
	add("trigger", saved.Trigger != nil)
	add("compute", saved.Compute != nil)
	add("parallelism", saved.Parallelism != nil)
	add("refresh_policy", saved.RefreshPolicy != nil)
	add("schema_evolution", saved.SchemaEvolution != nil)
	add("on_violation", saved.OnViolation != nil)
	add("lineage_capture", saved.LineageCapture != nil)
	if ingestion := saved.Ingestion; ingestion != nil {
		add("ingestion.mode", ingestion.Mode != nil)
		add("ingestion.skip_mode", ingestion.SkipMode != nil)
		add("ingestion.chunk_retries", ingestion.ChunkRetries != nil)
		add("ingestion.schema_policy", ingestion.SchemaPolicy != nil)
		add("ingestion.memory_bound", ingestion.MemoryBound != nil)
	}
	for _, name := range slices.Sorted(maps.Keys(saved.Parameters)) {
		out = append(out, "parameters."+name)
	}
	add("timeout", saved.Timeout != nil)
	add("retries", saved.Retries != nil)
	add("priority", saved.Priority != nil)
	add("run_as", saved.RunAs != nil)
	return out
}

// settingTexts writes each setting of an effective pipeline as text, by
// the names savedFields uses.
func settingTexts(pipeline *Pipeline) map[string]string {
	out := map[string]string{
		"trigger":                 pipeline.Trigger.String(),
		"compute":                 pipeline.Compute,
		"parallelism":             strconv.Itoa(pipeline.Parallelism),
		"refresh_policy":          string(pipeline.RefreshPolicy),
		"schema_evolution":        pipeline.SchemaEvolution,
		"on_violation":            pipeline.Expectations.OnViolation,
		"ingestion.mode":          pipeline.Ingestion.Mode,
		"ingestion.skip_mode":     pipeline.Ingestion.SkipMode,
		"ingestion.schema_policy": pipeline.Ingestion.SchemaPolicy,
		"timeout":                 FormatTimeout(pipeline.Timeout),
		"retries":                 retriesText(pipeline.Retries.Spec()),
		"priority":                strconv.Itoa(pipeline.Priority),
		"run_as":                  pipeline.RunAs,
	}
	if pipeline.Lineage.Set {
		out["lineage_capture"] = strconv.FormatBool(pipeline.Lineage.Capture)
	}
	if count := pipeline.Ingestion.ChunkRetries; count != nil {
		out["ingestion.chunk_retries"] = strconv.Itoa(*count)
	}
	if bound := pipeline.Ingestion.MemoryBound; bound > 0 {
		out["ingestion.memory_bound"] = FormatSize(bound)
	}
	for name, value := range pipeline.Parameters {
		out["parameters."+name] = value
	}
	return out
}

// retriesText writes a retry policy as the flow mapping of stream.yaml;
// "" for the zero policy.
func retriesText(spec RetrySpec) string {
	var parts []string
	if spec.Count != nil {
		parts = append(parts, fmt.Sprintf("count: %d", *spec.Count))
	}
	if spec.Backoff != "" {
		parts = append(parts, "backoff: "+spec.Backoff)
	}
	if spec.MaxBackoff != "" {
		parts = append(parts, "max_backoff: "+spec.MaxBackoff)
	}
	if len(spec.Kinds) > 0 {
		parts = append(parts, "on: ["+strings.Join(spec.Kinds, ", ")+"]")
	}
	if len(parts) == 0 {
		return ""
	}
	return "{ " + strings.Join(parts, ", ") + " }"
}

// FormatSize writes a byte count with the largest binary unit that
// divides it, as stream.yaml reads it back: 64MiB, 1GiB, 1000.
func FormatSize(size int64) string {
	for _, unit := range []struct {
		suffix string
		shift  uint
	}{{"TiB", 40}, {"GiB", 30}, {"MiB", 20}, {"KiB", 10}} {
		if size >= 1<<unit.shift && size%(1<<unit.shift) == 0 {
			return strconv.FormatInt(size>>unit.shift, 10) + unit.suffix
		}
	}
	return strconv.FormatInt(size, 10)
}

// Patch is the stream.yaml text that makes the file give a pipeline the
// settings its saved layer gives it: the way to promote saved settings
// into the file.
type Patch struct {
	Pipeline string `json:"pipeline"`
	// Target is the target the patch is for; empty for the file with no
	// target.
	Target string `json:"target,omitempty"`
	// Path are the keys of stream.yaml the settings go under, such as
	// targets, prod, pipelines, ingest. With no target the last one is the
	// pipeline's entry of the pipelines list.
	Path []string `json:"path"`
	// Changed are the settings the patch writes: the drift.
	Changed []Difference `json:"changed"`
	// Keys are the settings alone, as keys of that place; YAML is the
	// same keys under their path, with comments that say where they go.
	// Both are empty when there is no drift.
	Keys string `json:"keys"`
	YAML string `json:"yaml"`
}

// Patch writes the stream.yaml keys that promote a pipeline's saved layer
// into the file for the chosen target: only the settings that drift.
// Under a target the keys go in targets.<target>.pipelines.<pipeline>,
// where parameters merge name by name; with no target they go in the
// pipeline's entry, whose parameters mapping is written whole, because an
// entry has one.
func (cfg *Config) Patch(pipeline *Pipeline, saved Overrides) (*Patch, error) {
	changed, _, err := cfg.Drift(pipeline, saved)
	if err != nil {
		return nil, err
	}
	out := &Patch{Pipeline: pipeline.Name, Target: cfg.Target, Changed: changed}
	if out.Changed == nil {
		out.Changed = []Difference{}
	}
	if cfg.Target != "" {
		out.Path = []string{"targets", cfg.Target, "pipelines", pipeline.Name}
	} else {
		out.Path = []string{"pipelines", pipeline.Name}
	}
	if len(changed) == 0 {
		return out, nil
	}
	file, err := cfg.Effective(pipeline)
	if err != nil {
		return nil, err
	}
	drifted := map[string]bool{}
	for _, difference := range changed {
		drifted[difference.Setting] = true
	}
	out.Keys = patchKeys(saved, drifted, file, cfg.Target == "")

	var text strings.Builder
	indent := func(keys, pad string) {
		for line := range strings.SplitSeq(strings.TrimSuffix(keys, "\n"), "\n") {
			text.WriteString(pad + line + "\n")
		}
	}
	if cfg.Target != "" {
		fmt.Fprintf(&text, "# The saved settings of pipeline %s that differ from stream.yaml for target %s.\n", pipeline.Name, cfg.Target)
		text.WriteString("# Merge them into stream.yaml: each key replaces the same key of the target,\n")
		text.WriteString("# and parameters merge name by name. Then reset the saved settings.\n")
		fmt.Fprintf(&text, "targets:\n  %s:\n    pipelines:\n      %s:\n", cfg.Target, patchName(pipeline.Name))
		indent(out.Keys, "        ")
	} else {
		fmt.Fprintf(&text, "# The saved settings of pipeline %s that differ from stream.yaml.\n", pipeline.Name)
		text.WriteString("# Merge them into the pipeline's entry: each key replaces the same key of\n")
		text.WriteString("# the entry. Then reset the saved settings.\n")
		if cfg.FolderDiscovery() {
			text.WriteString("# stream.yaml has no pipelines key, so its pipelines come from the folders:\n")
			text.WriteString("# a pipelines key turns that off. A target's pipelines key does not.\n")
		}
		fmt.Fprintf(&text, "pipelines:\n  - name: %s\n", patchName(pipeline.Name))
		if cfg.FolderDiscovery() {
			sql := make([]string, len(pipeline.SQL))
			for i, entry := range pipeline.SQL {
				sql[i] = quote(entry)
			}
			fmt.Fprintf(&text, "    sql: [%s]\n", strings.Join(sql, ", "))
		}
		indent(out.Keys, "    ")
	}
	out.YAML = text.String()
	return out, nil
}

// patchName writes a pipeline name as a key or value, quoted only when it
// needs to be.
func patchName(name string) string {
	for _, char := range name {
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '_' || char == '-') {
			return quote(name)
		}
	}
	return name
}

// patchKeys writes the drifted settings of a saved layer as stream.yaml
// keys. wholeParameters writes every parameter of the file with the saved
// values over it, for an entry whose parameters mapping the keys replace.
func patchKeys(saved Overrides, drifted map[string]bool, file *Pipeline, wholeParameters bool) string {
	var text strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&text, format+"\n", args...) }
	if drifted["trigger"] {
		trigger, _ := saved.Trigger.Trigger() // Effective checked it
		line("trigger: %s", triggerYAML(trigger.Spec()))
	}
	if drifted["compute"] {
		line("compute: %s", quote(*saved.Compute))
	}
	if drifted["parallelism"] {
		line("parallelism: %d", *saved.Parallelism)
	}
	if drifted["refresh_policy"] {
		line("refresh_policy: %s", *saved.RefreshPolicy)
	}
	if drifted["schema_evolution"] {
		line("schema_evolution: %s", *saved.SchemaEvolution)
	}
	if drifted["on_violation"] {
		line("expectations:\n  on_violation: %s", *saved.OnViolation)
	}
	if drifted["lineage_capture"] {
		line("lineage: { capture: %t }", *saved.LineageCapture)
	}
	if ingestion := saved.Ingestion; ingestion != nil {
		var keys []string
		if drifted["ingestion.mode"] {
			keys = append(keys, "  mode: "+*ingestion.Mode)
		}
		if drifted["ingestion.skip_mode"] {
			keys = append(keys, "  skip_mode: "+*ingestion.SkipMode)
		}
		if drifted["ingestion.chunk_retries"] {
			keys = append(keys, "  chunk_retries: "+strconv.Itoa(*ingestion.ChunkRetries))
		}
		if drifted["ingestion.schema_policy"] {
			keys = append(keys, "  schema_policy: "+*ingestion.SchemaPolicy)
		}
		if drifted["ingestion.memory_bound"] {
			bound := strings.TrimSpace(*ingestion.MemoryBound)
			if bound == "" {
				bound = "0" // automatic sizing
			}
			keys = append(keys, "  memory_bound: "+bound)
		}
		if len(keys) > 0 {
			line("ingestion:\n%s", strings.Join(keys, "\n"))
		}
	}
	parameters := map[string]string{}
	for name, value := range saved.Parameters {
		if drifted["parameters."+name] {
			parameters[name] = value
		}
	}
	if len(parameters) > 0 {
		if wholeParameters {
			for name, value := range file.Parameters {
				if _, set := parameters[name]; !set && !strings.HasPrefix(name, ReservedParameterPrefix) {
					parameters[name] = value
				}
			}
		}
		line("parameters:")
		for _, name := range slices.Sorted(maps.Keys(parameters)) {
			// A declared type is written with the value, so the key keeps
			// it wherever it is put.
			if kind := file.ParameterTypes[name]; kind != "" && kind != TypeString {
				line("  %s: { type: %s, default: %s }", name, kind, quote(parameters[name]))
				continue
			}
			line("  %s: %s", name, quote(parameters[name]))
		}
	}
	if drifted["timeout"] {
		timeout := strings.TrimSpace(*saved.Timeout)
		if timeout == "" {
			timeout = "0"
		}
		line("timeout: %s", timeout)
	}
	if drifted["retries"] {
		text := retriesText(*saved.Retries)
		if text == "" {
			text = "{}"
		}
		line("retries: %s", text)
	}
	if drifted["priority"] {
		line("priority: %d", *saved.Priority)
	}
	if drifted["run_as"] {
		line("run_as: %s", *saved.RunAs)
	}
	return text.String()
}

// triggerYAML writes a trigger as stream.yaml takes it.
func triggerYAML(trigger TriggerSpec) string {
	switch trigger.Kind {
	case string(TriggerEvery):
		return "{ every: " + trigger.Every + " }"
	case string(TriggerOnArrival):
		switch {
		case trigger.Every == "" && trigger.Settle == "":
			return "on_arrival"
		case trigger.Settle == "":
			return "{ on_arrival: " + trigger.Every + " }"
		case trigger.Every == "":
			return "{ on_arrival: 250ms, settle: " + trigger.Settle + " }"
		}
		return "{ on_arrival: " + trigger.Every + ", settle: " + trigger.Settle + " }"
	case string(TriggerCron):
		if trigger.Timezone != "" {
			return "{ cron: " + quote(trigger.Cron) + ", timezone: " + quote(trigger.Timezone) + " }"
		}
		return "{ cron: " + quote(trigger.Cron) + " }"
	}
	return trigger.Kind
}
