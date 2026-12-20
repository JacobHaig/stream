package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Targets let one stream.yaml describe the same project in several
// environments, such as dev and prod:
//
//	storage: ./_lake
//	targets:
//	  prod:
//	    storage: s3://lake/shop
//	    saved_settings: refuse
//	    compute:
//	      large: { max_concurrent_updates: 4 }
//	    defaults:
//	      trigger: { every: 1m }
//	    pipelines:
//	      ingest:
//	        parameters: { region: eu }
//
// A target changes the file in place: its keys are put over the same keys
// of the file. See ADR-0032 for the rules, and Option for how a command
// chooses a target.

// TargetEnv is the environment variable that chooses a target when the
// command does not (Load, Discover and ForService read it; Parse does not).
const TargetEnv = "STREAM_TARGET"

// The values of saved_settings.
const (
	// SavedSettingsAllow lets `stream serve` save settings over the file.
	SavedSettingsAllow = "allow"
	// SavedSettingsRefuse makes the file the only source of settings:
	// the server refuses to save settings, and saved settings found under
	// the checkpoints do not apply.
	SavedSettingsRefuse = "refuse"
)

// SavedSettingsPolicies are the values saved_settings takes.
var SavedSettingsPolicies = []string{SavedSettingsAllow, SavedSettingsRefuse}

// targetKeys are the keys a target may set: every key of the file but the
// project's name and the targets themselves. A target's pipelines key is a
// mapping of pipeline names to settings, not a list: a target changes the
// settings of the pipelines the file has, and cannot add, remove or
// re-point one.
var targetKeys = []string{"storage", "checkpoints", "memory_limit", "s3", "server", "history", "log",
	"freshness", "secrets", "identities", "notifications", "compute", "maintenance", "saved_settings", "defaults", "pipelines"}

// Option changes how Load, Discover, ForService and Parse read a config.
type Option func(*loadOptions)

type loadOptions struct {
	target    string
	targetSet bool
}

// WithTarget chooses the target of the file to apply. The empty name
// applies the file as written, even when STREAM_TARGET is set. Without
// this option, Load, Discover and ForService use STREAM_TARGET, and Parse
// applies no target.
func WithTarget(name string) Option {
	return func(options *loadOptions) { options.target, options.targetSet = name, true }
}

func optionsOf(given []Option) loadOptions {
	var out loadOptions
	for _, option := range given {
		option(&out)
	}
	return out
}

// targetName returns the target that options choose, reading
// STREAM_TARGET with lookup when they choose none and fromEnv is set.
func (options loadOptions) targetName(lookup func(string) (string, bool), fromEnv bool) string {
	if options.targetSet {
		return strings.TrimSpace(options.target)
	}
	if fromEnv {
		if name, found := lookup(TargetEnv); found {
			return strings.TrimSpace(name)
		}
	}
	return ""
}

// CheckTargetName checks the name of a target: letters, digits, "_" and
// "-", starting with a letter.
func CheckTargetName(name string) error {
	if name == "" {
		return errors.New("a target needs a name")
	}
	for i, char := range name {
		letter := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z'
		if !letter && (i == 0 || !(char >= '0' && char <= '9' || char == '_' || char == '-')) {
			return fmt.Errorf("target name %q must start with a letter and hold only letters, digits, _ and -", name)
		}
	}
	return nil
}

// pipelineOverlay is the pipelines key of the chosen target, kept for the
// pipelines that folder discovery finds after Parse.
type pipelineOverlay struct {
	target    string
	file      string
	lookup    func(string) (string, bool)
	pipelines map[string]*node
	order     []string
}

// chosenTarget is the target the decoder applies: its name, its node, and
// the pipelines key it holds.
type chosenTarget struct {
	name      string
	block     *node
	pipelines *node
}

// targetBlock returns the node of the chosen target, or nil.
func targetBlock(chosen *chosenTarget) *node {
	if chosen == nil {
		return nil
	}
	return chosen.block
}

// targets checks every target of the file and returns the root with the
// chosen one put over it, and the chosen target (nil for none). The
// target's defaults and pipelines are not merged here: the decoder puts
// them over the file's own after it decodes them, by the rules of a
// pipeline over the defaults.
func (dec *decoder) targets(root *node, cfg *Config, name string) (*node, *chosenTarget) {
	var block *node
	if root.kind == mapNode {
		block = root.get("targets")
	}
	if block == nil || block.null {
		if name != "" {
			dec.errorf(root, "target %q: the file has no targets; add a targets key, or unset %s and --target", name, TargetEnv)
		}
		return root, nil
	}
	if block.kind != mapNode {
		dec.errorf(block, "targets must be a mapping of target names to keys of the file, such as prod: { storage: s3://lake }, not %s", block.describe())
		return root, nil
	}
	pipelineNames := filePipelineNames(root, dec.lookup)
	var chosen *chosenTarget
	for i, key := range block.keys {
		target, entry := key.value, block.vals[i]
		if err := CheckTargetName(target); err != nil {
			dec.errorf(key, "targets: %v", err)
			continue
		}
		cfg.Targets = append(cfg.Targets, target)
		pipelines := dec.checkTarget(target, entry, pipelineNames)
		if target == name {
			chosen = &chosenTarget{name: target, block: entry, pipelines: pipelines}
		}
	}
	if name == "" {
		return root, nil
	}
	if chosen == nil {
		if err := CheckTargetName(name); err != nil {
			dec.errorf(block, "%v", err)
		} else {
			dec.errorf(block, "unknown target %q (targets: %s)", name, strings.Join(cfg.Targets, ", "))
		}
		return root, nil
	}
	cfg.Target = name
	if chosen.block.null || chosen.block.kind != mapNode {
		return root, chosen
	}
	return overlayRoot(root, chosen.block), chosen
}

// checkTarget checks the keys of one target, and returns its pipelines
// key, or nil. pipelineNames are the names of the file's pipelines; nil
// when the file finds them from the folder layout.
func (dec *decoder) checkTarget(target string, entry *node, pipelineNames []string) *node {
	what := "targets." + target
	if entry.null {
		return nil
	}
	if entry.kind != mapNode {
		dec.errorf(entry, "%s must be a mapping of keys of the file, such as storage: s3://lake, not %s", what, entry.describe())
		return nil
	}
	var pipelines *node
	for i, key := range entry.keys {
		switch {
		case key.value == "name":
			dec.errorf(key, "%s.name: a target cannot rename the project; every target runs the same project", what)
		case key.value == "targets":
			dec.errorf(key, "%s.targets: a target cannot hold targets", what)
		case !slices.Contains(targetKeys, key.value):
			msg := fmt.Sprintf("unknown key %q in %s", key.value, what)
			if hint := suggest(key.value, targetKeys); hint != "" {
				msg += fmt.Sprintf("; did you mean %q?", hint)
			} else {
				msg += fmt.Sprintf(" (a target takes: %s)", strings.Join(targetKeys, ", "))
			}
			dec.errorf(key, "%s", msg)
		case key.value == "pipelines":
			pipelines = entry.vals[i]
			dec.checkTargetPipelines(what+".pipelines", pipelines, pipelineNames)
		}
	}
	return pipelines
}

// checkTargetPipelines checks a target's pipelines key: a mapping of the
// file's pipeline names to settings.
func (dec *decoder) checkTargetPipelines(what string, block *node, pipelineNames []string) {
	if block.null {
		return
	}
	if block.kind != mapNode {
		dec.errorf(block, "%s must be a mapping of pipeline names to settings, such as ingest: { trigger: { every: 1m } }, not %s; "+
			"a target changes the settings of the file's pipelines and cannot list new ones", what, block.describe())
		return
	}
	for i, key := range block.keys {
		pipeline, settings := key.value, block.vals[i]
		where := what + "." + pipeline
		if pipelineNames != nil && !slices.Contains(pipelineNames, pipeline) {
			msg := fmt.Sprintf("%s: the file has no pipeline %q", what, pipeline)
			if hint := suggest(pipeline, pipelineNames); hint != "" {
				msg += fmt.Sprintf("; did you mean %q?", hint)
			} else {
				msg += fmt.Sprintf(" (pipelines: %s)", strings.Join(pipelineNames, ", "))
			}
			dec.errorf(key, "%s", msg)
			continue
		}
		if settings.null {
			continue
		}
		if settings.kind != mapNode {
			dec.errorf(settings, "%s must be a mapping of settings, not %s", where, settings.describe())
			continue
		}
		for _, setting := range settings.keys {
			if setting.value == "name" || setting.value == "sql" {
				dec.errorf(setting, "%s.%s: a target cannot rename a pipeline or change its SQL; it changes settings only", where, setting.value)
			}
		}
	}
}

// filePipelineNames returns the names of the pipelines of the file's
// pipelines key, as the decoder will name them; nil when there is no such
// key (the pipelines come from the folder layout).
func filePipelineNames(root *node, lookup func(string) (string, bool)) []string {
	if root.kind != mapNode {
		return nil
	}
	block := root.get("pipelines")
	if block == nil || block.kind != seqNode {
		return nil
	}
	names := []string{}
	for _, item := range block.items {
		if name := itemName(item, lookup); name != "" {
			names = append(names, name)
		}
	}
	return names
}

// itemName is the name of one entry of the pipelines list: its name key,
// or else its first sql entry without .sql.
func itemName(item *node, lookup func(string) (string, bool)) string {
	if item.kind != mapNode {
		return ""
	}
	text := func(value *node) string {
		if value == nil || value.kind != scalarNode || value.null {
			return ""
		}
		expanded, err := expandEnv(value.value, lookup)
		if err != nil {
			return value.value
		}
		return expanded
	}
	if name := text(item.get("name")); name != "" {
		return name
	}
	sql := item.get("sql")
	if sql != nil && sql.kind == seqNode && len(sql.items) > 0 {
		sql = sql.items[0]
	}
	if entry := text(sql); entry != "" {
		return defaultName(entry)
	}
	return ""
}

// overlayRoot returns the root with a target's keys put over it, except
// defaults and pipelines, which the decoder applies itself.
func overlayRoot(root, target *node) *node {
	out := &node{kind: mapNode, line: root.line, col: root.col}
	for i, key := range root.keys {
		value := root.vals[i]
		if key.value != "defaults" && key.value != "pipelines" {
			value = overlay(value, target.get(key.value), []string{key.value})
		}
		out.keys = append(out.keys, key)
		out.vals = append(out.vals, value)
	}
	for i, key := range target.keys {
		// checkTarget reports a key a target may not set.
		if key.value == "defaults" || key.value == "pipelines" || !slices.Contains(targetKeys, key.value) || root.get(key.value) != nil {
			continue
		}
		out.keys = append(out.keys, key)
		out.vals = append(out.vals, target.vals[i])
	}
	return out
}

// overlay puts top over base: two mappings merge key by key, and any other
// value replaces base whole. An empty value in the target changes nothing.
// server.tokens replaces whole, so that a target never keeps a token of
// another environment by accident.
func overlay(base, top *node, path []string) *node {
	switch {
	case top == nil || top.null:
		return base
	case base == nil || base.null:
		return top
	case base.kind != mapNode || top.kind != mapNode:
		return top
	case slices.Equal(path, []string{"server", "tokens"}):
		return top
	}
	out := &node{kind: mapNode, line: base.line, col: base.col}
	for i, key := range base.keys {
		out.keys = append(out.keys, key)
		out.vals = append(out.vals, overlay(base.vals[i], top.get(key.value), append(slices.Clip(path), key.value)))
	}
	for i, key := range top.keys {
		if base.get(key.value) == nil {
			out.keys = append(out.keys, key)
			out.vals = append(out.vals, top.vals[i])
		}
	}
	return out
}

// targetPipelines puts the chosen target's pipeline settings over the
// pipelines the file lists. With no pipelines key, it keeps them for
// folder discovery.
func (dec *decoder) targetPipelines(chosen *chosenTarget, cfg *Config) {
	if chosen == nil || chosen.pipelines == nil || chosen.pipelines.kind != mapNode {
		return
	}
	block := chosen.pipelines
	if cfg.discover {
		cfg.overlay = &pipelineOverlay{target: chosen.name, file: dec.file, lookup: dec.lookup, pipelines: map[string]*node{}}
		for i, key := range block.keys {
			cfg.overlay.pipelines[key.value] = block.vals[i]
			cfg.overlay.order = append(cfg.overlay.order, key.value)
		}
		return
	}
	for i, key := range block.keys {
		pipeline := cfg.Pipeline(key.value)
		if pipeline == nil {
			continue // checkTargetPipelines reported it
		}
		dec.targetSettings(block.vals[i], "targets."+chosen.name+".pipelines."+key.value, &pipeline.Settings)
	}
}

// targetSettings puts a target's settings over settings, with the rules
// of a pipeline's settings over the defaults. A target can neither
// rename a pipeline nor change its SQL; checkTargetPipelines reports
// those keys.
func (dec *decoder) targetSettings(block *node, what string, settings *Settings) {
	if block.null || block.kind != mapNode {
		return
	}
	dec.mapping(block, what, append([]string{"name", "sql"}, settingKeys...), func(key string, value *node) {
		if key == "name" || key == "sql" {
			return
		}
		dec.setting(key, value, what, settings)
	})
}

// applyOverlay puts the target's pipeline settings over the pipelines
// that folder discovery found, and reports a name that matches none.
func (cfg *Config) applyOverlay() error {
	overlay := cfg.overlay
	if overlay == nil {
		return nil
	}
	dec := &decoder{file: overlay.file, lookup: overlay.lookup}
	var names []string
	for _, pipeline := range cfg.Pipelines {
		names = append(names, pipeline.Name)
		if block, found := overlay.pipelines[pipeline.Name]; found {
			dec.targetSettings(block, "targets."+overlay.target+".pipelines."+pipeline.Name, &pipeline.Settings)
		}
	}
	for _, name := range overlay.order {
		if !slices.Contains(names, name) {
			block := overlay.pipelines[name]
			dec.errorf(block, "targets.%s.pipelines: the folders hold no pipeline %q (pipelines: %s)", overlay.target, name, strings.Join(names, ", "))
		}
	}
	return errors.Join(dec.errs...)
}
