package config

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/nodemem"
	"github.com/uhstray-io/stream/plan"
)

// SettingsDir is the folder under the checkpoints where `stream serve`
// keeps the settings changed while it runs, one file per pipeline. No
// pipeline may have this name.
const SettingsDir = "_settings"

// ReservedParameterPrefix starts the parameters that the loader sets
// itself, such as pipeline.name. Neither stream.yaml nor an override may
// set them.
const ReservedParameterPrefix = "pipeline."

// CheckParameterName checks the name of a parameter: letters, digits, "_",
// "-" and ".", starting with a letter or "_".
func CheckParameterName(name string) error {
	if name == "" {
		return errors.New("a parameter needs a name")
	}
	for i, char := range name {
		letter := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char == '_'
		if !letter && (i == 0 || !(char >= '0' && char <= '9' || char == '.' || char == '-')) {
			return fmt.Errorf("parameter name %q must start with a letter or _ and hold only letters, digits, _, - and .", name)
		}
	}
	if strings.HasPrefix(name, ReservedParameterPrefix) {
		return fmt.Errorf("parameter name %q is reserved: names that start with %q are set by stream itself", name, ReservedParameterPrefix)
	}
	return nil
}

// CheckParameterValue checks what every parameter value must be,
// whatever its type: one line with no NUL byte. A string with a line break
// would still be a safe literal, but it would move every SQL error below
// it to the wrong line; such values are refused.
func CheckParameterValue(value string) error {
	if strings.ContainsAny(value, "\r\n\x00") {
		return errors.New("a parameter value cannot hold a line break or a NUL byte")
	}
	return nil
}

// TriggerSpec is a trigger as the API and the saved settings write it,
// with durations as text ("30s", "1h30m", "7d").
type TriggerSpec struct {
	Kind     string `json:"kind"`
	Every    string `json:"every,omitempty"`
	Settle   string `json:"settle,omitempty"`
	Cron     string `json:"cron,omitempty"`
	Timezone string `json:"timezone,omitempty"`
}

// Spec returns the trigger as a TriggerSpec.
func (trigger Trigger) Spec() TriggerSpec {
	out := TriggerSpec{Kind: string(trigger.Kind)}
	switch trigger.Kind {
	case TriggerEvery:
		out.Every = formatDuration(trigger.Every)
	case TriggerOnArrival:
		if trigger.Every > 0 {
			out.Every = formatDuration(trigger.Every)
		}
		if trigger.Settle > 0 {
			out.Settle = formatDuration(trigger.Settle)
		}
	case TriggerCron:
		out.Cron, out.Timezone = trigger.Cron, trigger.Timezone
	}
	return out
}

// Trigger checks the spec and returns its trigger. A once trigger is not
// accepted: it is for `stream run --once`, not for a running service.
func (spec TriggerSpec) Trigger() (Trigger, error) {
	kind := TriggerKind(strings.ToLower(strings.TrimSpace(spec.Kind)))
	duration := func(field, text string, required bool) (time.Duration, error) {
		if strings.TrimSpace(text) == "" {
			if required {
				return 0, fmt.Errorf("trigger %s needs %s", kind, field)
			}
			return 0, nil
		}
		value, err := parseDuration(strings.TrimSpace(text))
		if err != nil {
			return 0, fmt.Errorf("trigger %s: %v", field, err)
		}
		if value <= 0 {
			return 0, fmt.Errorf("trigger %s must be more than 0", field)
		}
		return value, nil
	}
	unused := func(fields map[string]string) error {
		for _, field := range slices.Sorted(maps.Keys(fields)) {
			if strings.TrimSpace(fields[field]) != "" {
				return fmt.Errorf("trigger %s does not use %s", kind, field)
			}
		}
		return nil
	}
	out := Trigger{Kind: kind}
	var err error
	switch kind {
	case TriggerEvery:
		if out.Every, err = duration("every", spec.Every, true); err == nil {
			err = unused(map[string]string{"settle": spec.Settle, "cron": spec.Cron, "timezone": spec.Timezone})
		}
	case TriggerOnArrival:
		if out.Every, err = duration("every", spec.Every, false); err == nil {
			if out.Settle, err = duration("settle", spec.Settle, false); err == nil {
				err = unused(map[string]string{"cron": spec.Cron, "timezone": spec.Timezone})
			}
		}
	case TriggerCron:
		out.Cron, out.Timezone = strings.TrimSpace(spec.Cron), strings.TrimSpace(spec.Timezone)
		switch {
		case out.Cron == "":
			err = errors.New("trigger cron needs cron")
		default:
			err = checkCron(out.Cron)
		}
		if err == nil && out.Timezone != "" {
			if _, zoneErr := time.LoadLocation(out.Timezone); zoneErr != nil {
				err = fmt.Errorf("trigger timezone: unknown time zone %q", out.Timezone)
			}
		}
		if err == nil {
			err = unused(map[string]string{"every": spec.Every, "settle": spec.Settle})
		}
	case TriggerContinuous, TriggerManual:
		err = unused(map[string]string{"every": spec.Every, "settle": spec.Settle, "cron": spec.Cron, "timezone": spec.Timezone})
	default:
		err = fmt.Errorf("trigger kind %q: want every, on_arrival, cron, continuous or manual", spec.Kind)
	}
	if err != nil {
		return Trigger{}, err
	}
	return out, nil
}

// Overrides change some settings of one pipeline after stream.yaml was
// read: the ones saved from the dashboard or the API, and the ones given
// for a single run. A nil field, and a parameter that is not in the map,
// leave the setting as the file has it. Parameters are added to the
// file's key by key.
//
// The zero Overrides change nothing.
type Overrides struct {
	Trigger         *TriggerSpec        `json:"trigger,omitempty"`
	Compute         *string             `json:"compute,omitempty"`
	Parallelism     *int                `json:"parallelism,omitempty"`
	RefreshPolicy   *string             `json:"refresh_policy,omitempty"`
	SchemaEvolution *string             `json:"schema_evolution,omitempty"`
	OnViolation     *string             `json:"on_violation,omitempty"`
	LineageCapture  *bool               `json:"lineage_capture,omitempty"`
	Ingestion       *IngestionOverrides `json:"ingestion,omitempty"`
	Parameters      map[string]string   `json:"parameters,omitempty"`
	// Timeout is the update timeout as text ("30m"); "" or "0" sets none.
	Timeout *string `json:"timeout,omitempty"`
	// Retries replaces the retry policy whole.
	Retries  *RetrySpec `json:"retries,omitempty"`
	Priority *int       `json:"priority,omitempty"`
	// RunAs names the identity the pipeline runs as. Changing it needs
	// the admin role.
	RunAs *string `json:"run_as,omitempty"`
}

// IngestionOverrides change the ingestion defaults of a pipeline's
// read_files sources. MemoryBound is a size as text ("64MiB").
type IngestionOverrides struct {
	Mode         *string `json:"mode,omitempty"`
	SkipMode     *string `json:"skip_mode,omitempty"`
	ChunkRetries *int    `json:"chunk_retries,omitempty"`
	SchemaPolicy *string `json:"schema_policy,omitempty"`
	MemoryBound  *string `json:"memory_bound,omitempty"`
}

// The values each enumerated setting accepts, as stream.yaml spells them.
var (
	RefreshPolicies   = []string{string(plan.RefreshRecompute), string(plan.RefreshNewDataOnly)}
	EvolutionModes    = []string{EvolutionAddNewColumns, EvolutionRescue, EvolutionFailOnNewColumns, EvolutionNone}
	ViolationActions  = []string{ViolationWarn, ViolationDrop, ViolationFail}
	IngestionModes    = []string{"strict", "permissive"}
	SkipModes         = []string{"record", "segment", "file"}
	SchemaPolicies    = []string{"evolve", "growOnce", "locked"}
	OverridableFields = []string{"trigger", "compute", "parallelism", "refresh_policy", "schema_evolution",
		"on_violation", "lineage_capture", "ingestion", "parameters", "timeout", "retries", "priority", "run_as"}
)

// IsZero reports whether the overrides change nothing.
func (overrides Overrides) IsZero() bool {
	return overrides.Trigger == nil && overrides.Compute == nil && overrides.Parallelism == nil &&
		overrides.RefreshPolicy == nil && overrides.SchemaEvolution == nil && overrides.OnViolation == nil &&
		overrides.LineageCapture == nil && (overrides.Ingestion == nil || *overrides.Ingestion == IngestionOverrides{}) &&
		len(overrides.Parameters) == 0 && overrides.Timeout == nil && overrides.Retries == nil && overrides.Priority == nil &&
		overrides.RunAs == nil
}

// On returns the overrides with next on top: each field next sets
// replaces this one's, and next's parameters are added key by key.
func (overrides Overrides) On(next Overrides) Overrides {
	out := overrides
	out.Parameters = maps.Clone(overrides.Parameters)
	if next.Trigger != nil {
		out.Trigger = next.Trigger
	}
	if next.Compute != nil {
		out.Compute = next.Compute
	}
	if next.Parallelism != nil {
		out.Parallelism = next.Parallelism
	}
	if next.RefreshPolicy != nil {
		out.RefreshPolicy = next.RefreshPolicy
	}
	if next.SchemaEvolution != nil {
		out.SchemaEvolution = next.SchemaEvolution
	}
	if next.OnViolation != nil {
		out.OnViolation = next.OnViolation
	}
	if next.LineageCapture != nil {
		out.LineageCapture = next.LineageCapture
	}
	if next.Timeout != nil {
		out.Timeout = next.Timeout
	}
	if next.Retries != nil {
		out.Retries = next.Retries
	}
	if next.Priority != nil {
		out.Priority = next.Priority
	}
	if next.RunAs != nil {
		out.RunAs = next.RunAs
	}
	if next.Ingestion != nil {
		merged := IngestionOverrides{}
		if out.Ingestion != nil {
			merged = *out.Ingestion
		}
		ingestion := *next.Ingestion
		if ingestion.Mode != nil {
			merged.Mode = ingestion.Mode
		}
		if ingestion.SkipMode != nil {
			merged.SkipMode = ingestion.SkipMode
		}
		if ingestion.ChunkRetries != nil {
			merged.ChunkRetries = ingestion.ChunkRetries
		}
		if ingestion.SchemaPolicy != nil {
			merged.SchemaPolicy = ingestion.SchemaPolicy
		}
		if ingestion.MemoryBound != nil {
			merged.MemoryBound = ingestion.MemoryBound
		}
		out.Ingestion = &merged
	}
	for name, value := range next.Parameters {
		if out.Parameters == nil {
			out.Parameters = map[string]string{}
		}
		out.Parameters[name] = value
	}
	return out
}

// CheckOverrides reports every override that the config cannot take: an
// unknown compute pool, a value a setting does not accept, a bad trigger
// or parameter. A field's error names it as the API writes it.
func (cfg *Config) CheckOverrides(overrides Overrides) error {
	var errs []error
	add := func(field string, err error) {
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", field, err))
		}
	}
	oneOf := func(field string, value *string, allowed []string) {
		if value != nil && !slices.Contains(allowed, *value) {
			add(field, fmt.Errorf("%q is not one of %s", *value, strings.Join(allowed, ", ")))
		}
	}
	if overrides.Trigger != nil {
		_, err := overrides.Trigger.Trigger()
		add("trigger", err)
	}
	if overrides.RunAs != nil && cfg.Identity(*overrides.RunAs) == nil {
		add("run_as", fmt.Errorf("unknown identity %q (identities: %s)", *overrides.RunAs, strings.Join(identityNames(cfg), ", ")))
	}
	if overrides.Compute != nil && cfg.Pool(*overrides.Compute) == nil {
		add("compute", fmt.Errorf("unknown compute pool %q (pools: %s)", *overrides.Compute, strings.Join(poolNames(cfg), ", ")))
	}
	if overrides.Parallelism != nil && *overrides.Parallelism < 0 {
		add("parallelism", errors.New("must be 0 or more"))
	}
	oneOf("refresh_policy", overrides.RefreshPolicy, RefreshPolicies)
	oneOf("schema_evolution", overrides.SchemaEvolution, EvolutionModes)
	oneOf("on_violation", overrides.OnViolation, ViolationActions)
	if ingestion := overrides.Ingestion; ingestion != nil {
		oneOf("ingestion.mode", ingestion.Mode, IngestionModes)
		oneOf("ingestion.skip_mode", ingestion.SkipMode, SkipModes)
		oneOf("ingestion.schema_policy", ingestion.SchemaPolicy, SchemaPolicies)
		if ingestion.ChunkRetries != nil && *ingestion.ChunkRetries < 0 {
			add("ingestion.chunk_retries", errors.New("must be 0 or more"))
		}
		if ingestion.MemoryBound != nil && strings.TrimSpace(*ingestion.MemoryBound) != "" {
			_, err := nodemem.ParseBound(*ingestion.MemoryBound)
			add("ingestion.memory_bound", err)
		}
	}
	if overrides.Timeout != nil {
		_, err := ParseTimeout(*overrides.Timeout)
		add("timeout", err)
	}
	if overrides.Retries != nil {
		_, err := overrides.Retries.Retries()
		add("retries", err)
	}
	for _, name := range slices.Sorted(maps.Keys(overrides.Parameters)) {
		add("parameters", CheckParameterName(name))
		add("parameters."+name, CheckParameterValue(overrides.Parameters[name]))
	}
	return errors.Join(errs...)
}

// Effective returns a copy of the pipeline with the layers applied in
// order and its compute pool filled in: the pool's parallelism and memory
// bound apply where neither the file nor a layer set one. Compute of the
// result is the pool's name, never empty. The pipeline itself is not
// changed.
func (cfg *Config) Effective(pipeline *Pipeline, layers ...Overrides) (*Pipeline, error) {
	out := *pipeline
	out.Settings = pipeline.Settings.inherit()
	for _, layer := range layers {
		if err := cfg.CheckOverrides(layer); err != nil {
			return nil, fmt.Errorf("pipeline %s: %w", pipeline.Name, err)
		}
		layer.apply(&out.Settings)
	}
	if err := CheckParameterValues(out.Parameters, out.ParameterTypes); err != nil {
		return nil, fmt.Errorf("pipeline %s: %w", pipeline.Name, err)
	}
	pool := cfg.Pool(out.Compute)
	if pool == nil {
		return nil, fmt.Errorf("pipeline %s: unknown compute pool %q (pools: %s)", pipeline.Name, out.Compute, strings.Join(poolNames(cfg), ", "))
	}
	out.Compute = pool.Name
	identity := cfg.Identity(out.RunAs)
	if identity == nil {
		return nil, fmt.Errorf("pipeline %s: unknown identity %q (identities: %s)", pipeline.Name, out.RunAs, strings.Join(identityNames(cfg), ", "))
	}
	out.RunAs = identity.Name
	if out.Parallelism == 0 {
		out.Parallelism = pool.Parallelism
	}
	if out.Ingestion.MemoryBound == 0 {
		out.Ingestion.MemoryBound = pool.MemoryBound
	}
	return &out, nil
}

// apply writes checked overrides into settings.
func (overrides Overrides) apply(settings *Settings) {
	if overrides.Trigger != nil {
		settings.Trigger, _ = overrides.Trigger.Trigger()
	}
	if overrides.Compute != nil {
		settings.Compute = *overrides.Compute
	}
	if overrides.Parallelism != nil {
		settings.Parallelism = *overrides.Parallelism
	}
	if overrides.RefreshPolicy != nil {
		settings.RefreshPolicy = plan.RefreshPolicy(*overrides.RefreshPolicy)
	}
	if overrides.SchemaEvolution != nil {
		settings.SchemaEvolution = *overrides.SchemaEvolution
	}
	if overrides.OnViolation != nil {
		settings.Expectations.OnViolation = *overrides.OnViolation
	}
	if overrides.LineageCapture != nil {
		settings.Lineage = Lineage{Capture: *overrides.LineageCapture, Set: true}
	}
	if overrides.Timeout != nil {
		settings.Timeout, _ = ParseTimeout(*overrides.Timeout)
	}
	if overrides.Retries != nil {
		settings.Retries, _ = overrides.Retries.Retries()
	}
	if overrides.Priority != nil {
		settings.Priority = *overrides.Priority
	}
	if overrides.RunAs != nil {
		settings.RunAs = *overrides.RunAs
	}
	if ingestion := overrides.Ingestion; ingestion != nil {
		if ingestion.Mode != nil {
			settings.Ingestion.Mode = *ingestion.Mode
		}
		if ingestion.SkipMode != nil {
			settings.Ingestion.SkipMode = *ingestion.SkipMode
		}
		if ingestion.ChunkRetries != nil {
			settings.Ingestion.ChunkRetries = new(*ingestion.ChunkRetries)
		}
		if ingestion.SchemaPolicy != nil {
			settings.Ingestion.SchemaPolicy = *ingestion.SchemaPolicy
		}
		if ingestion.MemoryBound != nil {
			settings.Ingestion.MemoryBound = 0
			if text := strings.TrimSpace(*ingestion.MemoryBound); text != "" {
				settings.Ingestion.MemoryBound, _ = nodemem.ParseBound(text)
			}
		}
	}
	if len(overrides.Parameters) > 0 {
		merged := maps.Clone(settings.Parameters)
		if merged == nil {
			merged = map[string]string{}
		}
		maps.Copy(merged, overrides.Parameters)
		settings.Parameters = merged
	}
}
