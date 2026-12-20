package server

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/storage"
)

// The settings API: GET, PUT and DELETE /api/pipelines/{p}/settings, and a
// body for POST /api/pipelines/{p}/run. See API.md.

// Where an effective setting comes from, as the API reports it.
const (
	fromDefault = "default"     // stream's own default
	fromFile    = "stream.yaml" // the file (the pipeline or its defaults)
	fromPool    = "compute"     // the pipeline's compute pool
	fromSaved   = "saved"       // saved from the dashboard or the API
	fromCode    = "code"        // a pipeline built in Go
)

// settingsView is the whole of a pipeline's settings in one place.
type settingsView struct {
	Trigger         config.TriggerSpec `json:"trigger"`
	Compute         string             `json:"compute"`
	Parallelism     int                `json:"parallelism"`
	RefreshPolicy   string             `json:"refresh_policy,omitempty"`
	SchemaEvolution string             `json:"schema_evolution,omitempty"`
	OnViolation     string             `json:"on_violation,omitempty"`
	// LineageCapture is null when the engine's own default holds.
	LineageCapture *bool             `json:"lineage_capture"`
	Ingestion      ingestionView     `json:"ingestion"`
	Parameters     map[string]string `json:"parameters"`
	// Timeout, Retries and Priority are left out when they are the
	// defaults, so that they do not change the hash of settings that do
	// not use them.
	Timeout  string            `json:"timeout,omitempty"`
	Retries  *config.RetrySpec `json:"retries,omitempty"`
	Priority int               `json:"priority,omitempty"`
	// RunAs is the identity the pipeline runs as, left out when it is
	// the default identity, for the same reason.
	RunAs string `json:"run_as,omitempty"`
}

type ingestionView struct {
	Mode         string `json:"mode,omitempty"`
	SkipMode     string `json:"skip_mode,omitempty"`
	ChunkRetries *int   `json:"chunk_retries"`
	SchemaPolicy string `json:"schema_policy,omitempty"`
	// MemoryBound is a size such as "64MiB"; empty for automatic sizing.
	MemoryBound string `json:"memory_bound,omitempty"`
}

type parameterView struct {
	Name string `json:"name"`
	// Type is the parameter's type: string, int, decimal, double, date,
	// timestamp, bool or identifier. A value that does not fit it is
	// refused.
	Type  string `json:"type"`
	Value string `json:"value"`
	// Secret names the secret the value refers to ({{secret:name}}); the
	// value itself is never in the API.
	Secret string `json:"secret,omitempty"`
	// File and Saved are the values stream.yaml and the saved settings
	// give, when they give one.
	File   *string `json:"file,omitempty"`
	Saved  *string `json:"saved,omitempty"`
	Source string  `json:"source"`
	// Referenced says that the pipeline's SQL uses the parameter.
	Referenced bool `json:"referenced"`
}

type poolView struct {
	Name                 string   `json:"name"`
	Description          string   `json:"description,omitempty"`
	Parallelism          int      `json:"parallelism"`
	MemoryBound          string   `json:"memory_bound,omitempty"`
	MaxConcurrentUpdates int      `json:"max_concurrent_updates"`
	Running              int      `json:"running"`
	Queued               int      `json:"queued"`
	Pipelines            []string `json:"pipelines"`
	// Maintenance is the maintenance window that holds the pool now.
	Maintenance *observe.Maintenance `json:"maintenance,omitempty"`
}

type settingsResponse struct {
	Pipeline string `json:"pipeline"`
	// Editable lists the fields that can be changed: every field for a
	// SQL pipeline of stream.yaml, the trigger and compute for others.
	Editable  []string          `json:"editable"`
	File      settingsView      `json:"file"`
	Saved     config.Overrides  `json:"saved"`
	Effective settingsView      `json:"effective"`
	Sources   map[string]string `json:"sources"`
	// Parameters lists every parameter that is set or referenced, by
	// name. Missing are the referenced ones that have no value: the
	// pipeline cannot be built until they get one.
	Parameters  []parameterView      `json:"parameters"`
	Missing     []string             `json:"missing"`
	RunOverride *observe.RunOverride `json:"run_override,omitempty"`
	Pools       []poolView           `json:"pools"`
	Choices     map[string][]string  `json:"choices"`
	UpdatedAt   *time.Time           `json:"updated_at,omitempty"`
	// Version is the version of the saved layer, as the ETag header
	// gives it: send it back in If-Match. While a change is pending it is
	// the version of that change.
	Version string `json:"version"`
	// SettingsHash is the content hash of the effective settings that
	// the pipeline's next update records.
	SettingsHash string `json:"settings_hash,omitempty"`
	// HistoryVersion is the number of the saved version in effect in the
	// settings history; 0 when the history has none.
	HistoryVersion int64 `json:"history_version"`
	// Pending is a saved change that waits for the pipeline's next idle
	// point; null when there is none.
	Pending *pendingView `json:"pending,omitempty"`
	// RefreshPending is set when a saved change needs a full refresh that
	// has not completed yet.
	RefreshPending bool `json:"refresh_pending,omitempty"`
	// Target is the target of stream.yaml the server runs; empty for none.
	Target string `json:"target,omitempty"`
	// SavedSettings is "allow", or "refuse" when only stream.yaml counts:
	// then every save is refused (409), and Ignored holds a saved layer
	// found under the checkpoints that does not apply.
	SavedSettings string            `json:"saved_settings"`
	Ignored       *config.Overrides `json:"ignored,omitempty"`
	// Drift are the settings where the saved layer (or the ignored one)
	// differs from stream.yaml for the target; GET .../settings/patch
	// gives the stream.yaml keys that promote them.
	Drift []config.Difference `json:"drift"`
}

// pendingView is a settings change that waits for the pipeline to be
// idle.
type pendingView struct {
	Since       time.Time        `json:"since"`
	Overrides   config.Overrides `json:"overrides"`
	FullRefresh bool             `json:"full_refresh,omitempty"`
}

// tableChangeView is one table's decision for a proposed definition, with
// the action a plan shows and the category of the change (ADR-0035).
type tableChangeView struct {
	Table    string `json:"table"`
	Decision string `json:"decision"`
	Reason   string `json:"reason,omitempty"`
	Action   string `json:"action,omitempty"`
	Category string `json:"category,omitempty"`
}

// changeResult says what a settings change or a run with its own settings
// does, or would do on a dry run.
type changeResult struct {
	Pipeline          string `json:"pipeline"`
	DryRun            bool   `json:"dry_run"`
	DefinitionChanged bool   `json:"definition_changed"`
	TriggerChanged    bool   `json:"trigger_changed,omitempty"`
	ComputeChanged    bool   `json:"compute_changed"`
	// PolicyChanged says that the timeout, the retries or the priority
	// change. They apply at once, with no update.
	PolicyChanged bool `json:"policy_changed,omitempty"`
	// RunAs is the identity the pipeline runs as after the change, and
	// RunAsChanged says that it changes, which needs the admin role.
	RunAs        string `json:"run_as,omitempty"`
	RunAsChanged bool   `json:"run_as_changed,omitempty"`
	// Changes are the decisions per table for the new definition. They
	// are absent when the definition does not change, and when it cannot
	// be compiled yet (no input): ChangesUnknown then says why.
	Changes        []tableChangeView `json:"changes"`
	ChangesUnknown string            `json:"changes_unknown,omitempty"`
	// RevertChanges are, for a run with its own settings, the decisions
	// of the update after the run, which puts the pipeline's own
	// definition back. A breaking one refuses the run: no full refresh of
	// the run would make the way back possible.
	RevertChanges []tableChangeView `json:"revert_changes,omitempty"`
	// Warnings say what a run with its own settings leaves behind, such as
	// rows that stay in a table after the run.
	Warnings []string `json:"warnings,omitempty"`
	// NeedsFullRefresh is set when a table's change is breaking: it is
	// applied only with full_refresh.
	NeedsFullRefresh bool `json:"needs_full_refresh"`
	// UpdateID is the update that applies the change or runs the run. A
	// plain run has none until it starts.
	UpdateID string `json:"update_id,omitempty"`
	// Pending is set when the pipeline was busy: the change is saved
	// once the pipeline is idle, and applies then (202 Accepted).
	Pending bool `json:"pending,omitempty"`
	// Version is the version of the saved layer after the change (the
	// ETag), and SettingsHash the content hash of the effective settings
	// the change or the run leads to.
	Version      string `json:"version,omitempty"`
	SettingsHash string `json:"settings_hash,omitempty"`
	// HistoryVersion is the number the change got in the settings history;
	// Restores, for a rollback, the version it brings back.
	HistoryVersion int64             `json:"history_version,omitempty"`
	Restores       int64             `json:"restores,omitempty"`
	Settings       *settingsResponse `json:"settings,omitempty"`
	Message        string            `json:"message,omitempty"`
}

// declared returns the config and the stream.yaml entry of a SQL pipeline
// whose settings this server can rebuild it with, or nils.
func (srv *Server) declared(name string) (*config.Config, *config.Pipeline) {
	source := srv.cfg.source
	if source == nil {
		return nil, nil
	}
	pipeline := source.Pipeline(name)
	if pipeline == nil {
		return nil, nil
	}
	return source, pipeline
}

// pools returns the config of every compute pool: the file's, or the
// default one alone.
func (srv *Server) pools() *config.Config {
	if srv.cfg.source != nil {
		return srv.cfg.source
	}
	return &config.Config{}
}

func (srv *Server) handleSettingsGet(writer http.ResponseWriter, request *http.Request) {
	name := request.PathValue("p")
	if srv.refuseSkipped(writer, name) {
		return
	}
	if _, found := srv.pipelineOr404(writer, name); !found {
		return
	}
	view, err := srv.settingsOf(name)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	writer.Header().Set("ETag", strconv.Quote(view.Version))
	writeJSON(writer, http.StatusOK, view)
}

// refuseSkipped answers for a pipeline that does not run because its
// saved settings could not be used, and reports whether it did.
func (srv *Server) refuseSkipped(writer http.ResponseWriter, name string) bool {
	srv.settingsMu.Lock()
	reason, skipped := srv.skipped[name]
	srv.settingsMu.Unlock()
	if skipped {
		writeError(writer, http.StatusConflict, reason)
	}
	return skipped
}

// handleSettingsRecord returns an effective settings record by its hash.
func (srv *Server) handleSettingsRecord(writer http.ResponseWriter, request *http.Request) {
	name, hash := request.PathValue("p"), request.PathValue("hash")
	if len(hash) != 64 || strings.Trim(hash, "0123456789abcdef") != "" {
		writeError(writer, http.StatusBadRequest, "a settings hash is 64 hex digits")
		return
	}
	record, err := srv.settings.record(request.Context(), name, hash)
	if errors.Is(err, storage.ErrNotExist) {
		writeError(writer, http.StatusNotFound, "pipeline "+name+" has no settings record "+hash)
		return
	}
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, struct {
		Hash string `json:"hash"`
		settingsRecord
	}{hash, record})
}

// settingsOf describes the settings of a pipeline.
func (srv *Server) settingsOf(name string) (*settingsResponse, error) {
	srv.settingsMu.Lock()
	defer srv.settingsMu.Unlock()
	return srv.settingsLocked(name)
}

// settingsLocked is settingsOf with settingsMu held.
func (srv *Server) settingsLocked(name string) (*settingsResponse, error) {
	saved := srv.settings.get(name)
	out := &settingsResponse{Pipeline: name, Saved: saved, Sources: map[string]string{}, Parameters: []parameterView{},
		Missing: []string{}, Choices: map[string][]string{
			"trigger":          {"every", "on_arrival", "cron", "continuous", "manual"},
			"refresh_policy":   config.RefreshPolicies,
			"schema_evolution": config.EvolutionModes,
			"on_violation":     config.ViolationActions,
			"ingestion.mode":   config.IngestionModes,
			"ingestion.skip":   config.SkipModes,
			"ingestion.schema": config.SchemaPolicies,
			"parameter_type":   config.ParameterTypes,
			"retries.on":       config.FailureKinds,
		}}
	if savedAt, dated := srv.settings.updatedAt(name); dated {
		out.UpdatedAt = &savedAt
	}
	if snapshot, running := srv.svc.Snapshot(name); running {
		out.RunOverride = snapshot.RunOverride
	}
	if record, err := srv.recordOf(name, saved); err == nil {
		out.SettingsHash, _, _ = record.hash()
	}
	out.Version = srv.versionLocked(name)
	out.HistoryVersion = srv.settings.cachedHead(name)
	if pending := srv.pending[name]; pending != nil {
		out.Pending = &pendingView{Since: pending.since, Overrides: pending.plan.overrides, FullRefresh: pending.plan.fullRefresh}
	}
	out.RefreshPending = srv.settings.refreshPending(name)
	out.Pools = srv.poolViews()
	out.Target, out.SavedSettings, out.Drift = srv.cfg.target, srv.savedPolicy(), []config.Difference{}
	if ignored, found := srv.ignored[name]; found {
		out.Ignored = &ignored
	}
	source, declared := srv.declared(name)
	if declared == nil {
		// A pipeline built in Go: its code fixes everything but when and
		// where it runs.
		out.Editable = []string{"trigger", "compute"}
		code := srv.cfg.declaredTriggers[name]
		out.File = settingsView{Trigger: specOfSchedule(code), Compute: schedule.DefaultPool, Parameters: map[string]string{}}
		out.Effective = out.File
		if current, known := srv.svc.Trigger(name); known {
			out.Effective.Trigger = specOfSchedule(current)
		}
		if snapshot, running := srv.svc.Snapshot(name); running {
			out.Effective.Compute = snapshot.Compute
		}
		out.Sources["trigger"], out.Sources["compute"] = fromCode, fromDefault
		if saved.Trigger != nil {
			out.Sources["trigger"] = fromSaved
		}
		if saved.Compute != nil {
			out.Sources["compute"] = fromSaved
		}
		return out, nil
	}
	out.Editable = slices.Clone(config.OverridableFields)
	file, err := source.Effective(declared)
	if err != nil {
		return nil, err
	}
	effective, err := source.Effective(declared, saved)
	if err != nil {
		return nil, err
	}
	out.File, out.Effective = viewOf(file), viewOf(effective)
	out.Sources = sourcesOf(source, declared, saved)
	if drift := srv.driftLocked(name); drift.Error == "" {
		out.Drift = drift.Changed
	}

	referenced := srv.referencedParameters(declared)
	names := slices.Collect(maps.Keys(effective.Parameters))
	for _, reference := range referenced {
		if !slices.Contains(names, reference) {
			names = append(names, reference)
		}
	}
	slices.Sort(names)
	for _, parameter := range names {
		if parameter == sqlproject.PipelineNameParameter {
			continue
		}
		item := parameterView{Name: parameter, Type: string(config.TypeString), Referenced: slices.Contains(referenced, parameter)}
		if declared := effective.ParameterTypes[parameter]; declared != "" {
			item.Type = string(declared)
		}
		value, set := effective.Parameters[parameter]
		item.Value = value
		item.Secret, _ = config.SecretReference(value)
		if fileValue, ok := file.Parameters[parameter]; ok {
			item.File, item.Source = &fileValue, fromFile
		}
		if savedValue, ok := saved.Parameters[parameter]; ok {
			item.Saved, item.Source = &savedValue, fromSaved
		}
		if !set {
			out.Missing = append(out.Missing, parameter)
		}
		out.Parameters = append(out.Parameters, item)
	}
	return out, nil
}

// referencedParameters reads the pipeline's SQL files for the parameters
// they refer to.
func (srv *Server) referencedParameters(declared *config.Pipeline) []string {
	var out []string
	for _, path := range declared.Files {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		for _, name := range sqlproject.References(string(data)) {
			if !slices.Contains(out, name) {
				out = append(out, name)
			}
		}
	}
	return out
}

// unusedParameters refuses a parameter name that no SQL file of the
// pipeline refers to, so that a typo is an error and not a setting that
// does nothing. Names that stream.yaml declares, or that are already saved,
// stay allowed: a SQL edit that drops a reference must not block every
// later save.
func (srv *Server) unusedParameters(name string, declared *config.Pipeline, previous config.Overrides, overrides config.Overrides) error {
	if len(overrides.Parameters) == 0 {
		return nil
	}
	referenced := srv.referencedParameters(declared)
	for _, parameter := range slices.Sorted(maps.Keys(overrides.Parameters)) {
		_, declaredHere := declared.Parameters[parameter]
		_, savedBefore := previous.Parameters[parameter]
		if slices.Contains(referenced, parameter) || declaredHere || savedBefore {
			continue
		}
		used := "no parameters"
		if len(referenced) > 0 {
			used = "{{" + strings.Join(referenced, "}}, {{") + "}}"
		}
		return fmt.Errorf("parameters: no SQL file of %s uses {{%s}} (it uses %s)", name, parameter, used)
	}
	return nil
}

// plainSecrets refuses a parameter value that is the value of a secret:
// the saved settings and the records would hold it as plain text. The
// error names the secret, never the value.
func (srv *Server) plainSecrets(overrides config.Overrides) error {
	for _, parameter := range slices.Sorted(maps.Keys(overrides.Parameters)) {
		if secret, found := srv.cfg.secrets.Match(overrides.Parameters[parameter]); found {
			return fmt.Errorf("parameters.%s: the value is the value of the secret %s; save the reference {{secret:%s}} instead, so the value stays out of the saved settings", parameter, secret, secret)
		}
	}
	return nil
}

func (srv *Server) poolViews() []poolView {
	source := srv.pools()
	running := map[string]observe.ComputePool{}
	var extra []observe.ComputePool
	for _, pool := range srv.svc.Pools() {
		running[pool.Name] = pool
		if source.Pool(pool.Name) == nil {
			extra = append(extra, pool)
		}
	}
	var out []poolView
	for _, pool := range source.Pools() {
		view := poolView{Name: pool.Name, Description: pool.Description, Parallelism: pool.Parallelism,
			MaxConcurrentUpdates: pool.MaxConcurrentUpdates, Pipelines: []string{}}
		if pool.MemoryBound > 0 {
			view.MemoryBound = config.FormatSize(pool.MemoryBound)
		}
		if live, ok := running[pool.Name]; ok {
			view.Running, view.Queued, view.Pipelines, view.Maintenance = live.Running, live.Queued, live.Pipelines, live.Maintenance
		}
		out = append(out, view)
	}
	for _, pool := range extra {
		out = append(out, poolView{Name: pool.Name, MaxConcurrentUpdates: pool.MaxConcurrentUpdates, Running: pool.Running,
			Queued: pool.Queued, Pipelines: pool.Pipelines, Maintenance: pool.Maintenance})
	}
	return out
}

func viewOf(pipeline *config.Pipeline) settingsView {
	out := settingsView{Trigger: pipeline.Trigger.Spec(), Compute: pipeline.Compute, Parallelism: pipeline.Parallelism,
		RefreshPolicy: string(pipeline.RefreshPolicy), SchemaEvolution: pipeline.SchemaEvolution,
		OnViolation: pipeline.Expectations.OnViolation, Parameters: maps.Clone(pipeline.Parameters),
		Ingestion: ingestionView{Mode: pipeline.Ingestion.Mode, SkipMode: pipeline.Ingestion.SkipMode,
			ChunkRetries: pipeline.Ingestion.ChunkRetries, SchemaPolicy: pipeline.Ingestion.SchemaPolicy}}
	if out.Parameters == nil {
		out.Parameters = map[string]string{}
	}
	delete(out.Parameters, sqlproject.PipelineNameParameter)
	if pipeline.Lineage.Set {
		out.LineageCapture = new(pipeline.Lineage.Capture)
	}
	if pipeline.Ingestion.MemoryBound > 0 {
		out.Ingestion.MemoryBound = config.FormatSize(pipeline.Ingestion.MemoryBound)
	}
	out.Timeout, out.Priority = config.FormatTimeout(pipeline.Timeout), pipeline.Priority
	if pipeline.RunAs != config.DefaultIdentity {
		out.RunAs = pipeline.RunAs
	}
	if !pipeline.Retries.IsZero() {
		spec := pipeline.Retries.Spec()
		out.Retries = &spec
	}
	return out
}

// sourcesOf says where each effective setting comes from.
func sourcesOf(source *config.Config, declared *config.Pipeline, saved config.Overrides) map[string]string {
	builtin, _ := config.Parse(nil)
	defaults := builtin.Defaults
	raw := declared.Settings
	pick := func(fromSavedSet bool, inFile bool) string {
		switch {
		case fromSavedSet:
			return fromSaved
		case inFile:
			return fromFile
		}
		return fromDefault
	}
	ingestion := saved.Ingestion
	if ingestion == nil {
		ingestion = &config.IngestionOverrides{}
	}
	pool := source.Pool(raw.Compute)
	if saved.Compute != nil {
		pool = source.Pool(*saved.Compute)
	}
	out := map[string]string{
		"trigger":                 pick(saved.Trigger != nil, raw.Trigger != defaults.Trigger),
		"compute":                 pick(saved.Compute != nil, raw.Compute != ""),
		"parallelism":             pick(saved.Parallelism != nil, raw.Parallelism != 0),
		"refresh_policy":          pick(saved.RefreshPolicy != nil, raw.RefreshPolicy != defaults.RefreshPolicy),
		"schema_evolution":        pick(saved.SchemaEvolution != nil, raw.SchemaEvolution != defaults.SchemaEvolution),
		"on_violation":            pick(saved.OnViolation != nil, raw.Expectations.OnViolation != defaults.Expectations.OnViolation),
		"lineage_capture":         pick(saved.LineageCapture != nil, raw.Lineage.Set),
		"ingestion.mode":          pick(ingestion.Mode != nil, raw.Ingestion.Mode != ""),
		"ingestion.skip_mode":     pick(ingestion.SkipMode != nil, raw.Ingestion.SkipMode != ""),
		"ingestion.chunk_retries": pick(ingestion.ChunkRetries != nil, raw.Ingestion.ChunkRetries != nil),
		"ingestion.schema_policy": pick(ingestion.SchemaPolicy != nil, raw.Ingestion.SchemaPolicy != ""),
		"ingestion.memory_bound":  pick(ingestion.MemoryBound != nil, raw.Ingestion.MemoryBound != 0),
		"timeout":                 pick(saved.Timeout != nil, raw.Timeout != 0),
		"retries":                 pick(saved.Retries != nil, !raw.Retries.IsZero()),
		"priority":                pick(saved.Priority != nil, raw.Priority != 0),
		"run_as":                  pick(saved.RunAs != nil, raw.RunAs != ""),
	}
	if out["parallelism"] == fromDefault && pool != nil && pool.Parallelism != 0 {
		out["parallelism"] = fromPool
	}
	if out["ingestion.memory_bound"] == fromDefault && pool != nil && pool.MemoryBound != 0 {
		out["ingestion.memory_bound"] = fromPool
	}
	return out
}

func specOfSchedule(trigger schedule.Trigger) config.TriggerSpec {
	api := trigger.API()
	return config.TriggerSpec{Kind: api.Kind, Every: api.Every, Settle: api.Settle, Cron: api.Cron, Timezone: api.Timezone}
}

// readBody reads a JSON body into out; an empty body leaves out alone.
func readBody[T any](writer http.ResponseWriter, request *http.Request, out *T) bool {
	data, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, 1<<20))
	if err != nil {
		writeError(writer, http.StatusBadRequest, "read the request body: "+err.Error())
		return false
	}
	if strings.TrimSpace(string(data)) == "" {
		return true
	}
	if err := jsonv2.Unmarshal(data, out, jsonv2.RejectUnknownMembers(true)); err != nil {
		writeError(writer, http.StatusBadRequest, "the request body: "+err.Error())
		return false
	}
	return true
}

func queryFlag(request *http.Request, name string) bool {
	value, _ := strconv.ParseBool(request.URL.Query().Get(name))
	return value
}

func (srv *Server) handleSettingsPut(writer http.ResponseWriter, request *http.Request) {
	var overrides config.Overrides
	if !readBody(writer, request, &overrides) {
		return
	}
	reason, valid := srv.reasonOf(writer, request.URL.Query().Get("reason"))
	if !valid {
		return
	}
	srv.changeSettings(writer, request, overrides, changeMeta{action: actionSet, reason: reason})
}

func (srv *Server) handleSettingsDelete(writer http.ResponseWriter, request *http.Request) {
	name := request.PathValue("p")
	reason, valid := srv.reasonOf(writer, request.URL.Query().Get("reason"))
	if !valid {
		return
	}
	srv.settingsMu.Lock()
	_, skipped := srv.skipped[name]
	if skipped {
		defer srv.settingsMu.Unlock()
		// The pipeline does not run because its file could not be used:
		// deleting the file is the way back to stream.yaml.
		ctx := request.Context()
		record, err := srv.recordOf(name)
		if err == nil {
			err = srv.removeSkipped(ctx, name, record, changeMeta{action: actionReset, reason: reason, actor: actorOf(request)})
		}
		if err != nil {
			writeError(writer, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(writer, http.StatusOK, changeResult{Pipeline: name, Changes: []tableChangeView{},
			Message: "the saved settings file is deleted; restart the server to run the pipeline with stream.yaml"})
		return
	}
	srv.settingsMu.Unlock()
	srv.changeSettings(writer, request, config.Overrides{}, changeMeta{action: actionReset, reason: reason})
}

// removeSkipped deletes the saved file of a pipeline that does not run
// because the file could not be used, and records the reset in the
// history (with settingsMu held).
func (srv *Server) removeSkipped(ctx context.Context, name string, record settingsRecord, meta changeMeta) error {
	hash, _, err := record.hash()
	if err != nil {
		return err
	}
	entry, err := srv.settings.appendEntry(ctx, name, settingsEntry{Actor: meta.actor, Action: meta.action, Reason: meta.reason,
		ETag: overridesVersion(config.Overrides{}), SettingsHash: hash, Effective: record.Settings})
	if err != nil {
		return err
	}
	if err := srv.settings.remove(ctx, name); err != nil {
		if undo := srv.settings.dropEntry(context.WithoutCancel(ctx), name, entry.Version); undo != nil {
			err = errors.Join(err, undo)
		}
		return err
	}
	return nil
}

// changeMeta is what a change records besides the settings: its action
// (set, reset, rollback), the reason given, who asked, and for a
// rollback the version it brings back.
type changeMeta struct {
	action   string
	reason   string
	actor    string
	restores int64
	// merge, when set, makes the change from the saved layer as it is
	// when the change takes the lock, instead of from a whole new layer:
	// a route that changes one setting keeps the others.
	merge func(current config.Overrides) config.Overrides
}

// reasonOf checks the reason a change gives; it writes a 400 and returns
// false for one that is too long. A secret's value in the reason is
// masked, so the settings history never holds it.
func (srv *Server) reasonOf(writer http.ResponseWriter, reason string) (string, bool) {
	reason = srv.cfg.secrets.Redact(strings.TrimSpace(reason))
	if len(reason) > maxReason {
		writeError(writer, http.StatusBadRequest, fmt.Sprintf("reason: at most %d bytes, got %d", maxReason, len(reason)))
		return "", false
	}
	if strings.ContainsAny(reason, "\r\n\x00") {
		writeError(writer, http.StatusBadRequest, "reason: one line, without line breaks")
		return "", false
	}
	return reason, true
}

// versionLocked is the version of a pipeline's saved layer, or of the
// change that waits to replace it (with settingsMu held).
func (srv *Server) versionLocked(name string) string {
	return overridesVersion(srv.currentLocked(name))
}

// currentLocked is a pipeline's saved layer, or the change that waits to
// replace it (with settingsMu held).
func (srv *Server) currentLocked(name string) config.Overrides {
	if pending := srv.pending[name]; pending != nil {
		return pending.plan.overrides
	}
	return srv.settings.get(name)
}

// ifMatch reports whether the request's If-Match header, if it has one,
// names version.
func ifMatch(request *http.Request, version string) bool {
	header := request.Header.Get("If-Match")
	if strings.TrimSpace(header) == "" {
		return true
	}
	for _, tag := range strings.Split(header, ",") {
		tag = strings.TrimPrefix(strings.TrimSpace(tag), "W/")
		if tag == "*" || strings.Trim(tag, `"`) == version {
			return true
		}
	}
	return false
}

// settingsPlan is a settings change, checked and planned.
type settingsPlan struct {
	name                string
	previous, overrides config.Overrides
	fullRefresh         bool
	// trigger, compute and policy are the new trigger, pool and policy;
	// nil and "" keep them. candidate is the new definition when it
	// changes, built from spec.
	trigger   *schedule.Trigger
	compute   string
	policy    *schedule.Policy
	candidate *sqlproject.Pipeline
	spec      sqlproject.Spec
	record    settingsRecord
	result    *changeResult
	// meta is what the history records about the change; entry is the
	// version it got there, once committed.
	meta  changeMeta
	entry int64
}

// pendingChange is a change of definition that waits for the pipeline's
// next idle point. A newer change replaces it.
type pendingChange struct {
	plan   *settingsPlan
	since  time.Time
	cancel context.CancelFunc
	done   chan settingsOutcome // gets one outcome
}

// settingsOutcome is how a change ended, for its HTTP answer.
type settingsOutcome struct {
	status int
	result *changeResult
	err    error
}

// errSuperseded ends a pending change that a newer one replaced.
var errSuperseded = errors.New("a newer settings change replaced this one before it applied")

// changeSettings saves a pipeline's whole set of overrides and applies
// them, all or nothing. A change that keeps the definition (trigger,
// compute) applies at once. One that changes it waits for the pipeline's
// next idle point: up to SettingsWait for the answer, and after that in
// the background, with 202 and "pending" in the answer.
//
// Order: every check, then the engine takes the new definition (under the
// scheduler's reservation, so nothing runs it yet), then the settings
// record and the saved file, then the scheduler shows the change and
// queues its update. A failure before the file leaves the old settings
// everywhere. A crash after it restarts with the new settings, and a
// pending full refresh is in the file, so it runs at the next start.
func (srv *Server) changeSettings(writer http.ResponseWriter, request *http.Request, overrides config.Overrides, meta changeMeta) {
	name := request.PathValue("p")
	meta.actor = actorOf(request)
	if srv.refuseSkipped(writer, name) {
		return
	}
	if _, found := srv.pipelineOr404(writer, name); !found {
		return
	}
	if srv.refusesSaved() {
		if meta.action != actionReset {
			writeError(writer, http.StatusConflict, srv.refusedMessage())
			return
		}
		srv.resetIgnored(writer, request, name, meta)
		return
	}
	dryRun, fullRefresh := queryFlag(request, "dry_run"), queryFlag(request, "full_refresh")
	ctx := request.Context()
	srv.settingsMu.Lock()
	locked := true
	defer func() {
		if locked {
			srv.settingsMu.Unlock()
		}
	}()
	if version := srv.versionLocked(name); !ifMatch(request, version) {
		writer.Header().Set("ETag", strconv.Quote(version))
		writeJSON(writer, http.StatusPreconditionFailed, map[string]string{"version": version,
			"error": "the settings changed since this page read them (version " + version + "); load them again, then make the change"})
		return
	}
	if meta.merge != nil {
		overrides = meta.merge(srv.currentLocked(name))
	}
	plan, status, err := srv.planSettings(ctx, name, overrides, fullRefresh)
	if err != nil {
		writeError(writer, status, err.Error())
		return
	}
	// The identity decides what the pipeline may read: only an admin
	// changes it, by any route (ADR-0039).
	if plan.result.RunAsChanged && !srv.permit(writer, request, config.RoleAdmin, name, "changing the identity a pipeline runs as") {
		return
	}
	plan.meta = meta
	result := plan.result
	result.Restores = meta.restores
	result.DryRun = dryRun
	if dryRun {
		writeJSON(writer, http.StatusOK, result)
		return
	}
	if result.NeedsFullRefresh && !fullRefresh {
		result.Message = "a table's change is breaking: save with full_refresh=true to rebuild the pipeline's tables"
		writeJSON(writer, http.StatusConflict, result)
		return
	}
	// A new change replaces one that waits.
	if pending := srv.pending[name]; pending != nil {
		pending.cancel()
		delete(srv.pending, name)
	}
	if !result.DefinitionChanged {
		srv.respond(writer, srv.applyNow(ctx, plan))
		return
	}
	srv.mu.Lock()
	runCtx := srv.runCtx
	srv.mu.Unlock()
	if runCtx == nil {
		writeError(writer, http.StatusServiceUnavailable, "the service is not running")
		return
	}
	applyCtx, cancel := context.WithCancel(runCtx)
	pending := &pendingChange{plan: plan, since: time.Now().UTC(), cancel: cancel, done: make(chan settingsOutcome, 1)}
	srv.pending[name] = pending
	go srv.applyPending(applyCtx, pending)
	srv.settingsMu.Unlock()
	locked = false

	timer := time.NewTimer(srv.cfg.settingsWait)
	defer timer.Stop()
	select {
	case outcome := <-pending.done:
		srv.respond(writer, outcome)
	case <-timer.C:
		srv.settingsMu.Lock()
		result.Version = srv.versionLocked(name)
		srv.settingsMu.Unlock()
		result.Pending = true
		result.Message = "pending: the pipeline is busy, so the change is saved and applies at its next idle point"
		writer.Header().Set("ETag", strconv.Quote(result.Version))
		writeJSON(writer, http.StatusAccepted, result)
	case <-ctx.Done():
	}
}

// respond writes the answer of a change.
func (srv *Server) respond(writer http.ResponseWriter, outcome settingsOutcome) {
	if outcome.err != nil {
		writeError(writer, outcome.status, outcome.err.Error())
		return
	}
	if outcome.result.Version != "" {
		writer.Header().Set("ETag", strconv.Quote(outcome.result.Version))
	}
	writeJSON(writer, outcome.status, outcome.result)
}

// planSettings checks a change of a pipeline's saved layer and says what
// it does. The error comes with its HTTP status.
func (srv *Server) planSettings(ctx context.Context, name string, overrides config.Overrides, fullRefresh bool) (*settingsPlan, int, error) {
	plan := &settingsPlan{name: name, previous: srv.settings.get(name), overrides: overrides, fullRefresh: fullRefresh,
		result: &changeResult{Pipeline: name, Changes: []tableChangeView{}}}
	result := plan.result
	source, declared := srv.declared(name)
	if declared == nil {
		if extra := codeOnly(overrides); extra != "" {
			return nil, http.StatusConflict, errors.New("pipeline " + name + " is built in Go: only its trigger and compute can change here, not " + extra)
		}
	}
	if err := srv.pools().CheckOverrides(overrides); err != nil {
		return nil, http.StatusBadRequest, err
	}
	if overrides.Trigger != nil && strings.EqualFold(overrides.Trigger.Kind, string(config.TriggerOnce)) {
		return nil, http.StatusBadRequest, errors.New("trigger: once is for stream run --once")
	}
	if declared != nil {
		if err := srv.unusedParameters(name, declared, plan.previous, overrides); err != nil {
			return nil, http.StatusBadRequest, err
		}
	}
	if err := srv.plainSecrets(overrides); err != nil {
		return nil, http.StatusBadRequest, err
	}
	record, err := srv.recordOf(name, overrides)
	if err != nil {
		return nil, http.StatusBadRequest, err
	}
	plan.record = record
	if result.SettingsHash, _, err = record.hash(); err != nil {
		return nil, http.StatusInternalServerError, err
	}

	nextCompute := schedule.DefaultPool
	if declared != nil {
		before, err := sqlproject.SpecOf(source, declared, plan.previous)
		if err != nil {
			return nil, http.StatusInternalServerError, err
		}
		if plan.spec, err = sqlproject.SpecOf(source, declared, overrides); err != nil {
			return nil, http.StatusBadRequest, err
		}
		nextCompute = plan.spec.Compute
		result.DefinitionChanged = specChanged(before, plan.spec)
		beforeEffective, _ := source.Effective(declared, plan.previous)
		afterEffective, _ := source.Effective(declared, overrides)
		if before, after := PolicyOf(beforeEffective.Settings), PolicyOf(afterEffective.Settings); !before.Equal(after) {
			plan.policy, result.PolicyChanged = &after, true
		}
		if beforeEffective != nil && afterEffective != nil {
			result.RunAs, result.RunAsChanged = afterEffective.RunAs, beforeEffective.RunAs != afterEffective.RunAs
		}
		if beforeEffective.Trigger != afterEffective.Trigger {
			converted, err := Trigger(afterEffective.Trigger)
			if err != nil {
				return nil, http.StatusBadRequest, fmt.Errorf("trigger: %w", err)
			}
			plan.trigger, result.TriggerChanged = &converted, true
		}
		if result.DefinitionChanged {
			if plan.candidate, err = srv.buildPipeline(name, plan.spec); err != nil {
				return nil, http.StatusBadRequest, err
			}
			srv.planChanges(ctx, name, plan.candidate, result)
		}
	} else {
		converted := srv.cfg.declaredTriggers[name]
		if overrides.Trigger != nil {
			spec, _ := overrides.Trigger.Trigger()
			var err error
			if converted, err = Trigger(spec); err != nil {
				return nil, http.StatusBadRequest, fmt.Errorf("trigger: %w", err)
			}
		}
		if current, known := srv.svc.Trigger(name); !known || current.String() != converted.String() {
			plan.trigger, result.TriggerChanged = &converted, true
		}
		if overrides.Compute != nil {
			nextCompute = *overrides.Compute
		}
	}
	if snapshot, running := srv.svc.Snapshot(name); running && snapshot.Compute != nextCompute {
		plan.compute, result.ComputeChanged = nextCompute, true
	}
	return plan, http.StatusOK, nil
}

// commitError is a change that could not be persisted.
type commitError struct{ err error }

func (failure *commitError) Error() string { return failure.err.Error() }
func (failure *commitError) Unwrap() error { return failure.err }

// commitSettings persists a planned change: its record, then the saved
// file, then the editor's deployment spec (with settingsMu held). It is
// the step after which the change survives a restart.
func (srv *Server) commitSettings(ctx context.Context, plan *settingsPlan) error {
	if _, err := srv.settings.putRecord(ctx, plan.record); err != nil {
		return &commitError{err}
	}
	// The history first: a change in effect is always in the history.
	refresh := plan.fullRefresh && plan.result.DefinitionChanged
	entry, err := srv.settings.appendEntry(ctx, plan.name, settingsEntry{Actor: plan.meta.actor, Action: plan.meta.action,
		Reason: plan.meta.reason, Restores: plan.meta.restores, FullRefresh: refresh, ETag: overridesVersion(plan.overrides),
		SettingsHash: plan.result.SettingsHash, Saved: plan.overrides, Effective: plan.record.Settings})
	if err != nil {
		return &commitError{err}
	}
	if err := srv.settings.put(ctx, plan.name, plan.overrides, refresh); err != nil {
		if undo := srv.settings.dropEntry(context.WithoutCancel(ctx), plan.name, entry.Version); undo != nil {
			err = errors.Join(err, fmt.Errorf("and the history entry could not be taken out (it is when the server starts): %w", undo))
		}
		return &commitError{err}
	}
	plan.entry = entry.Version
	if plan.result.DefinitionChanged {
		srv.redeployable(plan.name, plan.spec)
	}
	return nil
}

// applyNow applies a change that keeps the definition (with settingsMu
// held).
func (srv *Server) applyNow(ctx context.Context, plan *settingsPlan) settingsOutcome {
	committed := false
	_, err := srv.svc.Change(ctx, plan.name, schedule.Change{Trigger: plan.trigger, Compute: plan.compute,
		Policy: plan.policy, Settings: plan.result.SettingsHash, Actor: plan.meta.actor, Commit: func() error {
			if err := srv.commitSettings(ctx, plan); err != nil {
				return err
			}
			committed = true
			return nil
		}})
	if err != nil {
		if committed {
			// The scheduler refused the change after the file was
			// written: put the old file back.
			if undo := srv.settings.put(context.WithoutCancel(ctx), plan.name, plan.previous, false); undo != nil {
				err = errors.Join(err, fmt.Errorf("and the saved settings could not be put back: %w", undo))
			} else if undo := srv.settings.dropEntry(context.WithoutCancel(ctx), plan.name, plan.entry); undo != nil {
				err = errors.Join(err, fmt.Errorf("and the history entry could not be taken out: %w", undo))
			}
		}
		return settingsOutcome{status: changeStatus(err), err: err}
	}
	return srv.saved(plan, 0)
}

// applyPending applies a change of definition at the pipeline's next idle
// point, and sends its outcome to pending.done.
func (srv *Server) applyPending(ctx context.Context, pending *pendingChange) {
	plan := pending.plan
	name := plan.name
	defer pending.cancel()
	updateID, err := srv.svc.Change(ctx, name, schedule.Change{Trigger: plan.trigger, Compute: plan.compute,
		Policy: plan.policy, Definition: plan.candidate, Reason: "settings changed", FullRefresh: plan.fullRefresh,
		Settings: plan.result.SettingsHash, Actor: plan.meta.actor, Wait: true, Commit: func() error {
			if err := srv.settings.check("commit"); err != nil {
				return &commitError{err}
			}
			srv.settingsMu.Lock()
			defer srv.settingsMu.Unlock()
			if srv.pending[name] != pending {
				return errSuperseded
			}
			// The tables may have moved on while the change waited: plan
			// it again now that nothing runs.
			check := &changeResult{}
			srv.planChanges(ctx, name, plan.candidate, check)
			if check.ChangesUnknown == "" {
				plan.result.Changes, plan.result.NeedsFullRefresh = check.Changes, check.NeedsFullRefresh
				if check.NeedsFullRefresh && !plan.fullRefresh {
					return errors.New("a table's change became breaking while the change waited: save it again with full_refresh=true")
				}
			}
			if err := srv.commitSettings(ctx, plan); err != nil {
				return err
			}
			delete(srv.pending, name)
			return nil
		}})
	srv.settingsMu.Lock()
	if srv.pending[name] == pending {
		delete(srv.pending, name)
	}
	srv.settingsMu.Unlock()
	if err != nil {
		if !errors.Is(err, errSuperseded) && !errors.Is(err, context.Canceled) {
			srv.rec.ActionEvent(name, plan.meta.actor, "settings_failed", "error", "a settings change was not applied: "+err.Error())
		}
		pending.done <- settingsOutcome{status: changeStatus(err), err: err}
		return
	}
	if plan.fullRefresh {
		srv.watchRefresh(name, pending.since)
	}
	srv.settingsMu.Lock()
	outcome := srv.saved(plan, updateID)
	srv.settingsMu.Unlock()
	pending.done <- outcome
}

// saved completes the answer of a change that applied (with settingsMu
// held).
func (srv *Server) saved(plan *settingsPlan, updateID int64) settingsOutcome {
	result := plan.result
	if updateID > 0 {
		result.UpdateID = strconv.FormatInt(updateID, 10)
	}
	result.HistoryVersion = plan.entry
	message := "settings saved"
	switch plan.meta.action {
	case actionReset:
		message = "settings reset to stream.yaml"
	case actionRollback:
		message = fmt.Sprintf("settings rolled back to version %d", plan.meta.restores)
	}
	message += fmt.Sprintf(" as version %d", plan.entry)
	if result.UpdateID != "" {
		message += "; update " + result.UpdateID + " applies them"
	}
	message += " (settings " + shortHash(result.SettingsHash) + ")"
	if plan.meta.reason != "" {
		message += ": " + plan.meta.reason
	}
	srv.rec.ActionEvent(plan.name, plan.meta.actor, "settings_saved", "info", message)
	srv.notifySettings(plan, message)
	settings, err := srv.settingsLocked(plan.name)
	if err != nil {
		return settingsOutcome{status: http.StatusInternalServerError, err: err}
	}
	result.Settings, result.Version = settings, settings.Version
	result.Message = "saved"
	return settingsOutcome{status: http.StatusOK, result: result}
}

// changeStatus is the HTTP status of a change that failed.
func changeStatus(err error) int {
	if errors.Is(err, schedule.ErrStopped) {
		return http.StatusServiceUnavailable
	}
	if _, failed := errors.AsType[*commitError](err); failed {
		return http.StatusInternalServerError
	}
	return http.StatusConflict
}

// shortHash is the start of a settings hash, as people read it.
func shortHash(hash string) string {
	if len(hash) > 12 {
		return hash[:12]
	}
	return hash
}

// watchRefresh clears the pipeline's pending full refresh once a full
// refresh queued after since completes.
func (srv *Server) watchRefresh(name string, since time.Time) {
	srv.mu.Lock()
	ctx := srv.runCtx
	if ctx == nil || srv.watching[name] {
		srv.mu.Unlock()
		return
	}
	srv.watching[name] = true
	srv.mu.Unlock()
	go func() {
		defer func() {
			srv.mu.Lock()
			delete(srv.watching, name)
			srv.mu.Unlock()
		}()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			for _, update := range srv.rec.Updates(name, 0, 20) {
				if update.FullRefresh && update.State == observe.UpdateCompleted && !update.Queued.Before(since.Add(-time.Second)) {
					srv.settingsMu.Lock()
					err := srv.settings.clearRefresh(ctx, name)
					srv.settingsMu.Unlock()
					if err != nil {
						srv.cfg.log.Warn("server: clear the pending full refresh", "pipeline", name, "error", err)
					}
					return
				}
			}
		}
	}()
}

// recordOf resolves the settings of a pipeline with the layers on top of
// stream.yaml (or its code) into one record.
func (srv *Server) recordOf(name string, layers ...config.Overrides) (settingsRecord, error) {
	record := settingsRecord{Version: recordVersion, Pipeline: name}
	source, declared := srv.declared(name)
	if declared != nil {
		effective, err := source.Effective(declared, layers...)
		if err != nil {
			return record, err
		}
		record.Settings = viewOf(effective)
		return record, nil
	}
	view := settingsView{Trigger: specOfSchedule(srv.cfg.declaredTriggers[name]), Compute: schedule.DefaultPool,
		Parameters: map[string]string{}}
	for _, layer := range layers {
		if layer.Trigger != nil {
			view.Trigger = *layer.Trigger
		}
		if layer.Compute != nil {
			view.Compute = *layer.Compute
		}
	}
	record.Settings = view
	return record, nil
}

// codeOnly names the first override a Go pipeline cannot take, or "".
func codeOnly(overrides config.Overrides) string {
	rest := overrides
	rest.Trigger, rest.Compute = nil, nil
	if rest.IsZero() {
		return ""
	}
	for _, field := range config.OverridableFields {
		value := reflect.ValueOf(rest).FieldByNameFunc(func(name string) bool {
			return strings.EqualFold(strings.ReplaceAll(field, "_", ""), name)
		})
		if value.IsValid() && !value.IsZero() {
			return field
		}
	}
	return "its definition"
}

// specChanged reports whether two specs build different definitions. The
// compute pool alone does not change the definition: the scheduler applies
// it.
func specChanged(before, after sqlproject.Spec) bool {
	before.Compute, after.Compute = "", ""
	return !reflect.DeepEqual(before, after)
}

// rowsChanged reports whether two specs give different rows: the compute
// pool and the parallelism do not (ADR-0012), anything else may.
func rowsChanged(before, after sqlproject.Spec) bool {
	before.Parallelism, after.Parallelism = 0, 0
	return specChanged(before, after)
}

// redeployable keeps the editor's deployment spec of the pipeline in step
// with its settings, so that a deployment from the editor keeps them.
func (srv *Server) redeployable(name string, spec sqlproject.Spec) {
	srv.editor.mutex.Lock()
	defer srv.editor.mutex.Unlock()
	if current, ok := srv.cfg.deployments[name]; ok {
		spec.Files = current.Files
		srv.cfg.deployments[name] = spec
	}
}

// buildPipeline loads the SQL project again with one pipeline's spec
// replaced, so that the pipeline reads the other pipelines' tables as it
// did at start, and returns that pipeline.
func (srv *Server) buildPipeline(name string, spec sqlproject.Spec) (*sqlproject.Pipeline, error) {
	source := srv.cfg.source
	specs, err := sqlproject.SpecsOf(source, srv.settings.all())
	if err != nil {
		return nil, err
	}
	for i := range specs {
		if specs[i].Name == name {
			specs[i] = spec
		}
	}
	project, err := sqlproject.Load(sqlproject.Options{Root: source.Dir, Storage: source.Storage,
		Checkpoints: source.Checkpoints, Opener: srv.cfg.opener, Secrets: srv.cfg.secrets}, specs)
	if err != nil {
		return nil, err
	}
	for _, pipeline := range project.Pipelines {
		if pipeline.Name() == name {
			return pipeline, nil
		}
	}
	return nil, fmt.Errorf("pipeline %s is not in the project", name)
}

// compile compiles a pipeline's plan for change planning.
func compile(ctx context.Context, pipeline *sqlproject.Pipeline) (*plan.Program, error) {
	logical, err := pipeline.Plan()
	if err != nil {
		return nil, err
	}
	return plan.Compile(ctx, logical)
}

// viewsOf turns the engine's decisions into the API's, and says whether one
// is breaking.
func viewsOf(changes []engine.TableChange) (views []tableChangeView, breaking bool) {
	views = []tableChangeView{}
	for _, change := range changes {
		views = append(views, tableChangeView{Table: change.Table, Decision: string(change.Decision), Reason: change.Reason,
			Action: string(change.Action), Category: string(change.Category)})
		breaking = breaking || change.Decision == engine.DecisionBreaking
	}
	return views, breaking
}

// planChanges fills the result with what the definition does to each
// table, compared with the pipeline's last commit.
func (srv *Server) planChanges(ctx context.Context, name string, candidate *sqlproject.Pipeline, result *changeResult) {
	program, err := compile(ctx, candidate)
	if err == nil {
		var changes []engine.TableChange
		if changes, err = engine.PlanChange(ctx, srv.svc.Checkpoints(), name, program); err == nil {
			result.Changes, result.NeedsFullRefresh = viewsOf(changes)
			return
		}
	}
	result.ChangesUnknown = err.Error()
}

// planRoundTrip fills the result with what a run with its own definition
// does to each table, and what the update after it does when it puts the
// pipeline's own definition back. It returns an error, for a 409, when the
// way back is breaking.
func (srv *Server) planRoundTrip(ctx context.Context, name string, candidate, own *sqlproject.Pipeline, result *changeResult) error {
	there, err := compile(ctx, candidate)
	var back *plan.Program
	if err == nil {
		back, err = compile(ctx, own)
	}
	var forward, backward []engine.TableChange
	if err == nil {
		forward, backward, err = engine.PlanRoundTrip(ctx, srv.svc.Checkpoints(), name, there, back)
	}
	if err != nil {
		result.ChangesUnknown = err.Error()
		return nil
	}
	var revertBreaking bool
	result.Changes, result.NeedsFullRefresh = viewsOf(forward)
	result.RevertChanges, revertBreaking = viewsOf(backward)
	for _, change := range forward {
		switch change.Decision {
		case engine.DecisionNewDataOnly:
			result.Warnings = append(result.Warnings, fmt.Sprintf("table %s keeps the rows this run writes after the run ends", change.Table))
		case engine.DecisionRecompute:
			result.Warnings = append(result.Warnings, fmt.Sprintf("table %s is computed again from its history for this run", change.Table))
		}
	}
	for _, change := range backward {
		switch change.Decision {
		case engine.DecisionNewDataOnly:
			result.Warnings = append(result.Warnings, fmt.Sprintf("table %s keeps the rows of this run after the pipeline's own settings are back", change.Table))
		case engine.DecisionRecompute:
			result.Warnings = append(result.Warnings, fmt.Sprintf("table %s is computed again from its history by the update after this run", change.Table))
		}
	}
	if revertBreaking {
		for _, change := range backward {
			if change.Decision == engine.DecisionBreaking {
				return fmt.Errorf("after this run, the pipeline's own settings could not be put back without a full refresh: table %s: %s; change the pipeline's settings instead", change.Table, change.Reason)
			}
		}
	}
	return nil
}

// handleRunWith runs one update with its own settings: body is a layer
// on top of the saved settings for that update alone. A body that changes
// nothing is a plain run (or full refresh).
func (srv *Server) handleRunWith(writer http.ResponseWriter, request *http.Request, body config.Overrides, dryRun, fullRefresh bool) {
	name := request.PathValue("p")
	ctx := request.Context()
	if body.Trigger != nil {
		writeError(writer, http.StatusBadRequest, "trigger: a run has no trigger of its own; change the pipeline's settings instead")
		return
	}
	if body.Timeout != nil || body.Retries != nil || body.Priority != nil {
		writeError(writer, http.StatusBadRequest, "timeout, retries and priority are settings of the pipeline, not of one run; change the pipeline's settings instead")
		return
	}
	if body.RunAs != nil {
		writeError(writer, http.StatusBadRequest, "run_as: a run runs as the pipeline's identity; an admin changes it in the pipeline's settings")
		return
	}
	if err := srv.pools().CheckOverrides(body); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	if err := srv.plainSecrets(body); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	srv.settingsMu.Lock()
	defer srv.settingsMu.Unlock()
	if srv.pending[name] != nil {
		writeError(writer, http.StatusConflict, "a settings change of "+name+" waits for the pipeline to be idle; run once it applies")
		return
	}
	result := &changeResult{Pipeline: name, DryRun: dryRun, Changes: []tableChangeView{}}
	saved := srv.settings.get(name)
	snapshot, _ := srv.svc.Snapshot(name)
	compute := ""
	var candidate *sqlproject.Pipeline
	var revertErr error
	// changesRows: the run's definition gives other rows than the
	// pipeline's own, which needs the editor role.
	changesRows := false
	source, declared := srv.declared(name)
	if declared == nil {
		if extra := codeOnly(body); extra != "" {
			writeError(writer, http.StatusConflict, "pipeline "+name+" is built in Go: a run can change only its compute, not "+extra)
			return
		}
		if body.Compute != nil && *body.Compute != snapshot.Compute {
			compute = *body.Compute
		}
	} else {
		if err := srv.unusedParameters(name, declared, saved, body); err != nil {
			writeError(writer, http.StatusBadRequest, err.Error())
			return
		}
		base, err := sqlproject.SpecOf(source, declared, saved)
		if err != nil {
			writeError(writer, http.StatusInternalServerError, err.Error())
			return
		}
		run, err := sqlproject.SpecOf(source, declared, saved, body)
		if err != nil {
			writeError(writer, http.StatusBadRequest, err.Error())
			return
		}
		if run.Compute != snapshot.Compute {
			compute = run.Compute
		}
		// The comparison is with the saved definition, which the
		// scheduler puts back as soon as the run ends.
		changesRows = rowsChanged(base, run)
		if specChanged(base, run) {
			result.DefinitionChanged = true
			if candidate, err = srv.buildPipeline(name, run); err != nil {
				writeError(writer, http.StatusBadRequest, err.Error())
				return
			}
			own, err := srv.buildPipeline(name, base)
			if err != nil {
				writeError(writer, http.StatusInternalServerError, err.Error())
				return
			}
			revertErr = srv.planRoundTrip(ctx, name, candidate, own, result)
		}
	}
	result.ComputeChanged = compute != ""
	if revertErr != nil {
		result.Message = revertErr.Error()
	}
	own := !result.DefinitionChanged && !result.ComputeChanged
	var record settingsRecord
	if !own {
		var err error
		if record, err = srv.recordOf(name, saved, body); err != nil {
			writeError(writer, http.StatusBadRequest, err.Error())
			return
		}
		if result.SettingsHash, _, err = record.hash(); err != nil {
			writeError(writer, http.StatusInternalServerError, err.Error())
			return
		}
	}
	if dryRun {
		writeJSON(writer, http.StatusOK, result)
		return
	}
	// A run with another definition writes other rows to the pipeline's
	// tables: an operator may run with another compute pool or
	// parallelism, but other parameters need the editor role.
	if changesRows && !srv.permit(writer, request, config.RoleEditor, name, "a run that changes the pipeline's definition") {
		return
	}
	if revertErr != nil {
		writeJSON(writer, http.StatusConflict, result)
		return
	}
	if result.NeedsFullRefresh && !fullRefresh {
		result.Message = "a table's change is breaking: run with full_refresh=true to rebuild the pipeline's tables"
		writeJSON(writer, http.StatusConflict, result)
		return
	}
	var err error
	var updateID int64
	if own {
		// Nothing of its own: the usual run, which also puts back the
		// pipeline's own definition if a run with its own left another.
		// It gets its update id when it starts.
		if fullRefresh {
			err = srv.svc.FullRefresh(name, schedule.By(actorOf(request)))
		} else {
			err = srv.svc.RunNow(name, schedule.By(actorOf(request)))
		}
	} else {
		if _, err := srv.settings.putRecord(ctx, record); err != nil {
			writeError(writer, http.StatusInternalServerError, err.Error())
			return
		}
		var prepare func() (engine.Pipeline, error)
		if candidate != nil {
			prepare = func() (engine.Pipeline, error) { return candidate, nil }
		}
		updateID, err = srv.svc.RunWith(ctx, name, schedule.RunOptions{Reason: runReason(body, compute),
			FullRefresh: fullRefresh, Compute: compute, Settings: result.SettingsHash, Actor: actorOf(request)}, prepare)
	}
	switch {
	case errors.Is(err, schedule.ErrStopped):
		writeError(writer, http.StatusServiceUnavailable, "the service is not running")
		return
	case errors.Is(err, schedule.ErrBusy):
		writeError(writer, http.StatusConflict, err.Error()+": wait for the running update to end")
		return
	case err != nil:
		writeError(writer, http.StatusConflict, err.Error())
		return
	}
	if updateID > 0 {
		result.UpdateID = strconv.FormatInt(updateID, 10)
	}
	result.Message = "queued"
	writeJSON(writer, http.StatusAccepted, result)
}

// runReason says what a run changes, for its history entry. It names the
// parameters, not their values: the values are in the run's settings
// record.
func runReason(overrides config.Overrides, compute string) string {
	var parts []string
	if len(overrides.Parameters) > 0 {
		parts = append(parts, "parameters "+strings.Join(slices.Sorted(maps.Keys(overrides.Parameters)), ", "))
	}
	if compute != "" {
		parts = append(parts, "compute "+compute)
	}
	if overrides.Parallelism != nil {
		parts = append(parts, "parallelism "+strconv.Itoa(*overrides.Parallelism))
	}
	rest := overrides
	rest.Parameters, rest.Compute, rest.Parallelism = nil, nil, nil
	if !rest.IsZero() {
		parts = append(parts, "other settings")
	}
	if len(parts) == 0 {
		return "run with the pipeline's own settings"
	}
	text := "run with " + strings.Join(parts, "; ")
	if len(text) > 200 {
		text = text[:197] + "..."
	}
	return text
}

// startSettings gets the saved settings ready before the service starts:
// it gives the pipelines that are not SQL pipelines of stream.yaml their
// saved trigger and compute pool (FromConfig built the others with theirs
// already), gives each pipeline the hash of its effective settings, and
// watches the full refreshes that saved changes still wait for. It
// returns the records of those settings, for writeRecords: writing them
// takes a while, and the service need not wait. A pipeline whose saved
// settings cannot be used does not run, with an error event that names
// the file.
func (srv *Server) startSettings(ctx context.Context) ([]settingsRecord, error) {
	srv.settingsMu.Lock()
	defer srv.settingsMu.Unlock()
	srv.mu.Lock()
	srv.runCtx = ctx
	srv.mu.Unlock()
	var code []string
	for _, name := range srv.svc.Names() {
		if _, declared := srv.declared(name); declared == nil {
			code = append(code, name)
		}
	}
	failed := srv.settings.load(ctx, code)
	if err := failed[""]; err != nil {
		return nil, err
	}
	if srv.refusesSaved() {
		maps.Copy(srv.ignored, srv.settings.setAside(code))
		failed = nil
	}
	for _, name := range code {
		err := failed[name]
		if err == nil {
			err = srv.applyCodeSettings(ctx, name)
		}
		if err != nil {
			// A Go pipeline cannot be taken out of the service: it is
			// paused instead, so it runs only when a person asks.
			srv.settings.forget(name)
			srv.skipped[name] = skipMessage(name, err) + "; the pipeline is paused"
			_ = srv.svc.Pause(name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(srv.skipped)) {
		srv.cfg.log.Error("server: pipeline not started", "pipeline", name, "error", srv.skipped[name])
		srv.rec.ServiceEvent(name, "settings_invalid", "error", srv.skipped[name])
	}
	started := time.Now()
	var records []settingsRecord
	for _, name := range srv.svc.Names() {
		record, err := srv.recordOf(name, srv.settings.get(name))
		if err != nil {
			srv.cfg.log.Warn("server: effective settings", "pipeline", name, "error", err)
			continue
		}
		hash, _, err := record.hash()
		if err != nil {
			srv.cfg.log.Warn("server: effective settings", "pipeline", name, "error", err)
			continue
		}
		records = append(records, record)
		// With saved settings refused, the history is left as it is: the
		// saved layer the server found does not apply.
		if _, skipped := srv.skipped[name]; !skipped && !srv.refusesSaved() {
			done, err := srv.settings.reconcile(ctx, name, srv.settings.get(name), record)
			if err != nil {
				srv.cfg.log.Warn("server: settings history", "pipeline", name, "error", err)
			} else if done != "" {
				srv.cfg.log.Info("server: settings history", "pipeline", name, "done", done)
			}
		}
		if _, err := srv.svc.Change(ctx, name, schedule.Change{Settings: hash}); err != nil {
			return nil, err
		}
		if srv.settings.refreshPending(name) {
			srv.watchRefresh(name, started)
		}
	}
	return records, nil
}

// writeRecords writes the effective settings records of the pipelines as
// the service starts.
func (srv *Server) writeRecords(ctx context.Context, records []settingsRecord) {
	for _, record := range records {
		if _, err := srv.settings.putRecord(ctx, record); err != nil && ctx.Err() == nil {
			srv.cfg.log.Warn("server: record the effective settings", "pipeline", record.Pipeline, "error", err)
		}
	}
}

// applyCodeSettings gives a Go pipeline its saved trigger and pool.
func (srv *Server) applyCodeSettings(ctx context.Context, name string) error {
	saved := srv.settings.get(name)
	var change schedule.Change
	if saved.Trigger != nil {
		spec, err := saved.Trigger.Trigger()
		if err != nil {
			return fmt.Errorf("saved settings of pipeline %s (%s): %w", name, settingsKey(name), err)
		}
		trigger, err := Trigger(spec)
		if err != nil {
			return fmt.Errorf("saved settings of pipeline %s (%s): %w", name, settingsKey(name), err)
		}
		change.Trigger = &trigger
	}
	if saved.Compute != nil {
		change.Compute = *saved.Compute
	}
	if _, err := srv.svc.Change(ctx, name, change); err != nil {
		return fmt.Errorf("saved settings of pipeline %s (%s): %w", name, settingsKey(name), err)
	}
	return nil
}

// skipMessage says why a pipeline does not run and how to go on.
func skipMessage(name string, err error) string {
	text := err.Error()
	if !strings.Contains(text, settingsKey(name)) {
		text = "saved settings of pipeline " + name + " (" + settingsKey(name) + " under the checkpoints): " + text
	}
	if !strings.Contains(text, "delete") {
		text += "; fix the file, or reset the settings (DELETE /api/pipelines/" + name + "/settings) to go back to stream.yaml, and restart"
	}
	return text
}
