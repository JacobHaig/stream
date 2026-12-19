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
	Name  string `json:"name"`
	Value string `json:"value"`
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
	Pipelines            []string `json:"pipelines"`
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
}

// tableChangeView is one table's decision for a proposed definition.
type tableChangeView struct {
	Table    string `json:"table"`
	Decision string `json:"decision"`
	Reason   string `json:"reason,omitempty"`
}

// changeResult says what a settings change or a run with its own settings
// does, or would do on a dry run.
type changeResult struct {
	Pipeline          string `json:"pipeline"`
	DryRun            bool   `json:"dry_run"`
	DefinitionChanged bool   `json:"definition_changed"`
	TriggerChanged    bool   `json:"trigger_changed,omitempty"`
	ComputeChanged    bool   `json:"compute_changed"`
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
	NeedsFullRefresh bool              `json:"needs_full_refresh"`
	UpdateID         string            `json:"update_id,omitempty"`
	Settings         *settingsResponse `json:"settings,omitempty"`
	Message          string            `json:"message,omitempty"`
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
	if _, found := srv.pipelineOr404(writer, name); !found {
		return
	}
	view, err := srv.settingsOf(name)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, view)
}

// settingsOf describes the settings of a pipeline.
func (srv *Server) settingsOf(name string) (*settingsResponse, error) {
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
		}}
	if savedAt, dated := srv.settings.updatedAt(name); dated {
		out.UpdatedAt = &savedAt
	}
	if snapshot, running := srv.svc.Snapshot(name); running {
		out.RunOverride = snapshot.RunOverride
	}
	out.Pools = srv.poolViews()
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
		item := parameterView{Name: parameter, Referenced: slices.Contains(referenced, parameter)}
		value, set := effective.Parameters[parameter]
		item.Value = value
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
			view.MemoryBound = formatSize(pool.MemoryBound)
		}
		if live, ok := running[pool.Name]; ok {
			view.Running, view.Pipelines = live.Running, live.Pipelines
		}
		out = append(out, view)
	}
	for _, pool := range extra {
		out = append(out, poolView{Name: pool.Name, MaxConcurrentUpdates: pool.MaxConcurrentUpdates, Running: pool.Running,
			Pipelines: pool.Pipelines})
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
		out.Ingestion.MemoryBound = formatSize(pipeline.Ingestion.MemoryBound)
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

// formatSize writes a byte count with the largest binary unit that divides
// it, as config reads it back.
func formatSize(size int64) string {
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
	srv.changeSettings(writer, request, overrides)
}

func (srv *Server) handleSettingsDelete(writer http.ResponseWriter, request *http.Request) {
	srv.changeSettings(writer, request, config.Overrides{})
}

// changeSettings saves a pipeline's whole set of overrides and applies
// them: the trigger and the compute pool at once, anything that changes
// the definition through a live replacement and one update.
func (srv *Server) changeSettings(writer http.ResponseWriter, request *http.Request, overrides config.Overrides) {
	name := request.PathValue("p")
	if _, found := srv.pipelineOr404(writer, name); !found {
		return
	}
	dryRun, fullRefresh := queryFlag(request, "dry_run"), queryFlag(request, "full_refresh")
	ctx := request.Context()
	srv.settingsMu.Lock()
	defer srv.settingsMu.Unlock()

	result := &changeResult{Pipeline: name, DryRun: dryRun, Changes: []tableChangeView{}}
	previous := srv.settings.get(name)
	source, declared := srv.declared(name)
	if declared == nil {
		if extra := codeOnly(overrides); extra != "" {
			writeError(writer, http.StatusConflict, "pipeline "+name+" is built in Go: only its trigger and compute can change here, not "+extra)
			return
		}
	}
	if err := srv.pools().CheckOverrides(overrides); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	if overrides.Trigger != nil && strings.EqualFold(overrides.Trigger.Kind, string(config.TriggerOnce)) {
		writeError(writer, http.StatusBadRequest, "trigger: once is for stream run --once")
		return
	}

	if declared != nil {
		if err := srv.unusedParameters(name, declared, previous, overrides); err != nil {
			writeError(writer, http.StatusBadRequest, err.Error())
			return
		}
	}

	// What changes.
	var trigger *schedule.Trigger
	nextCompute := schedule.DefaultPool
	var candidate *sqlproject.Pipeline
	var nextSpec sqlproject.Spec
	if declared != nil {
		before, err := sqlproject.SpecOf(source, declared, previous)
		if err != nil {
			writeError(writer, http.StatusInternalServerError, err.Error())
			return
		}
		nextSpec, err = sqlproject.SpecOf(source, declared, overrides)
		if err != nil {
			writeError(writer, http.StatusBadRequest, err.Error())
			return
		}
		nextCompute = nextSpec.Compute
		result.DefinitionChanged = specChanged(before, nextSpec)
		beforeEffective, _ := source.Effective(declared, previous)
		afterEffective, _ := source.Effective(declared, overrides)
		if beforeEffective.Trigger != afterEffective.Trigger {
			converted, err := Trigger(afterEffective.Trigger)
			if err != nil {
				writeError(writer, http.StatusBadRequest, "trigger: "+err.Error())
				return
			}
			trigger, result.TriggerChanged = &converted, true
		}
		if result.DefinitionChanged {
			if candidate, err = srv.buildPipeline(name, nextSpec); err != nil {
				writeError(writer, http.StatusBadRequest, err.Error())
				return
			}
			srv.planChanges(ctx, name, candidate, result)
		}
	} else {
		code := srv.cfg.declaredTriggers[name]
		converted := code
		if overrides.Trigger != nil {
			spec, _ := overrides.Trigger.Trigger()
			var err error
			if converted, err = Trigger(spec); err != nil {
				writeError(writer, http.StatusBadRequest, "trigger: "+err.Error())
				return
			}
		}
		if current, known := srv.svc.Trigger(name); !known || current.String() != converted.String() {
			trigger, result.TriggerChanged = &converted, true
		}
		if overrides.Compute != nil {
			nextCompute = *overrides.Compute
		}
	}
	if snapshot, running := srv.svc.Snapshot(name); running && snapshot.Compute != nextCompute {
		result.ComputeChanged = true
	}
	if dryRun {
		writeJSON(writer, http.StatusOK, result)
		return
	}
	if result.NeedsFullRefresh && !fullRefresh {
		result.Message = "a table's change is breaking: save with full_refresh=true to rebuild the pipeline's tables"
		writeJSON(writer, http.StatusConflict, result)
		return
	}

	// Apply, in an order that can be undone: the file, the trigger, then
	// the definition, which is the one step that cannot be taken back.
	if err := srv.settings.put(ctx, name, overrides); err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	undo := func(cause error, status int) {
		if err := srv.settings.put(context.WithoutCancel(ctx), name, previous); err != nil {
			cause = errors.Join(cause, fmt.Errorf("and the saved settings could not be put back: %w", err))
		}
		writeError(writer, status, cause.Error())
	}
	var oldTrigger schedule.Trigger
	if trigger != nil {
		oldTrigger, _ = srv.svc.Trigger(name)
		if err := srv.svc.SetTrigger(name, *trigger); err != nil {
			undo(err, http.StatusConflict)
			return
		}
	}
	if result.DefinitionChanged {
		opts := []schedule.ReplaceOption{schedule.ReplaceReason("settings changed")}
		if fullRefresh {
			opts = append(opts, schedule.RefreshAfterReplace())
		}
		revision := "settings " + time.Now().UTC().Format(time.RFC3339)
		updateID, err := srv.svc.Replace(ctx, name, func() (engine.Pipeline, string, error) { return candidate, revision, nil }, opts...)
		if err != nil {
			if trigger != nil {
				_ = srv.svc.SetTrigger(name, oldTrigger)
			}
			status := http.StatusConflict
			if errors.Is(err, schedule.ErrStopped) {
				status = http.StatusServiceUnavailable
			}
			undo(err, status)
			return
		}
		result.UpdateID = strconv.FormatInt(updateID, 10)
		srv.redeployable(name, nextSpec)
	}
	if result.ComputeChanged {
		if err := srv.svc.SetCompute(name, nextCompute); err != nil {
			writeError(writer, http.StatusInternalServerError, err.Error())
			return
		}
	}
	settings, err := srv.settingsOf(name)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	result.Settings = settings
	result.Message = "saved"
	writeJSON(writer, http.StatusOK, result)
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
		Checkpoints: source.Checkpoints, Opener: srv.cfg.opener}, specs)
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
		views = append(views, tableChangeView{Table: change.Table, Decision: string(change.Decision), Reason: change.Reason})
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

// runRequest is the optional body of POST /api/pipelines/{p}/run: settings
// for this run alone, on top of the saved ones.
type runRequest struct {
	config.Overrides `json:",inline"`
	FullRefresh      bool `json:"full_refresh"`
	DryRun           bool `json:"dry_run"`
}

// handleRunWith runs one update with its own settings. A body that changes
// nothing is a plain run (or full refresh).
func (srv *Server) handleRunWith(writer http.ResponseWriter, request *http.Request, body runRequest) {
	name := request.PathValue("p")
	ctx := request.Context()
	if body.Trigger != nil {
		writeError(writer, http.StatusBadRequest, "trigger: a run has no trigger of its own; change the pipeline's settings instead")
		return
	}
	if err := srv.pools().CheckOverrides(body.Overrides); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	srv.settingsMu.Lock()
	defer srv.settingsMu.Unlock()
	result := &changeResult{Pipeline: name, DryRun: body.DryRun, Changes: []tableChangeView{}}
	saved := srv.settings.get(name)
	snapshot, _ := srv.svc.Snapshot(name)
	compute := ""
	var candidate *sqlproject.Pipeline
	var revertErr error
	source, declared := srv.declared(name)
	if declared == nil {
		if extra := codeOnly(body.Overrides); extra != "" {
			writeError(writer, http.StatusConflict, "pipeline "+name+" is built in Go: a run can change only its compute, not "+extra)
			return
		}
		if body.Compute != nil && *body.Compute != snapshot.Compute {
			compute = *body.Compute
		}
	} else {
		if err := srv.unusedParameters(name, declared, saved, body.Overrides); err != nil {
			writeError(writer, http.StatusBadRequest, err.Error())
			return
		}
		base, err := sqlproject.SpecOf(source, declared, saved)
		if err != nil {
			writeError(writer, http.StatusInternalServerError, err.Error())
			return
		}
		run, err := sqlproject.SpecOf(source, declared, saved, body.Overrides)
		if err != nil {
			writeError(writer, http.StatusBadRequest, err.Error())
			return
		}
		if run.Compute != snapshot.Compute {
			compute = run.Compute
		}
		// The comparison is with the saved definition, which the
		// scheduler puts back as soon as the run ends.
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
	if body.DryRun {
		writeJSON(writer, http.StatusOK, result)
		return
	}
	if revertErr != nil {
		writeJSON(writer, http.StatusConflict, result)
		return
	}
	if result.NeedsFullRefresh && !body.FullRefresh {
		result.Message = "a table's change is breaking: run with full_refresh to rebuild the pipeline's tables"
		writeJSON(writer, http.StatusConflict, result)
		return
	}
	var err error
	var updateID int64
	switch {
	case !result.DefinitionChanged && !result.ComputeChanged:
		// Nothing of its own: the usual run, which also puts back the
		// pipeline's own definition if a run with its own left another.
		if body.FullRefresh {
			err = srv.svc.FullRefresh(name)
		} else {
			err = srv.svc.RunNow(name)
		}
		if err == nil {
			if current, found := srv.rec.CurrentSummary(name); found {
				updateID = current.ID
			}
		}
	default:
		var prepare func() (engine.Pipeline, error)
		if candidate != nil {
			prepare = func() (engine.Pipeline, error) { return candidate, nil }
		}
		updateID, err = srv.svc.RunWith(ctx, name, schedule.RunOptions{Reason: runReason(body.Overrides, compute),
			FullRefresh: body.FullRefresh, Compute: compute}, prepare)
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

// runReason says what a run changes, for its history entry.
func runReason(overrides config.Overrides, compute string) string {
	var parts []string
	if len(overrides.Parameters) > 0 {
		var pairs []string
		for _, name := range slices.Sorted(maps.Keys(overrides.Parameters)) {
			pairs = append(pairs, name+"="+overrides.Parameters[name])
		}
		parts = append(parts, "parameters "+strings.Join(pairs, ", "))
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

// applySavedSettings gives the pipelines that are not SQL pipelines of
// stream.yaml their saved trigger and compute pool, before the service
// starts. FromConfig built the others with their saved settings already.
func (srv *Server) applySavedSettings(ctx context.Context) error {
	var names []string
	for _, name := range srv.svc.Names() {
		if _, declared := srv.declared(name); declared == nil {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	if err := srv.settings.load(ctx, names); err != nil {
		return err
	}
	for _, name := range names {
		saved := srv.settings.get(name)
		if saved.Trigger != nil {
			spec, err := saved.Trigger.Trigger()
			if err != nil {
				return fmt.Errorf("saved settings of pipeline %s: %w", name, err)
			}
			trigger, err := Trigger(spec)
			if err == nil {
				err = srv.svc.SetTrigger(name, trigger)
			}
			if err != nil {
				return fmt.Errorf("saved settings of pipeline %s: %w", name, err)
			}
		}
		if saved.Compute != nil {
			if err := srv.svc.SetCompute(name, *saved.Compute); err != nil {
				return err
			}
		}
	}
	return nil
}
