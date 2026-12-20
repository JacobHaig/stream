package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/server"
	"github.com/uhstray-io/stream/storage"
)

func init() {
	Register(&Command{
		Name:    "settings",
		Summary: "show, compare, change, reset, export or roll back the saved settings of a pipeline",
		Usage:   "stream settings show|diff|set|reset|export|history|rollback PIPELINE [DIR|stream.yaml] [flags]\n       stream settings drift [DIR|stream.yaml] [flags]",
		Help: `Settings come in layers: stream's defaults, the compute pool, stream.yaml,
and the settings saved while 'stream serve' runs (from the dashboard, the
API or this command), in <checkpoints>/_settings/<pipeline>.json. A saved
setting wins over stream.yaml until it is reset.

Actions
  show    every setting in effect, where it comes from, and the value in
          stream.yaml when the saved layer changes it.
  diff    only the settings where the saved layer differs from stream.yaml.
          With --exit-code, exit 1 when there is a difference.
  set     change some saved settings and keep the others. It needs a
          running server: the server checks the change, applies it and
          says what each table will do. --dry-run saves nothing.
  reset   forget the saved settings, so stream.yaml applies again. It
          needs a running server.
  export  print the saved settings that differ from stream.yaml as
          stream.yaml keys, under the target's pipelines key when a
          target applies, else for the pipeline's entry. Merge them into
          stream.yaml, then run 'stream settings reset PIPELINE'.
  drift   every pipeline whose saved settings differ from stream.yaml for
          the target. Exit 1 when one does: a check for CI.
  history every saved version, newest first: who saved it, when, why,
          and the settings hash. It needs a running server.
  rollback --version N
          save the settings of version N again, as a new version. It
          needs a running server, and takes --dry-run and --full-refresh
          as set does. Version 0 is no saved settings (stream.yaml).

Comparing two versions
  diff --from N --to M compares two versions of the history, field by
  field, in effect and in the saved layer. It needs a running server.
  Without --from, the version before --to; without --to, the current one.
  Version 0 is no saved settings (stream.yaml as it is now).

Who and why
  The server records the name of the token the command sends as the
  actor of each change. --reason says why, for set, reset and rollback.
  set, reset and rollback send the version they read in If-Match: if
  someone else saved a change in between, the server refuses (412) and
  nothing changes; run the command again.

Where the settings come from
  With --server (or $STREAM_SERVER), the command asks the running server.
  Without it, show, diff, export and drift read DIR/stream.yaml (DIR
  defaults to the current folder) and the saved file under its
  checkpoints. There, SOURCE is "saved" or "stream.yaml" (which includes
  stream's defaults and the target).

Targets
  --target NAME (or $STREAM_TARGET) applies a target of stream.yaml: its
  checkpoints hold its saved settings, and drift is against the file as
  the target makes it. With --server, the server runs its own target;
  --target then checks that it is the one named. A target with
  saved_settings: refuse takes no saved settings: set and rollback are
  refused, and a saved file found there does not apply (show and drift
  list it as not applied; reset deletes it).

Changing settings with set
  --param NAME=VALUE        set a parameter; may repeat
  --compute POOL            run in a compute pool of stream.yaml
  --trigger KIND            every, on_arrival, cron, continuous or manual
  --every, --settle         the durations of every and on_arrival (30s, 5m)
  --cron, --timezone        the expression and zone of cron
  --unset FIELD             drop a field from the saved layer, such as
                            trigger, ingestion.mode or parameters.region;
                            may repeat
  A change that a table cannot take without a full refresh is refused;
  add --full-refresh to rebuild the pipeline's tables.

Examples
  stream settings show shop
  stream settings diff shop --exit-code
  stream settings set shop --server 127.0.0.1:8081 --param min_amount=100 --dry-run
  stream settings set shop --trigger every --every 30s --unset parameters.region
  stream settings export shop --target prod >> notes.yaml
  stream settings drift --target prod
  stream settings history shop --server 127.0.0.1:8081
  stream settings diff shop --server 127.0.0.1:8081 --from 3 --to 5
  stream settings rollback shop --server 127.0.0.1:8081 --version 3 --reason "bad parameter"

Exit status: 0 on success, 1 on errors (and for diff --exit-code with a
difference, and drift with a pipeline that drifts), 2 for a usage error.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			options := &settingsOptions{}
			options.server.register(flags, "`URL` of a running stream serve, such as http://127.0.0.1:8081 (default $"+ServerEnv+"); without it, read the files")
			options.target.register(flags)
			flags.StringVar(&options.checkpoints, "checkpoints", "", "checkpoint `URL` that holds the saved settings, without --server (default: from stream.yaml)")
			flags.BoolVar(&options.asJSON, "json", false, "print JSON")
			flags.BoolVar(&options.dryRun, "dry-run", false, "set and reset: say what would change, and save nothing")
			flags.BoolVar(&options.fullRefresh, "full-refresh", false, "set and reset: accept a change that rebuilds the pipeline's tables")
			flags.BoolVar(&options.exitCode, "exit-code", false, "diff: exit 1 when the saved settings differ from stream.yaml, or the two versions differ")
			flags.StringVar(&options.reason, "reason", "", "set, reset and rollback: why, for the settings history (one line)")
			flags.StringVar(&options.fromVersion, "from", "", "diff: the older `version` of the history to compare (needs --server)")
			flags.StringVar(&options.toVersion, "to", "", "diff: the newer `version` of the history to compare (needs --server)")
			flags.StringVar(&options.version, "version", "", "rollback: the `version` of the history to save again")
			options.change.register(flags)
			return func(ctx context.Context, env *Env, args []string) error {
				options.project = "."
				if len(args) > 0 && args[0] == "drift" {
					if len(args) > 2 {
						return usageError("drift takes at most one folder or stream.yaml, got %d arguments", len(args)-1)
					}
					if len(args) == 2 {
						options.project, options.projectGiven = args[1], true
					}
					if options.change.given() || options.fromVersion != "" || options.toVersion != "" || options.version != "" || options.reason != "" {
						return usageError("drift takes only --target, --server, --checkpoints and --json")
					}
					return settingsDrift(ctx, env, options)
				}
				if len(args) < 2 || len(args) > 3 {
					return usageError("want an action, a pipeline and at most one folder or stream.yaml, got %d arguments", len(args))
				}
				action, pipeline := args[0], args[1]
				if len(args) == 3 {
					options.project, options.projectGiven = args[2], true
				}
				if !slices.Contains([]string{"show", "diff", "set", "reset", "export", "history", "rollback"}, action) {
					return usageError("unknown action %q: want show, diff, set, reset, export, history, rollback or drift", action)
				}
				if action != "set" && options.change.given() {
					return usageError("only set takes the flags that change a setting")
				}
				if action != "diff" && (options.fromVersion != "" || options.toVersion != "") {
					return usageError("only diff takes --from and --to")
				}
				if (action == "rollback") != (options.version != "") {
					return usageError("rollback needs --version N, and only rollback takes it")
				}
				if options.reason != "" && !slices.Contains([]string{"set", "reset", "rollback"}, action) {
					return usageError("only set, reset and rollback take --reason")
				}
				return settingsCommand(ctx, env, action, pipeline, options)
			}
		},
	})
}

type settingsOptions struct {
	server       serverOptions
	target       targetFlag
	project      string
	projectGiven bool
	checkpoints  string
	asJSON       bool
	dryRun       bool
	fullRefresh  bool
	exitCode     bool
	change       settingsChange
	// reason says why, for the history; from and to are the versions diff
	// compares, version the one rollback saves again (as text: empty is
	// not given).
	reason      string
	fromVersion string
	toVersion   string
	version     string
}

// settingsDocument is a pipeline's settings, as GET
// /api/pipelines/{p}/settings returns them; without a server, the command
// builds the same document from the files.
type settingsDocument struct {
	Pipeline string   `json:"pipeline"`
	Editable []string `json:"editable,omitempty"`
	// File and Effective are the settings as stream.yaml gives them and
	// as they apply, each as the API writes them.
	File      any               `json:"file"`
	Saved     config.Overrides  `json:"saved"`
	Effective any               `json:"effective"`
	Sources   map[string]string `json:"sources,omitempty"`
	// Parameters lists every parameter that is set or that the SQL uses.
	Parameters  []settingsParameter `json:"parameters"`
	Missing     []string            `json:"missing"`
	RunOverride *struct {
		UpdateID string `json:"update_id"`
		Reason   string `json:"reason"`
	} `json:"run_override,omitempty"`
	Pools []struct {
		Name string `json:"name"`
	} `json:"pools,omitempty"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
	// Version is the version of the saved layer that a change sends back
	// in If-Match; HistoryVersion its number in the settings history.
	// Both are the server's only.
	Version        string `json:"version,omitempty"`
	HistoryVersion int64  `json:"history_version,omitempty"`
	// Problems are the reasons the saved settings cannot apply, found
	// without a server.
	Problems []string `json:"problems,omitempty"`
	// Target is the target of stream.yaml that applies; SavedSettings is
	// "refuse" when only the file counts, and Ignored then holds a saved
	// layer that does not apply.
	Target        string            `json:"target,omitempty"`
	SavedSettings string            `json:"saved_settings,omitempty"`
	Ignored       *config.Overrides `json:"ignored,omitempty"`
}

type settingsParameter struct {
	Name string `json:"name"`
	// Type is the parameter's type (string when stream.yaml declares
	// none); Secret names the secret its value refers to.
	Type       string  `json:"type"`
	Value      string  `json:"value"`
	Secret     string  `json:"secret,omitempty"`
	File       *string `json:"file,omitempty"`
	Saved      *string `json:"saved,omitempty"`
	Source     string  `json:"source"`
	Referenced bool    `json:"referenced"`
}

// settingsResult is what a change of settings does, as PUT and DELETE
// return it.
type settingsResult struct {
	Pipeline          string `json:"pipeline"`
	DryRun            bool   `json:"dry_run"`
	DefinitionChanged bool   `json:"definition_changed"`
	TriggerChanged    bool   `json:"trigger_changed"`
	ComputeChanged    bool   `json:"compute_changed"`
	Changes           []struct {
		Table    string `json:"table"`
		Decision string `json:"decision"`
		Reason   string `json:"reason"`
		Category string `json:"category"`
	} `json:"changes"`
	ChangesUnknown   string   `json:"changes_unknown"`
	Warnings         []string `json:"warnings"`
	NeedsFullRefresh bool     `json:"needs_full_refresh"`
	UpdateID         string   `json:"update_id"`
	Pending          bool     `json:"pending"`
	HistoryVersion   int64    `json:"history_version"`
	Message          string   `json:"message"`
}

func settingsCommand(ctx context.Context, env *Env, action, pipeline string, options *settingsOptions) error {
	remote := strings.TrimSpace(options.server.address) != ""
	if remote && options.projectGiven {
		fmt.Fprintf(env.Stderr, "stream settings: %s is not read: the settings come from the server at %s\n",
			options.project, strings.TrimSpace(options.server.address))
	}
	versions := action == "diff" && (options.fromVersion != "" || options.toVersion != "")
	switch {
	case action == "set" || action == "reset" || action == "rollback" || action == "history" || versions:
		if !remote {
			what := action
			if versions {
				what = "diff --from --to"
			}
			return usageError("%s needs a running server: give --server URL or set %s", what, ServerEnv)
		}
		if action == "set" && !options.change.given() {
			return usageError("set needs a change, such as --param NAME=VALUE, --compute POOL or --unset FIELD")
		}
		client, err := options.server.client(defaultServer)
		if err != nil {
			return usageError("%v", err)
		}
		switch action {
		case "history":
			return settingsHistory(ctx, env, client, pipeline, options)
		case "diff":
			return diffVersions(ctx, env, client, pipeline, options)
		}
		return changeSettings(ctx, env, client, action, pipeline, options)
	}
	var document *settingsDocument
	var raw []byte
	if remote {
		if options.checkpoints != "" {
			return usageError("--checkpoints is for reading the files; the server knows its own")
		}
		client, err := options.server.client(defaultServer)
		if err != nil {
			return usageError("%v", err)
		}
		if action == "export" {
			return exportRemote(ctx, env, client, pipeline, options)
		}
		if raw, err = client.request(ctx, http.MethodGet, pipelinePath(pipeline, "settings"), nil, nil); err != nil {
			return err
		}
		document = &settingsDocument{}
		if err := decodeAnswer("settings", raw, document); err != nil {
			return err
		}
	} else {
		if action == "export" {
			return exportLocal(ctx, env, pipeline, options)
		}
		var err error
		if document, err = localSettings(ctx, options.project, pipeline, options.checkpoints, options.target); err != nil {
			return err
		}
	}
	if remote {
		if err := sameTarget(options.target, document.Target); err != nil {
			return err
		}
	}
	switch action {
	case "show":
		return showSettings(env, document, raw, options.asJSON, remote)
	}
	return diffSettings(env, document, options)
}

// localSettings builds the settings document of a pipeline from
// stream.yaml and the saved file, the way the server does.
func localSettings(ctx context.Context, project, name, checkpoints string, target targetFlag) (*settingsDocument, error) {
	cfg, err := config.ForService(project, target.options()...)
	if err != nil {
		return nil, err
	}
	declared := cfg.Pipeline(name)
	if declared == nil {
		names := make([]string, len(cfg.Pipelines))
		for index, pipeline := range cfg.Pipelines {
			names[index] = pipeline.Name
		}
		return nil, fmt.Errorf("no pipeline %q in %s (pipelines: %s)", name, project, strings.Join(names, ", "))
	}
	if checkpoints == "" {
		checkpoints = cfg.Checkpoints
	} else if checkpoints, err = absURL(checkpoints); err != nil {
		return nil, err
	}
	if open := server.S3Opener(cfg); open != nil {
		ctx = storage.WithOpener(ctx, open)
	}
	savedAll, err := server.SavedSettings(ctx, checkpoints, []string{name})
	if err != nil {
		return nil, err
	}
	saved := savedAll[name]
	file, err := cfg.Effective(declared)
	if err != nil {
		return nil, err
	}
	document := &settingsDocument{Pipeline: name, Editable: slices.Clone(config.OverridableFields), File: settingsValues(file),
		Saved: saved, Parameters: []settingsParameter{}, Missing: []string{}, Target: cfg.Target, SavedSettings: cfg.SavedSettings}
	if cfg.SavedSettings == config.SavedSettingsRefuse {
		// Only the file counts: a saved layer does not apply.
		if !saved.IsZero() {
			document.Ignored = &saved
		}
		saved, document.Saved = config.Overrides{}, config.Overrides{}
	}
	for _, pool := range cfg.Pools() {
		document.Pools = append(document.Pools, struct {
			Name string `json:"name"`
		}{pool.Name})
	}
	effective, err := cfg.Effective(declared, saved)
	if err != nil {
		document.Problems = append(document.Problems, "the saved settings cannot apply: "+err.Error())
		effective = file
	}
	document.Effective = settingsValues(effective)
	savedValues := flatSettings(saved)
	document.Sources = map[string]string{}
	for field := range flatSettings(document.Effective) {
		if strings.HasPrefix(field, "parameters.") {
			continue
		}
		document.Sources[field] = "stream.yaml"
		if _, set := savedValues[field]; set {
			document.Sources[field] = "saved"
		}
	}
	// The pool fills the parallelism and memory bound that nothing sets.
	if pool := cfg.Pool(effective.Compute); pool != nil {
		if document.Sources["parallelism"] == "stream.yaml" && declared.Parallelism == 0 && pool.Parallelism != 0 {
			document.Sources["parallelism"] = "compute"
		}
		if document.Sources["ingestion.memory_bound"] == "stream.yaml" && declared.Ingestion.MemoryBound == 0 && pool.MemoryBound != 0 {
			document.Sources["ingestion.memory_bound"] = "compute"
		}
	}

	referenced := referencedParameters(declared)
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
		item := settingsParameter{Name: parameter, Type: string(config.TypeString), Referenced: slices.Contains(referenced, parameter)}
		if declaredType := effective.ParameterTypes[parameter]; declaredType != "" {
			item.Type = string(declaredType)
		}
		value, set := effective.Parameters[parameter]
		item.Value = value
		item.Secret, _ = config.SecretReference(value)
		if fileValue, ok := file.Parameters[parameter]; ok {
			item.File, item.Source = &fileValue, "stream.yaml"
		}
		if savedValue, ok := saved.Parameters[parameter]; ok {
			item.Saved, item.Source = &savedValue, "saved"
		}
		if !set {
			document.Missing = append(document.Missing, parameter)
		}
		document.Parameters = append(document.Parameters, item)
	}
	return document, nil
}

// referencedParameters are the parameters the pipeline's SQL files use.
func referencedParameters(declared *config.Pipeline) []string {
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

// settingsValues writes the settings of a pipeline as the API writes
// them (the "file" and "effective" members of GET .../settings).
func settingsValues(pipeline *config.Pipeline) map[string]any {
	ingestion := map[string]any{"chunk_retries": pipeline.Ingestion.ChunkRetries}
	for key, value := range map[string]string{"mode": pipeline.Ingestion.Mode, "skip_mode": pipeline.Ingestion.SkipMode,
		"schema_policy": pipeline.Ingestion.SchemaPolicy} {
		if value != "" {
			ingestion[key] = value
		}
	}
	if pipeline.Ingestion.MemoryBound > 0 {
		ingestion["memory_bound"] = config.FormatSize(pipeline.Ingestion.MemoryBound)
	}
	parameters := maps.Clone(pipeline.Parameters)
	if parameters == nil {
		parameters = map[string]string{}
	}
	delete(parameters, sqlproject.PipelineNameParameter)
	out := map[string]any{"trigger": pipeline.Trigger.Spec(), "compute": pipeline.Compute, "parallelism": pipeline.Parallelism,
		"ingestion": ingestion, "parameters": parameters, "lineage_capture": nil}
	for key, value := range map[string]string{"refresh_policy": string(pipeline.RefreshPolicy),
		"schema_evolution": pipeline.SchemaEvolution, "on_violation": pipeline.Expectations.OnViolation} {
		if value != "" {
			out[key] = value
		}
	}
	if pipeline.Lineage.Set {
		out["lineage_capture"] = pipeline.Lineage.Capture
	}
	return out
}

// flatSettings maps each setting to its value as text: "trigger",
// "compute", "ingestion.mode", "parameters.region" and so on. A null value
// (the engine's own default) is left out.
func flatSettings(value any) map[string]string {
	out := map[string]string{}
	data, err := json.Marshal(value)
	if err != nil {
		return out
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var tree map[string]any
	if decoder.Decode(&tree) != nil {
		return out
	}
	var walk func(prefix string, node map[string]any)
	walk = func(prefix string, node map[string]any) {
		for key, item := range node {
			field := prefix + key
			switch typed := item.(type) {
			case nil:
			case map[string]any:
				if field == "trigger" {
					out[field] = triggerText(typed)
					continue
				}
				walk(field+".", typed)
			case string:
				out[field] = typed
				if typed == "" {
					out[field] = `""`
				}
			default:
				out[field] = fmt.Sprint(typed)
			}
		}
	}
	walk("", tree)
	return out
}

// triggerText writes a trigger as the banner of stream serve does.
func triggerText(trigger map[string]any) string {
	text := func(key string) string {
		value, _ := trigger[key].(string)
		return value
	}
	kind := text("kind")
	switch kind {
	case "every":
		return "every " + text("every")
	case "on_arrival":
		out := kind
		if every := text("every"); every != "" {
			out += " " + every
		}
		if settle := text("settle"); settle != "" {
			out += " settle " + settle
		}
		return out
	case "cron":
		out := "cron " + strconv.Quote(text("cron"))
		if zone := text("timezone"); zone != "" {
			out += " in " + zone
		}
		return out
	}
	return kind
}

// settingOrder is the order in which settings are printed; parameters
// come last, by name.
var settingOrder = []string{"trigger", "compute", "parallelism", "refresh_policy", "schema_evolution", "on_violation",
	"lineage_capture", "ingestion.mode", "ingestion.skip_mode", "ingestion.chunk_retries", "ingestion.schema_policy",
	"ingestion.memory_bound"}

func sortedFields(fields []string) []string {
	rank := func(field string) int {
		if index := slices.Index(settingOrder, field); index >= 0 {
			return index
		}
		return len(settingOrder)
	}
	slices.SortFunc(fields, func(left, right string) int {
		if byRank := rank(left) - rank(right); byRank != 0 {
			return byRank
		}
		return strings.Compare(left, right)
	})
	return fields
}

// flat returns the stream.yaml, saved and effective settings, each
// flattened (see flatSettings).
func (document *settingsDocument) flat() (file, saved, effective map[string]string) {
	return flatSettings(document.File), flatSettings(document.Saved), flatSettings(document.Effective)
}

func showSettings(env *Env, document *settingsDocument, raw []byte, asJSON, remote bool) error {
	if asJSON {
		if raw != nil {
			var indented bytes.Buffer
			if json.Indent(&indented, raw, "", "  ") == nil {
				indented.WriteByte('\n')
				_, err := env.Stdout.Write(indented.Bytes())
				return err
			}
		}
		if err := writeJSON(env.Stdout, document); err != nil {
			return err
		}
		if len(document.Problems) > 0 {
			return failed
		}
		return nil
	}
	out := env.Stdout
	file, _, effective := document.flat()
	fmt.Fprintf(out, "%s %s\n", env.style(ansiBold, "pipeline"), env.style(ansiBold+ansiCyan, document.Pipeline))
	switch {
	case document.Saved.IsZero():
		fmt.Fprintln(out, "no saved settings: stream.yaml applies")
	case document.UpdatedAt != nil:
		fmt.Fprintf(out, "saved settings from %s\n", document.UpdatedAt.UTC().Format(time.RFC3339))
	default:
		fmt.Fprintln(out, "saved settings apply")
	}
	if document.Target != "" {
		fmt.Fprintf(out, "target %s of stream.yaml\n", document.Target)
	}
	if document.SavedSettings == config.SavedSettingsRefuse {
		fmt.Fprintln(out, "saved settings are refused here (saved_settings: refuse): only stream.yaml counts")
		if document.Ignored != nil {
			fmt.Fprintln(out, "a saved settings file is there but does not apply; 'stream settings export' promotes it, 'reset' deletes it")
		}
	}
	if document.RunOverride != nil {
		fmt.Fprintf(out, "update %s runs with its own settings (%s); the saved settings come back when it ends\n",
			document.RunOverride.UpdateID, document.RunOverride.Reason)
	}
	fmt.Fprintln(out)
	table := &grid{header: []string{"SETTING", "VALUE", "SOURCE", "STREAM.YAML"}}
	for _, field := range sortedFields(slices.Collect(maps.Keys(effective))) {
		if strings.HasPrefix(field, "parameters.") {
			continue
		}
		fileValue := ""
		if file[field] != effective[field] {
			fileValue = orDash(file[field])
		}
		table.add(field, effective[field], orDash(document.Sources[field]), fileValue)
	}
	for _, parameter := range document.Parameters {
		value, source := parameter.Value, parameter.Source
		if slices.Contains(document.Missing, parameter.Name) {
			value, source = env.style(ansiRed, "missing"), "-"
		}
		fileValue := ""
		if parameter.File != nil && *parameter.File != parameter.Value {
			fileValue = *parameter.File
		}
		name := "parameters." + parameter.Name + " (" + parameter.Type + ")"
		if !parameter.Referenced {
			name += " (unused)"
		}
		table.add(name, value, orDash(source), fileValue)
	}
	table.write(out, env, "")
	if len(document.Missing) > 0 {
		fmt.Fprintf(out, "\nmissing parameters: %s (the SQL uses them and nothing sets them)\n", strings.Join(document.Missing, ", "))
	}
	if len(document.Pools) > 0 {
		names := make([]string, len(document.Pools))
		for index, pool := range document.Pools {
			names[index] = pool.Name
		}
		fmt.Fprintf(out, "\ncompute pools: %s\n", strings.Join(names, ", "))
	}
	if !remote {
		fmt.Fprintln(out, "\nread from the files; a running server may hold newer settings (give --server)")
	}
	if len(document.Problems) > 0 {
		fmt.Fprintln(out)
		printErrors(env, out, document.Problems)
		return failed
	}
	return nil
}

func orDash(text string) string {
	if text == "" {
		return "-"
	}
	return text
}

// settingsDiff is one setting where the saved layer differs from
// stream.yaml.
type settingsDiff struct {
	Setting    string `json:"setting"`
	StreamYAML string `json:"stream_yaml"`
	Saved      string `json:"saved"`
}

// differences are the settings that the saved layer changes, and the
// saved ones that change nothing (they hold the value stream.yaml has).
func (document *settingsDocument) differences() (changed []settingsDiff, same []string) {
	file, saved, _ := document.flat()
	fields := slices.Collect(maps.Keys(saved))
	for _, field := range sortedFields(fields) {
		if file[field] == saved[field] {
			same = append(same, field)
			continue
		}
		changed = append(changed, settingsDiff{Setting: field, StreamYAML: orDash(file[field]), Saved: saved[field]})
	}
	return changed, same
}

func diffSettings(env *Env, document *settingsDocument, options *settingsOptions) error {
	changed, same := document.differences()
	if options.asJSON {
		if err := writeJSON(env.Stdout, struct {
			Pipeline  string         `json:"pipeline"`
			Changed   []settingsDiff `json:"changed"`
			SameAsYML []string       `json:"same_as_stream_yaml"`
			Problems  []string       `json:"problems,omitempty"`
		}{document.Pipeline, append([]settingsDiff{}, changed...), append([]string{}, same...), document.Problems}); err != nil {
			return err
		}
	} else {
		out := env.Stdout
		switch {
		case document.Saved.IsZero():
			fmt.Fprintf(out, "pipeline %s has no saved settings: stream.yaml applies\n", document.Pipeline)
		case len(changed) == 0:
			fmt.Fprintf(out, "pipeline %s: the saved settings match stream.yaml\n", document.Pipeline)
		default:
			fmt.Fprintf(out, "pipeline %s: the saved settings change %s of stream.yaml\n\n", document.Pipeline,
				plural(int64(len(changed)), "setting", "settings"))
			table := &grid{header: []string{"SETTING", "STREAM.YAML", "SAVED"}}
			for _, change := range changed {
				table.add(change.Setting, change.StreamYAML, change.Saved)
			}
			table.write(out, env, "")
		}
		if len(same) > 0 {
			fmt.Fprintf(out, "\nsaved, but the same as stream.yaml: %s\n", strings.Join(same, ", "))
		}
		if len(document.Problems) > 0 {
			fmt.Fprintln(out)
			printErrors(env, out, document.Problems)
		}
	}
	if len(document.Problems) > 0 || options.exitCode && len(changed) > 0 {
		return failed
	}
	return nil
}

// patchAnswer is a promotion patch, as config.Patch and GET
// /api/pipelines/{p}/settings/patch give it.
type patchAnswer struct {
	config.Patch
	// Applied is false for a saved layer the target refuses.
	Applied bool `json:"applied"`
}

// exportLocal prints the promotion patch of a pipeline from the files.
func exportLocal(ctx context.Context, env *Env, name string, options *settingsOptions) error {
	cfg, declared, layers, err := localLayers(ctx, options.project, options.checkpoints, options.target, name)
	if err != nil {
		return err
	}
	patch, err := cfg.Patch(declared, layers[name])
	if err != nil {
		return fmt.Errorf("the saved settings of %s cannot apply to stream.yaml: %w", name, err)
	}
	return printPatch(env, patchAnswer{Patch: *patch, Applied: cfg.SavedSettings != config.SavedSettingsRefuse}, options.asJSON)
}

// exportRemote prints the promotion patch the server gives.
func exportRemote(ctx context.Context, env *Env, client *apiClient, name string, options *settingsOptions) error {
	raw, err := client.request(ctx, http.MethodGet, pipelinePath(name, "settings", "patch"), nil, nil)
	if err != nil {
		return err
	}
	var patch patchAnswer
	if err := decodeAnswer("settings/patch", raw, &patch); err != nil {
		return err
	}
	if err := sameTarget(options.target, patch.Target); err != nil {
		return err
	}
	return printPatch(env, patch, options.asJSON)
}

func printPatch(env *Env, patch patchAnswer, asJSON bool) error {
	if asJSON {
		return writeJSON(env.Stdout, patch)
	}
	where := "stream.yaml"
	if patch.Target != "" {
		where += " for target " + patch.Target
	}
	if patch.YAML == "" {
		fmt.Fprintf(env.Stdout, "# Pipeline %s has no saved settings that differ from %s: nothing to promote.\n", patch.Pipeline, where)
		return nil
	}
	if !patch.Applied {
		fmt.Fprintf(env.Stdout, "# These saved settings do not apply: the target refuses saved settings.\n")
	}
	_, err := fmt.Fprint(env.Stdout, patch.YAML)
	return err
}

// sameTarget checks that the server runs the target --target names, when
// it names one.
func sameTarget(target targetFlag, serverTarget string) error {
	if !target.set || target.name == serverTarget {
		return nil
	}
	runs := "no target"
	if serverTarget != "" {
		runs = "target " + serverTarget
	}
	return fmt.Errorf("--target is %q, but the server runs %s; ask the server of that target, or drop --target", target.name, runs)
}

// localLayers loads a project for its target, and the saved layer of each
// pipeline (or of name alone, when it is not empty) from its checkpoints.
func localLayers(ctx context.Context, project, checkpoints string, target targetFlag, name string) (*config.Config, *config.Pipeline, map[string]config.Overrides, error) {
	cfg, err := config.ForService(project, target.options()...)
	if err != nil {
		return nil, nil, nil, err
	}
	var declared *config.Pipeline
	names := make([]string, len(cfg.Pipelines))
	for index, pipeline := range cfg.Pipelines {
		names[index] = pipeline.Name
	}
	if name != "" {
		if declared = cfg.Pipeline(name); declared == nil {
			return nil, nil, nil, fmt.Errorf("no pipeline %q in %s (pipelines: %s)", name, project, strings.Join(names, ", "))
		}
		names = []string{name}
	}
	if checkpoints == "" {
		checkpoints = cfg.Checkpoints
	} else if checkpoints, err = absURL(checkpoints); err != nil {
		return nil, nil, nil, err
	}
	if open := server.S3Opener(cfg); open != nil {
		ctx = storage.WithOpener(ctx, open)
	}
	layers, err := server.SavedSettings(ctx, checkpoints, names)
	if err != nil {
		return nil, nil, nil, err
	}
	return cfg, declared, layers, nil
}

// driftAnswer is the drift of every pipeline, as GET /api/settings/drift
// gives it.
type driftAnswer struct {
	Target        string          `json:"target,omitempty"`
	SavedSettings string          `json:"saved_settings"`
	Pipelines     []pipelineDrift `json:"pipelines"`
	Drifted       int             `json:"drifted"`
}

// pipelineDrift is one pipeline's saved layer against stream.yaml.
type pipelineDrift struct {
	Pipeline string `json:"pipeline"`
	Drift    bool   `json:"drift"`
	// Applied is false for a saved layer the target refuses.
	Applied bool                `json:"applied"`
	Changed []config.Difference `json:"changed"`
	Same    []string            `json:"same"`
	Error   string              `json:"error,omitempty"`
}

// settingsDrift runs `stream settings drift`: every pipeline whose saved
// settings differ from stream.yaml for the target, from the server or the
// files. It fails when one does.
func settingsDrift(ctx context.Context, env *Env, options *settingsOptions) error {
	var answer driftAnswer
	if remote := strings.TrimSpace(options.server.address) != ""; remote {
		if options.checkpoints != "" {
			return usageError("--checkpoints is for reading the files; the server knows its own")
		}
		client, err := options.server.client(defaultServer)
		if err != nil {
			return usageError("%v", err)
		}
		raw, err := client.request(ctx, http.MethodGet, "/api/settings/drift", nil, nil)
		if err != nil {
			return err
		}
		if err := decodeAnswer("settings/drift", raw, &answer); err != nil {
			return err
		}
		if err := sameTarget(options.target, answer.Target); err != nil {
			return err
		}
	} else {
		cfg, _, layers, err := localLayers(ctx, options.project, options.checkpoints, options.target, "")
		if err != nil {
			return err
		}
		answer.Target, answer.SavedSettings = cfg.Target, cfg.SavedSettings
		for _, pipeline := range cfg.Pipelines {
			layer := layers[pipeline.Name]
			if layer.IsZero() {
				continue
			}
			item := pipelineDrift{Pipeline: pipeline.Name, Applied: cfg.SavedSettings != config.SavedSettingsRefuse}
			changed, same, err := cfg.Drift(pipeline, layer)
			switch {
			case err != nil:
				item.Error, item.Drift = err.Error(), true
			default:
				item.Changed, item.Same, item.Drift = changed, same, len(changed) > 0
			}
			if item.Drift {
				answer.Drifted++
			}
			answer.Pipelines = append(answer.Pipelines, item)
		}
	}
	if options.asJSON {
		if err := writeJSON(env.Stdout, answer); err != nil {
			return err
		}
	} else {
		printDrift(env, answer)
	}
	if answer.Drifted > 0 {
		return failed
	}
	return nil
}

func printDrift(env *Env, answer driftAnswer) {
	out := env.Stdout
	where := "stream.yaml"
	if answer.Target != "" {
		where += " (target " + answer.Target + ")"
	}
	if answer.Drifted == 0 {
		fmt.Fprintf(out, "no drift: every pipeline runs with the settings of %s\n", where)
	} else {
		fmt.Fprintf(out, "%s %s from %s\n\n", plural(int64(answer.Drifted), "pipeline drifts", "pipelines drift"),
			"with saved settings", where)
		table := &grid{header: []string{"PIPELINE", "SETTING", "STREAM.YAML", "SAVED"}}
		for _, pipeline := range answer.Pipelines {
			name := pipeline.Pipeline
			if !pipeline.Applied {
				name += " (not applied)"
			}
			if pipeline.Error != "" {
				table.add(name, "-", "-", env.style(ansiRed, pipeline.Error))
			}
			for _, change := range pipeline.Changed {
				table.add(name, change.Setting, orDash(change.File), change.Saved)
			}
		}
		table.write(out, env, "")
		fmt.Fprintln(out, "\nPromote them with 'stream settings export PIPELINE', then reset them.")
	}
	if answer.SavedSettings == config.SavedSettingsRefuse {
		fmt.Fprintln(out, "saved settings are refused here (saved_settings: refuse): only stream.yaml counts")
	}
}

// changeSettings runs set (PUT the merged saved layer) or reset (DELETE).
func changeSettings(ctx context.Context, env *Env, client *apiClient, action, pipeline string, options *settingsOptions) error {
	query := url.Values{}
	if options.dryRun {
		query.Set("dry_run", "true")
	}
	if options.fullRefresh {
		query.Set("full_refresh", "true")
	}
	path := pipelinePath(pipeline, "settings")
	// The version read now goes back in If-Match, so a change someone
	// else saved in between is not overwritten unseen.
	var current settingsDocument
	if err := client.getJSON(ctx, path, nil, &current); err != nil {
		return err
	}
	header := map[string]string{}
	if current.Version != "" {
		header["If-Match"] = strconv.Quote(current.Version)
	}
	target, method, body := path, http.MethodDelete, []byte(nil)
	switch action {
	case "set":
		next, err := options.change.apply(current.Saved)
		if err != nil {
			return usageError("%v", err)
		}
		if body, err = json.Marshal(next); err != nil {
			return err
		}
		method = http.MethodPut
	case "rollback":
		version, err := strconv.ParseInt(options.version, 10, 64)
		if err != nil || version < 0 {
			return usageError("--version %q: want a version number of the history, such as 3", options.version)
		}
		if body, err = json.Marshal(map[string]any{"version": version, "reason": options.reason}); err != nil {
			return err
		}
		target, method = pipelinePath(pipeline, "settings", "rollback"), http.MethodPost
	}
	if options.reason != "" && action != "rollback" {
		query.Set("reason", options.reason)
	}
	answer, err := client.requestWith(ctx, method, target, query, body, header)
	refused := false
	if err != nil {
		// A breaking change is refused with the result: print it.
		var failure *apiError
		var result settingsResult
		if !errors.As(err, &failure) || failure.Status != http.StatusConflict ||
			json.Unmarshal(failure.Body, &result) != nil || result.Pipeline == "" {
			return err
		}
		answer, refused = failure.Body, true
	}
	if options.asJSON {
		var indented bytes.Buffer
		if err := json.Indent(&indented, answer, "", "  "); err != nil {
			return err
		}
		indented.WriteByte('\n')
		if _, err := env.Stdout.Write(indented.Bytes()); err != nil {
			return err
		}
	} else {
		var result settingsResult
		if err := decodeAnswer(path, answer, &result); err != nil {
			return err
		}
		printSettingsResult(env, env.Stdout, action, &result, refused)
	}
	if refused {
		return failed
	}
	return nil
}

func printSettingsResult(env *Env, out io.Writer, action string, result *settingsResult, refused bool) {
	switch {
	case refused:
		fmt.Fprintf(out, "%s %s: nothing saved\n", env.style(ansiRed, "refused:"), result.Message)
	case result.DryRun:
		fmt.Fprintf(out, "dry run of %s for pipeline %s: nothing saved\n", action, result.Pipeline)
	case result.Message != "":
		fmt.Fprintf(out, "pipeline %s: %s\n", result.Pipeline, result.Message)
	default:
		fmt.Fprintf(out, "pipeline %s: done\n", result.Pipeline)
	}
	yesNo := func(value bool) string {
		if value {
			return "yes"
		}
		return "no"
	}
	fmt.Fprintf(out, "  definition changes  %s\n  trigger changes     %s\n  compute changes     %s\n",
		yesNo(result.DefinitionChanged), yesNo(result.TriggerChanged), yesNo(result.ComputeChanged))
	if result.UpdateID != "" {
		fmt.Fprintf(out, "  queued update       %s\n", result.UpdateID)
	}
	if result.HistoryVersion > 0 {
		fmt.Fprintf(out, "  history version     %d\n", result.HistoryVersion)
	}
	if result.ChangesUnknown != "" {
		fmt.Fprintf(out, "  table changes not known yet: %s\n", result.ChangesUnknown)
	}
	if len(result.Changes) > 0 {
		fmt.Fprintln(out)
		table := &grid{header: []string{"TABLE", "DECISION", "CHANGE", "REASON"}, full: true}
		for _, change := range result.Changes {
			decision := decisionText(engine.Decision(change.Decision))
			if change.Decision == string(engine.DecisionBreaking) {
				decision = env.style(ansiYellow, decision+" (full refresh needed)")
			}
			table.add(change.Table, decision, categoryText(engine.Category(change.Category)), humanize(change.Reason))
		}
		table.write(out, env, "  ")
	}
	for _, warning := range result.Warnings {
		fmt.Fprintf(out, "%s %s\n", env.style(ansiYellow, "warning:"), warning)
	}
	if result.NeedsFullRefresh && !refused && result.DryRun {
		fmt.Fprintln(out, "\nA table's change is breaking: run again with --full-refresh to rebuild the pipeline's tables.")
	}
	if refused && result.NeedsFullRefresh {
		fmt.Fprintln(out, "\nRun again with --full-refresh to rebuild the pipeline's tables.")
	}
}

// settingsChange is what the flags of set change in the saved layer.
type settingsChange struct {
	overrides config.Overrides
	trigger   config.TriggerSpec
	unset     []string
	count     int
}

func (change *settingsChange) given() bool { return change.count > 0 }

func (change *settingsChange) register(flags *flag.FlagSet) {
	text := func(name, usage string, target **string) {
		flags.Func(name, usage, func(value string) error {
			change.count++
			*target = &value
			return nil
		})
	}
	integer := func(name, usage string, target **int) {
		flags.Func(name, usage, func(value string) error {
			number, err := strconv.Atoi(value)
			if err != nil || number < 0 {
				return fmt.Errorf("want a whole number, 0 or more, got %q", value)
			}
			change.count++
			*target = &number
			return nil
		})
	}
	ingestion := func() *config.IngestionOverrides {
		if change.overrides.Ingestion == nil {
			change.overrides.Ingestion = &config.IngestionOverrides{}
		}
		return change.overrides.Ingestion
	}
	flags.Func("param", "set: the parameter {{`NAME`}} of the SQL, as NAME=VALUE; may repeat", func(value string) error {
		name, text, found := strings.Cut(value, "=")
		if !found {
			return fmt.Errorf("want NAME=VALUE, got %q", value)
		}
		if err := config.CheckParameterName(name); err != nil {
			return err
		}
		if err := config.CheckParameterValue(text); err != nil {
			return err
		}
		if change.overrides.Parameters == nil {
			change.overrides.Parameters = map[string]string{}
		}
		change.overrides.Parameters[name] = text
		change.count++
		return nil
	})
	text("compute", "set: the compute `POOL`", &change.overrides.Compute)
	integer("parallelism", "set: operators run at once (`N`; 0 for the pool's or the engine's default)", &change.overrides.Parallelism)
	text("refresh-policy", "set: recompute or new_data_only", &change.overrides.RefreshPolicy)
	text("schema-evolution", "set: addNewColumns, rescue, failOnNewColumns or none", &change.overrides.SchemaEvolution)
	text("on-violation", "set: warn, drop or fail", &change.overrides.OnViolation)
	flags.Func("lineage-capture", "set: record the files behind each version (true or false)", func(value string) error {
		capture, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("want true or false, got %q", value)
		}
		change.overrides.LineageCapture = &capture
		change.count++
		return nil
	})
	flags.Func("ingestion-mode", "set: strict or permissive", func(value string) error {
		ingestion().Mode = &value
		change.count++
		return nil
	})
	flags.Func("ingestion-skip-mode", "set: record, segment or file", func(value string) error {
		ingestion().SkipMode = &value
		change.count++
		return nil
	})
	flags.Func("ingestion-schema-policy", "set: evolve, growOnce or locked", func(value string) error {
		ingestion().SchemaPolicy = &value
		change.count++
		return nil
	})
	flags.Func("ingestion-memory-bound", "set: memory of one read_files source (`SIZE`, such as 256MiB)", func(value string) error {
		ingestion().MemoryBound = &value
		change.count++
		return nil
	})
	flags.Func("ingestion-chunk-retries", "set: retries of a failed chunk (`N`)", func(value string) error {
		number, err := strconv.Atoi(value)
		if err != nil || number < 0 {
			return fmt.Errorf("want a whole number, 0 or more, got %q", value)
		}
		ingestion().ChunkRetries = &number
		change.count++
		return nil
	})
	triggerField := func(name, usage string, target *string) {
		flags.Func(name, usage, func(value string) error {
			*target = value
			change.count++
			return nil
		})
	}
	triggerField("trigger", "set: the trigger `KIND`: every, on_arrival, cron, continuous or manual", &change.trigger.Kind)
	triggerField("every", "set: how often the trigger looks (`DURATION`, such as 30s)", &change.trigger.Every)
	triggerField("settle", "set: how long new input must hold still, for on_arrival (`DURATION`)", &change.trigger.Settle)
	triggerField("cron", "set: the cron `EXPRESSION` of a cron trigger", &change.trigger.Cron)
	triggerField("timezone", "set: the time `ZONE` of a cron trigger, such as Europe/Paris", &change.trigger.Timezone)
	flags.Func("unset", "set: drop `FIELD` from the saved settings so stream.yaml applies, such as trigger or parameters.region; may repeat", func(value string) error {
		change.unset = append(change.unset, strings.TrimSpace(value))
		change.count++
		return nil
	})
}

// apply returns the saved layer with the change on top.
func (change *settingsChange) apply(saved config.Overrides) (config.Overrides, error) {
	changes := change.overrides
	if change.trigger != (config.TriggerSpec{}) {
		spec := change.trigger
		if spec.Kind == "" {
			switch {
			case spec.Cron != "" || spec.Timezone != "":
				spec.Kind = "cron"
			case spec.Settle != "":
				spec.Kind = "on_arrival"
			default:
				spec.Kind = "every"
			}
		}
		if _, err := spec.Trigger(); err != nil {
			return config.Overrides{}, err
		}
		changes.Trigger = &spec
	}
	next := saved.On(changes)
	for _, field := range change.unset {
		if err := unsetSetting(&next, field); err != nil {
			return config.Overrides{}, err
		}
	}
	return next, nil
}

// unsetSetting drops one field from a saved layer.
func unsetSetting(overrides *config.Overrides, field string) error {
	ingestion := func(drop func(*config.IngestionOverrides)) {
		if overrides.Ingestion == nil {
			return
		}
		copied := *overrides.Ingestion
		drop(&copied)
		overrides.Ingestion = &copied
		if copied == (config.IngestionOverrides{}) {
			overrides.Ingestion = nil
		}
	}
	switch field {
	case "trigger":
		overrides.Trigger = nil
	case "compute":
		overrides.Compute = nil
	case "parallelism":
		overrides.Parallelism = nil
	case "refresh_policy":
		overrides.RefreshPolicy = nil
	case "schema_evolution":
		overrides.SchemaEvolution = nil
	case "on_violation":
		overrides.OnViolation = nil
	case "lineage_capture":
		overrides.LineageCapture = nil
	case "ingestion":
		overrides.Ingestion = nil
	case "ingestion.mode":
		ingestion(func(options *config.IngestionOverrides) { options.Mode = nil })
	case "ingestion.skip_mode":
		ingestion(func(options *config.IngestionOverrides) { options.SkipMode = nil })
	case "ingestion.chunk_retries":
		ingestion(func(options *config.IngestionOverrides) { options.ChunkRetries = nil })
	case "ingestion.schema_policy":
		ingestion(func(options *config.IngestionOverrides) { options.SchemaPolicy = nil })
	case "ingestion.memory_bound":
		ingestion(func(options *config.IngestionOverrides) { options.MemoryBound = nil })
	case "parameters":
		overrides.Parameters = nil
	default:
		name, found := strings.CutPrefix(field, "parameters.")
		if !found || name == "" {
			return fmt.Errorf("--unset %q: want one of %s, an ingestion.* field or parameters.NAME",
				field, strings.Join(config.OverridableFields, ", "))
		}
		parameters := maps.Clone(overrides.Parameters)
		delete(parameters, name)
		if len(parameters) == 0 {
			parameters = nil
		}
		overrides.Parameters = parameters
	}
	return nil
}

// checkSavedSettings checks the settings `stream serve` saved for each
// pipeline of the project: a file that cannot be read, or a value the
// config cannot take (such as a compute pool that is gone), is an error,
// because serve refuses to start with it. A saved parameter that no SQL
// file uses and stream.yaml does not declare does nothing, and is a
// warning: the server keeps such a name so that a SQL edit does not block
// later saves.
func checkSavedSettings(ctx context.Context, project, checkpoints string, target targetFlag) (errs, warnings []string) {
	cfg, err := config.ForService(project, target.options()...)
	if err != nil || checkpoints == "" {
		return nil, nil // the project's own load reports a bad config
	}
	if cfg.SavedSettings == config.SavedSettingsRefuse {
		return nil, nil // saved settings do not apply: nothing to check
	}
	if open := server.S3Opener(cfg); open != nil {
		ctx = storage.WithOpener(ctx, open)
	}
	// validate needs the checkpoints only for --changes: a location it
	// cannot open skips this check instead of failing it.
	if _, err := storage.OpenReadOnly(ctx, checkpoints); err != nil {
		return nil, []string{"the saved settings were not checked: " + err.Error()}
	}
	for _, declared := range cfg.Pipelines {
		where := joinURL(checkpoints, config.SettingsDir+"/"+declared.Name+".json")
		savedAll, err := server.SavedSettings(ctx, checkpoints, []string{declared.Name})
		if err != nil {
			errs = append(errs, err.Error())
			continue
		}
		saved, found := savedAll[declared.Name]
		if !found {
			continue
		}
		if err := cfg.CheckOverrides(saved); err != nil {
			for _, problem := range unjoin(err) {
				errs = append(errs, fmt.Sprintf("pipeline %s: saved settings (%s): %v; fix or delete the file, or change it with 'stream settings set' or 'reset' on a running server",
					declared.Name, where, problem))
			}
		}
		values := maps.Clone(declared.Parameters)
		if values == nil {
			values = map[string]string{}
		}
		maps.Copy(values, saved.Parameters)
		if err := config.CheckParameterValues(values, declared.ParameterTypes); err != nil {
			for _, problem := range unjoin(err) {
				errs = append(errs, fmt.Sprintf("pipeline %s: saved settings (%s): %v; fix or delete the file, or change it with 'stream settings set' or 'reset' on a running server",
					declared.Name, where, problem))
			}
		}
		referenced := referencedParameters(declared)
		for _, name := range slices.Sorted(maps.Keys(saved.Parameters)) {
			if _, inFile := declared.Parameters[name]; inFile || slices.Contains(referenced, name) {
				continue
			}
			warnings = append(warnings, fmt.Sprintf("pipeline %s: the saved parameter %s is used by no SQL file and does nothing (%s); drop it with 'stream settings set %s --unset parameters.%s'",
				declared.Name, name, where, declared.Name, name))
		}
	}
	return errs, warnings
}
