// Package config reads stream.yaml, the file that configures `stream serve`,
// `stream run` and `stream validate`, and finds the pipelines of a project
// folder.
//
// # The file
//
// stream.yaml uses a strict subset of YAML that this package parses itself
// (the module has no third-party dependencies). A JSON file (stream.json)
// is accepted too. Every key is optional. A full example with the default
// values:
//
//	name: shop                         # default: the name of the folder
//	storage: ./_lake                   # tables; a local path or s3://bucket/prefix
//	checkpoints: ./_lake/_checkpoints  # default: <storage>/_checkpoints
//	memory_limit: 256MiB               # shared engine target, default 0 (off)
//
//	s3:                                # for s3:// storage and checkpoints
//	  endpoint: http://localhost:9000  # default: AWS_ENDPOINT_URL_S3, AWS_ENDPOINT_URL, AWS
//	  region: us-east-1                # default: AWS_REGION, AWS_DEFAULT_REGION, us-east-1
//	  path_style: false                # <endpoint>/<bucket>/<key>; most self-hosted stores need it
//	  access_key_id: ${S3_KEY_ID}      # default (both unset): AWS_ACCESS_KEY_ID,
//	  secret_access_key: ${S3_SECRET}  # AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN
//	  session_token: ${S3_TOKEN:-}
//
//	# Write credentials as ${VAR}, never as text in the file. URL options
//	# (s3://bucket/prefix?region=...&endpoint=...&path_style=true) override
//	# region, endpoint and path_style for that URL.
//
//	server:
//	  address: 127.0.0.1:8081          # loopback only by default
//	  dashboard: true
//	  metrics: true                    # Prometheus text format at /metrics
//	  auth_token: ${STREAM_TOKEN:-}    # default: STREAM_TOKEN; its name is "default"
//	  tokens:                          # more tokens, each with a name; the
//	    alice: ${ALICE_TOKEN}          # name is who events and the settings
//	    deploy-bot: ${CI_TOKEN}        # history say made a change
//	  allow_unauthenticated: false     # needed to listen on a non-loopback
//	                                   # address without a token
//	  shutdown_grace: 10s              # on a stop, how long running updates may
//	                                   # take to finish their epoch; 0 cuts at once
//
//	history:
//	  max_updates: 1000                # updates per pipeline kept in memory
//	  retention: 30d                   # how long the event log keeps updates
//	  settings_versions: 100           # saved settings versions kept per pipeline
//
//	log:
//	  level: info                      # debug, info, warn or error
//	  format: text                     # text or json
//
//	compute:                           # named compute pools; "default" always exists
//	  large:
//	    description: the 16-core host  # shown in the dashboard
//	    parallelism: 8                 # default parallelism of its pipelines
//	    memory_bound: 512MiB           # default ingestion.memory_bound of its pipelines
//	    max_concurrent_updates: 2      # updates the pool runs at once; 0: no pool limit
//
//	defaults:                          # settings every pipeline inherits
//	  compute: default                 # the compute pool the pipeline runs in
//	  parameters:                      # values for {{name}} in the pipeline's SQL
//	    region: us                     # the short form: a string
//	    min_amount: { type: decimal, default: "10.50" }
//	                                   # types: string, int, decimal, double, date,
//	                                   # timestamp, bool, identifier
//	    api_key: "{{secret:api_key}}"  # a secret reference, resolved at run time
//	  trigger: { every: 10s }          # or on_arrival, continuous, manual,
//	                                   # { on_arrival: 250ms, settle: 1s },
//	                                   # { cron: "0 * * * *" },
//	                                   # { cron: "@daily" } (quoted: @ cannot start a plain value)
//	  parallelism: 0                   # 0: the engine's default
//	  refresh_policy: recompute        # or new_data_only
//	  schema_evolution: addNewColumns  # or rescue, failOnNewColumns, none
//	  ingestion:                       # optional defaults for read_files
//	    mode: strict                   # or permissive to skip unreadable input
//	    skip_mode: record              # or segment or file
//	    chunk_retries: 2               # 0 disables retries
//	    schema_policy: evolve          # or growOnce or locked
//	    memory_bound: 64MiB            # omit for automatic sizing
//	  expectations:
//	    on_violation: warn             # for expectations with no ON VIOLATION: warn, drop or fail
//	  budget:                          # what a pipeline may spend; none by default
//	    cpu: { limit: 1h, window: day, action: warn }
//	    memory: { limit: 2GiB, action: pause }         # window: epoch, a peak
//	    storage: { limit: 500GiB, action: warn }       # a level, measured exactly
//	    epoch_duration: { limit: 10m, action: warn }
//	    rows_per_epoch: { limit: 5_000_000, action: throttle }
//	    s3_requests: { limit: 1_000_000, window: day, action: warn }
//	    egress_bytes: { limit: 100GiB, window: month, action: pause, auto_resume: true }
//	    # Every limit also takes warn_at (default 80%) and action (default
//	    # warn). A pipeline's own entry for a dimension replaces the
//	    # default for it whole. cpu and memory are estimates: the figures
//	    # are process-wide.
//	  freshness:                       # optional; without it nothing is checked
//	    measure: backlog_age           # or processing
//	    warn_after: 2m
//	    error_after: 5m
//	    mode: eager                    # or deferred, with every: 24h
//	    unachievable: error            # or warn: a bound the trigger cannot meet
//	  lineage:
//	    capture: false                 # true: record which files each epoch read, for
//	                                   # 'stream lineage TABLE --version N'. Versions
//	                                   # already written cannot be given them later.
//	  timeout: 0                       # how long one update may run; 0: no limit
//	  retries:                         # how a failed update is tried again
//	    count: 3                       # default: no limit; 0: never by itself
//	    backoff: 30s                   # the first delay; it doubles after each failure
//	    max_backoff: 10m               # the largest delay
//	    on: [source, timeout]          # failure kinds to try again; default: every kind
//	  priority: 0                      # higher goes first in a full compute pool
//	  run_as: default                  # the identity the pipeline runs as
//
//	secrets:                           # where {{secret:name}} values come from
//	  file: ./secrets.env              # name=value lines; STREAM_SECRET_<NAME> wins
//
//	identities:                        # service identities that pipelines run as
//	  ingest:
//	    description: reads the landing zone
//	    secrets: [landing_sas, api_*]  # the secrets it may read; * stands for any text
//	    storage: [./landing, s3://raw/shop]  # where its sources may read, and under it
//	                                   # "default" is the identity of a pipeline that sets
//	                                   # no run_as; undeclared, it may read everything
//
//	freshness:                         # how the service checks declared bounds
//	  check: 5s                        # how often the wall-clock checker runs
//
//	notifications:                     # webhooks; nothing is sent without them
//	  targets:
//	    ops:
//	      url: ${OPS_WEBHOOK}          # or "{{secret:ops_webhook}}", or url_file: /run/secrets/ops_webhook
//	      secret: ${OPS_HMAC:-}        # or secret_file; signs X-Stream-Signature
//	      format: json                 # or slack, for a Slack incoming webhook
//	      timeout: 5s                  # one attempt
//	      retries: 3                   # attempts after the first, on 5xx, 429 or no answer
//	  rules:
//	    - on: [update_failed, freshness_breach, settings_changed, budget_held]
//	      targets: [ops]
//	      pipelines: [ingest]          # default: every pipeline
//
//	maintenance:                       # hold a pool or a pipeline on a schedule
//	  - pool: large                    # or pipeline: ingest
//	    cron: "0 2 * * SUN"            # when each window opens
//	    timezone: Europe/Berlin        # default: the local zone
//	    duration: 2h                   # how long it stays open
//	    reason: database backup        # optional, for the dashboard and notices
//
//	pipelines:                         # default: one per folder of .sql files
//	  - name: ingest                   # default: the name of the first sql entry
//	    sql: pipelines/ingest          # a folder, a .sql file, a glob, or a list of them
//	    trigger: { every: 30s }        # and any other key of defaults
//
//	saved_settings: allow              # or refuse: only this file counts (see below)
//
//	targets:                           # environments, chosen with --target or STREAM_TARGET
//	  prod:
//	    storage: s3://lake/shop        # any key above but name, pipelines and targets
//	    saved_settings: refuse
//	    compute:
//	      large: { max_concurrent_updates: 4 }   # merges with the pool above
//	    defaults:
//	      trigger: { every: 1m }
//	    pipelines:                     # settings of the pipelines above, by name
//	      ingest:
//	        parameters: { region: eu }
//
// A target changes the file in place. Its keys go over the same keys of
// the file: two mappings merge key by key, and any other value (a list,
// a scalar) replaces the file's. server.tokens replaces whole. Under
// defaults and pipelines, the target's settings go over the file's as a
// pipeline's settings go over the defaults: trigger, retries and each
// budget dimension replace whole, parameters merge name by name, and a
// short value keeps the type the file declares. A target cannot rename
// the project, nor add, remove, rename or re-point a pipeline. Without a
// target the file applies as written. See Target and ADR-0032.
//
// A pipeline's SQL refers to a parameter as {{name}} (spaces inside the
// braces are allowed). Each value is checked against the parameter's type
// and goes into the SQL as one literal of that type: WHERE region =
// {{region}} compares with the string 'us', and amount > {{min_amount}}
// with the DECIMAL 10.50. Only an identifier goes in as text, after it
// passes the identifier grammar. Inside a quoted string the value is
// part of the string, escaped, so read_files('{{landing}}/') still works.
// References in comments are left alone, \{{ writes a literal {{, and a
// reference to a parameter that is not set is an error.
// {{pipeline.name}} is the pipeline's own name, a string. {{secret:name}}
// is the value of a secret, read from STREAM_SECRET_<NAME> or the secrets
// file when the pipeline is built, and masked wherever stream shows it.
// See package internal/sqlproject and ADR-0027.
//
// A compute pool fills parallelism and ingestion.memory_bound for the
// pipelines in it that do not set them, and limits how many of their
// updates run at once. Settings changed while `stream serve` runs (from the
// dashboard or the API) are saved apart from this file, under
// <checkpoints>/_settings/, and win over it until they are reset; see
// Overrides. With saved_settings: refuse the server refuses to save them,
// and saved settings it finds do not apply: only the file counts. Give
// each target its own checkpoints, so that each keeps its own saved
// settings.
//
// Paths are relative to the folder of the config file. Scalars may use
// ${VAR} and ${VAR:-default}: an unset VAR with no default is an error, and
// $${ writes a literal ${. Durations are written like 500ms, 10s, 5m, 2h,
// 7d or 1h30m. Unknown keys are errors.
//
// memory_limit sets a target for operator state and running epochs across
// all pipelines. Process RSS can exceed it. Each file source uses the
// smaller of its own ingestion.memory_bound (automatic if omitted) and
// its share of the target. Keep the target and pipeline count stable when
// replaying damaged input with segment or file skips, since piece sizes
// can change which rows are skipped.
//
// Both stream run and stream serve accept --memory-limit to override
// the file. For example, stream run . --once --memory-limit 1GiB raises
// the example target, and stream serve . --memory-limit 0 disables it.
//
// Without a config file, Discover uses the folder layout alone: the folder
// and each folder below it that holds .sql files is one pipeline named after
// the folder, and folders whose names start with "_" or "." are skipped.
package config

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/plan"
)

// Default values.
const (
	DefaultAddress = "127.0.0.1:8081"
	// DefaultShutdownGrace is how long a stopping service lets its
	// running updates finish the epoch they are in.
	DefaultShutdownGrace = 10 * time.Second
	DefaultStorage       = "_lake"        // relative to the project folder
	CheckpointsDir       = "_checkpoints" // default checkpoints: <storage>/_checkpoints
	DefaultMaxUpdates    = 1000
	// DefaultSettingsVersions is how many versions of a pipeline's saved
	// settings the history keeps.
	DefaultSettingsVersions = 100
	// DefaultTokenName is the name of auth_token (and of STREAM_TOKEN):
	// the actor that events record for what is done with it.
	DefaultTokenName   = "default"
	DefaultRetention   = 30 * 24 * time.Hour
	DefaultEvery       = 10 * time.Second
	DefaultLogLevel    = "info"
	DefaultLogFormat   = "text"
	AuthTokenEnv       = "STREAM_TOKEN"
	DefaultFreshCheck  = 5 * time.Second
	DefaultRefresh     = plan.RefreshRecompute
	DefaultEvolution   = EvolutionAddNewColumns
	DefaultOnViolation = ViolationWarn
)

// Config is a parsed and validated stream.yaml.
type Config struct {
	// Name names the service. Load and Discover default it to the name of
	// the project folder.
	Name string

	// Dir is the project folder: relative paths are relative to it. It is
	// set by Load, Discover and Resolve, and empty after Parse.
	Dir string

	// Storage is where tables live: a local path or a URL such as
	// s3://bucket/prefix. Default: <Dir>/_lake.
	Storage string

	// Checkpoints is where checkpoints and event logs live. Default:
	// <Storage>/_checkpoints.
	Checkpoints string

	// MemoryLimit is the engine's shared target in bytes. Zero disables it.
	MemoryLimit int64

	S3        S3
	Server    Server
	History   History
	Log       Log
	Freshness FreshnessService
	Secrets   Secrets
	Defaults  Settings

	// Identities are the service identities pipelines run as, in the
	// file's order (ADR-0039). DefaultIdentity always exists: when the
	// file does not declare it, it may read every secret and location.
	Identities []*Identity

	// Notifications are the webhooks the service posts events to.
	Notifications Notifications

	// Compute are the named compute pools, in the file's order. The pool
	// DefaultPool always exists, with no limits, unless the file defines
	// it.
	Compute []*ComputePool

	// Maintenance are the windows that hold a pool or a pipeline on a
	// schedule, in the file's order.
	Maintenance []*MaintenanceWindow

	// Pipelines are the pipelines to run, in the file's order. If the
	// pipelines key is missing, Resolve finds them from the folder layout.
	Pipelines []*Pipeline

	// Target is the target of the file that this config applies: its
	// keys are already merged into every other field. Empty means the
	// file as written, with no target.
	Target string

	// Targets are the names of the targets the file declares, in the
	// file's order.
	Targets []string

	// SavedSettings says whether the settings saved while `stream serve`
	// runs apply: SavedSettingsAllow (the default) or SavedSettingsRefuse,
	// for a target where only the file counts.
	SavedSettings string

	fromFolders bool // resolved by folder discovery
	discover    bool // no pipelines key: find them from the folder layout
	// overlay holds the pipelines key of the target, for pipelines that
	// folder discovery finds later.
	overlay *pipelineOverlay
}

// S3 configures access to s3:// URLs: server.FromConfig and `stream serve`
// build an s3.Opener from it, so each config has its own settings. Empty
// fields fall back as in storage/s3: the region and endpoint to AWS_REGION
// and AWS_ENDPOINT_URL_S3 (and so on), and empty credentials to the AWS_*
// environment variables.
type S3 struct {
	Endpoint        string // `endpoint`, such as http://localhost:9000
	Region          string // `region`
	PathStyle       bool   // `path_style`: <endpoint>/<bucket>/<key> addressing
	AccessKeyID     string // `access_key_id`
	SecretAccessKey Secret // `secret_access_key`
	SessionToken    Secret // `session_token`
}

// IsZero reports whether no S3 setting is set.
func (s S3) IsZero() bool { return s == S3{} }

// Server configures the HTTP server: API, dashboard and metrics.
type Server struct {
	// Address is the listen address. Default 127.0.0.1:8081.
	Address string
	// Dashboard serves the web dashboard. Default true.
	Dashboard bool
	// Metrics serves Prometheus metrics at /metrics. Default true.
	Metrics bool
	// AuthToken, when set, is the bearer token the API and dashboard
	// require, with the role DefaultRole (admin). Default: the
	// STREAM_TOKEN environment variable.
	AuthToken Secret
	// Tokens are more bearer tokens, each with a name, a role and
	// optionally the pipelines the role applies to. The name is the
	// actor that events and the settings history record for what is done
	// with the token. AuthToken is named DefaultTokenName and has the
	// role DefaultRole.
	Tokens []NamedToken
	// AllowUnauthenticated allows a non-loopback Address with no
	// token, and lets anyone who can reach it control the pipelines.
	// Default false: such a config is an error.
	AllowUnauthenticated bool
	// ShutdownGrace is how long a stopping service waits for its running
	// updates to finish the epoch they are in and save it. An epoch that
	// is not done then is cut, and the next start does it again. Zero
	// cuts at once. Default DefaultShutdownGrace.
	ShutdownGrace time.Duration
}

// History bounds what the service remembers about past updates.
type History struct {
	// MaxUpdates is how many updates per pipeline the in-memory index
	// keeps for the dashboard. Default 1000.
	MaxUpdates int
	// Retention is how long the event log keeps updates. Default 30 days.
	Retention time.Duration
	// SettingsVersions is how many versions of each pipeline's saved
	// settings the settings history keeps. Default 100.
	SettingsVersions int
}

// FreshnessService configures the wall-clock freshness checker. It does
// nothing while no pipeline declares a freshness bound.
type FreshnessService struct {
	// Check is how often the checker measures every declared table.
	// Default 5s. It runs on its own timer, so a stalled, paused or
	// failing pipeline is still checked. A level change is a
	// notification (freshness_warn, freshness_breach,
	// freshness_recovered): see Notifications.
	Check time.Duration
}

// Secrets says where the values of {{secret:name}} references come from,
// besides the environment variables STREAM_SECRET_<NAME>, which win.
type Secrets struct {
	// File is a file of name=value lines, one secret per line, with #
	// comments. A relative path is relative to the project folder. Empty:
	// secrets come from the environment only.
	File string
}

// Log configures the service's log.
type Log struct {
	Level  string // debug, info, warn or error. Default info.
	Format string // text or json. Default text.
}

// DefaultPool is the compute pool of a pipeline that names none.
const DefaultPool = "default"

// ComputePool is a named group of pipelines that share compute: a size
// that pipelines pick by name instead of setting each knob. Today every
// pool runs in the one engine of the process; the pool decides the
// defaults of its pipelines and how many of their updates run at once.
type ComputePool struct {
	Name        string
	Description string
	// Parallelism is the parallelism of the pool's pipelines that set
	// none. 0 leaves the engine's default.
	Parallelism int
	// MemoryBound is the ingestion.memory_bound of the pool's pipelines
	// that set none, in bytes. 0 leaves automatic sizing.
	MemoryBound int64
	// MaxConcurrentUpdates is how many updates of the pool's pipelines run
	// at once. 0 sets no limit beyond the service's own.
	MaxConcurrentUpdates int
	// Line is the line of the pool in the config file, or 0.
	Line int
}

// Pool returns the compute pool named name, or nil. The name "" and
// DefaultPool always find a pool: the file's own "default", or an empty
// one.
func (cfg *Config) Pool(name string) *ComputePool {
	if name == "" {
		name = DefaultPool
	}
	for _, pool := range cfg.Compute {
		if pool.Name == name {
			return pool
		}
	}
	if name == DefaultPool {
		return &ComputePool{Name: DefaultPool}
	}
	return nil
}

// Pools returns every compute pool, DefaultPool first when the file does
// not define it.
func (cfg *Config) Pools() []*ComputePool {
	if slices.ContainsFunc(cfg.Compute, func(pool *ComputePool) bool { return pool.Name == DefaultPool }) {
		return slices.Clone(cfg.Compute)
	}
	return append([]*ComputePool{{Name: DefaultPool}}, cfg.Compute...)
}

// Settings are the settings a pipeline has, which it can also inherit from
// the defaults key.
type Settings struct {
	// Compute names the compute pool the pipeline runs in. Empty means
	// DefaultPool.
	Compute string
	// Parameters are the values of the {{name}} references in the
	// pipeline's SQL, as text. A pipeline's own parameters are added to
	// the defaults' parameters key by key. A value may be a secret
	// reference, {{secret:name}}.
	Parameters map[string]string
	// ParameterTypes are the types the file declares for parameters, key
	// by key as Parameters. A parameter with no declared type is a
	// string. Each value is checked against its type, and goes into the
	// SQL as one literal of that type.
	ParameterTypes map[string]ParameterType
	// Trigger says when the pipeline runs. Default: every 10s.
	Trigger Trigger
	// Parallelism is how many workers run the pipeline's operators. 0 means
	// the engine's default.
	Parallelism int
	// RefreshPolicy is what happens to a table whose definition changes:
	// plan.RefreshRecompute (the default) or plan.RefreshNewDataOnly. It is the
	// default for the table property refresh_policy.
	RefreshPolicy plan.RefreshPolicy
	// SchemaEvolution is the default schema evolution mode of file sources:
	// addNewColumns (the default), rescue, failOnNewColumns or none, as in
	// row.ParseEvolution. It applies to every read_files call of the
	// pipeline that does not set schemaEvolutionMode itself.
	SchemaEvolution string
	// Ingestion sets defaults for read_files. An explicit SQL option wins.
	Ingestion Ingestion
	// Expectations are the defaults for expectations.
	Expectations Expectations
	// Budget is what the pipeline may spend: a limit per resource, the
	// window it is measured over, and what happens when it is passed. The
	// zero budget declares nothing, and such a pipeline behaves exactly as
	// it did before budgets existed.
	Budget budget.Budget
	// Freshness is the pipeline's freshness service level: how far behind
	// its sources its tables may fall, and how the engine keeps them
	// current. The zero value declares nothing, and a pipeline that
	// declares nothing is never checked. A table may override it with its
	// own freshness.* properties.
	Freshness freshness.Declaration
	// Lineage says what the pipeline records about where its data came
	// from.
	Lineage Lineage
	// Timeout is how long one update may run. An update that runs longer
	// is stopped between two steps and fails with the error kind
	// "timeout". 0, the default, sets no limit.
	Timeout time.Duration
	// Retries is how a failed update is tried again. The zero value tries
	// again for as long as the pipeline fails.
	Retries Retries
	// Priority orders the updates that wait for a slot of the same compute
	// pool: a higher priority goes first, and updates of one priority go
	// in the order they started to wait. The default is 0; a priority may
	// be negative.
	Priority int
	// RunAs names the identity the pipeline runs as (see Identity). Empty
	// means DefaultIdentity. Changing it on a running server needs the
	// admin role.
	RunAs string
}

// Lineage is what a pipeline records about where its data came from, beyond
// the column lineage that its definition gives for free.
type Lineage struct {
	// Capture makes every epoch record which files it read, beside each
	// table it read them for. It covers the epochs that run while it is on:
	// a version already written cannot be given its files later, because
	// nothing else records them.
	Capture bool
	// Set says that the file sets Capture, for the pipeline or in the
	// defaults. Without it the engine's own default holds
	// (engine.CaptureLineage, which the --lineage flag turns on).
	Set bool
}

// Ingestion holds the file read options set in stream.yaml. Omitted
// options leave the source defaults in effect.
type Ingestion struct {
	Mode         string
	SkipMode     string
	ChunkRetries *int // nil leaves the retry count unset, zero disables retries
	SchemaPolicy string
	MemoryBound  int64 // raw bytes, zero means automatic sizing
}

// inherit returns a copy of the settings for one pipeline, sharing
// nothing with them. A pipeline that declares a budget limit must not
// change the project's defaults, nor another pipeline that inherited them.
func (settings Settings) inherit() Settings {
	settings.Budget = settings.Budget.Clone()
	settings.Parameters = maps.Clone(settings.Parameters)
	settings.ParameterTypes = maps.Clone(settings.ParameterTypes)
	settings.Retries = settings.Retries.clone()
	if count := settings.Ingestion.ChunkRetries; count != nil {
		settings.Ingestion.ChunkRetries = new(*count)
	}
	return settings
}

// Values of Settings.SchemaEvolution; the same as row.Evolution's names.
const (
	EvolutionAddNewColumns    = "addNewColumns"
	EvolutionRescue           = "rescue"
	EvolutionFailOnNewColumns = "failOnNewColumns"
	EvolutionNone             = "none"
)

// Expectations are defaults for a pipeline's expectations.
type Expectations struct {
	// OnViolation is what an expectation with no ON VIOLATION clause does
	// with a failing row: ViolationWarn (keep it and count it, the
	// default), ViolationDrop or ViolationFail.
	OnViolation string
}

// Values of Expectations.OnViolation.
const (
	ViolationWarn = "warn"
	ViolationDrop = "drop"
	ViolationFail = "fail"
)

// TriggerKind is what starts a pipeline's updates.
type TriggerKind string

// The trigger kinds. TriggerOnce is not written in the file: `stream run
// --once` uses it.
const (
	TriggerEvery      TriggerKind = "every"      // poll sources at an interval
	TriggerOnArrival  TriggerKind = "on_arrival" // run soon after a file lands in a source folder
	TriggerContinuous TriggerKind = "continuous" // run updates back to back
	TriggerCron       TriggerKind = "cron"       // run on a cron schedule
	TriggerManual     TriggerKind = "manual"     // run only from the API or dashboard
	TriggerOnce       TriggerKind = "once"       // process what is there, then stop
)

// CronMacros are the cron macros a trigger may use instead of 5 fields,
// with the 5-field expressions they stand for. Matching ignores case.
var CronMacros = map[string]string{
	"@hourly":   "0 * * * *",
	"@daily":    "0 0 * * *",
	"@midnight": "0 0 * * *",
	"@weekly":   "0 0 * * 0",
	"@monthly":  "0 0 1 * *",
	"@yearly":   "0 0 1 1 *",
	"@annually": "0 0 1 1 *",
}

// The defaults of an on_arrival trigger, as String prints them: those of
// schedule.OnArrival, which a test of package schedule keeps equal (this
// package cannot import that one).
const (
	arrivalCheck  = 250 * time.Millisecond
	arrivalSettle = time.Second
)

// Trigger says when a pipeline runs.
type Trigger struct {
	Kind TriggerKind
	// Every is the polling interval of TriggerEvery, or how often
	// TriggerOnArrival looks at the sources.
	Every time.Duration
	// Settle is how long TriggerOnArrival waits for new input to stop
	// changing before it starts an epoch. 0 is the scheduler's default.
	Settle time.Duration
	// Cron is the cron expression of TriggerCron, as written: 5 fields
	// (minute, hour, day of month, month, day of week) or one of
	// CronMacros.
	Cron string
	// Timezone is the IANA time zone of Cron. Empty means the local time
	// zone.
	Timezone string
}

func (trigger Trigger) String() string {
	switch trigger.Kind {
	case TriggerEvery:
		return "every " + formatDuration(trigger.Every)
	case TriggerOnArrival:
		check, settle := trigger.Every, trigger.Settle
		if check <= 0 {
			check = arrivalCheck
		}
		if settle <= 0 {
			settle = arrivalSettle
		}
		return "on_arrival " + formatDuration(check) + " settle " + formatDuration(settle)
	case TriggerCron:
		if trigger.Timezone != "" {
			return fmt.Sprintf("cron %q in %s", trigger.Cron, trigger.Timezone)
		}
		return fmt.Sprintf("cron %q", trigger.Cron)
	}
	return string(trigger.Kind)
}

// Pipeline is one pipeline: a set of SQL files.
type Pipeline struct {
	// Name names the pipeline. It must be unique. Default: the name of the
	// first entry of SQL, without .sql.
	Name string
	// SQL are the entries of the sql key as written: folders (every .sql
	// file in the folder, not its subfolders), .sql files and globs.
	SQL []string
	// Files are the .sql files that SQL names, as absolute paths in order.
	// Resolve sets them.
	Files []string
	// Line is the line of the pipeline in the config file, or 0.
	Line int

	Settings
}

// Secret is a string that is not printed: String and MarshalText return
// "<redacted>" unless it is empty. Use string(s) for the value.
type Secret string

func (s Secret) String() string {
	if s == "" {
		return ""
	}
	return "<redacted>"
}

// GoString hides the value from %#v.
func (s Secret) GoString() string { return fmt.Sprintf("%q", s.String()) }

// MarshalText hides the value from encoders such as encoding/json.
func (s Secret) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// defaults returns a Config with every default that does not depend on the
// project folder.
func defaults() *Config {
	return &Config{
		Server: Server{Address: DefaultAddress, Dashboard: true, Metrics: true, ShutdownGrace: DefaultShutdownGrace},
		History: History{
			MaxUpdates:       DefaultMaxUpdates,
			Retention:        DefaultRetention,
			SettingsVersions: DefaultSettingsVersions,
		},
		Log:           Log{Level: DefaultLogLevel, Format: DefaultLogFormat},
		Freshness:     FreshnessService{Check: DefaultFreshCheck},
		Defaults:      defaultSettings(),
		SavedSettings: SavedSettingsAllow,
	}
}

func defaultSettings() Settings {
	return Settings{
		Trigger:         Trigger{Kind: TriggerEvery, Every: DefaultEvery},
		RefreshPolicy:   DefaultRefresh,
		SchemaEvolution: DefaultEvolution,
		Expectations:    Expectations{OnViolation: DefaultOnViolation},
	}
}

// Pipeline returns the pipeline named name, or nil.
func (cfg *Config) Pipeline(name string) *Pipeline {
	for _, p := range cfg.Pipelines {
		if p.Name == name {
			return p
		}
	}
	return nil
}

// isURL reports whether s is a URL rather than a local path.
func isURL(s string) bool { return strings.Contains(s, "://") }
