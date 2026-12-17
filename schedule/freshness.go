package schedule

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/observe"
)

// DefaultFreshnessCheck is how often the freshness checker measures every
// declared table when the service does not say.
const DefaultFreshnessCheck = 5 * time.Second

// freshChecker measures the lag of every table that declared a freshness
// bound, on its own wall-clock timer. It runs whether or not updates run,
// so a stalled pipeline, a paused pipeline and a source that fails to list
// are all still checked, and it starts only when at least one table
// declared a bound: a service with no declaration has no checker, no
// extra trigger and no extra cost.
//
// The lag is measured from durable facts alone: the committed offsets in
// the checkpoint, the landing times of the input waiting after them, and
// the times in the tables' commit logs. A restart therefore rebuilds the
// same lag, and adopts the level it implies without reporting it again.
type freshChecker struct {
	service *Service
	now     func() time.Time
	tables  []*freshTable
	stop    context.CancelFunc
}

// freshTable is one table with a freshness bound.
type freshTable struct {
	generation  uint64
	restored    bool // the first pass adopts the level without reporting it
	pipeline    *pipe
	name        string
	location    string
	declaration freshness.Declaration
	tracker     *freshness.Tracker
	// sources are the sources the table reads, directly or through other
	// tables of its pipeline, and chain is how each one reaches it.
	sources []*observe.SourceInfo
	chain   map[string]string
	// failedAt is when each source first failed to be listed, so that a
	// table with no commit of its own still ages while its input cannot
	// be seen at all.
	failedAt map[string]time.Time
}

// FreshnessError marks a malformed declaration or conflicting modes.
type FreshnessError struct{ error }

func (problem *FreshnessError) Unwrap() error { return problem.error }

// applyFreshness sets the trigger without enforcing feasibility. Checking
// upstream promises needs all pipelines, which Add has not seen yet.
func (pipeline *pipe) applyFreshness() error {
	plan, err := resolveDeclarations(pipeline.info, pipeline.trig, pipeline.fresh)
	if err != nil {
		return &FreshnessError{err}
	}
	pipeline.trig, pipeline.deferred = plan.trigger, plan.mode == freshness.ModeDeferred
	return nil
}

type freshnessPlan struct {
	trigger Trigger
	mode    freshness.Mode
	every   time.Duration
	tables  []TableFreshness
}

// Explicit table modes override the pipeline default and must agree with
// each other. Resolve the trigger only after seeing the last table.
func resolveDeclarations(pipeline *observe.PipelineInfo, trigger Trigger, defaults freshness.Declaration) (freshnessPlan, error) {
	plan := freshnessPlan{trigger: trigger, mode: defaults.Mode, every: defaults.Every}
	if err := defaults.Validate(); err != nil {
		return plan, fmt.Errorf("schedule: pipeline %s: %w", pipeline.Name, err)
	}
	owner := ""
	for _, info := range pipeline.Tables {
		properties, err := freshness.FromProperties(info.Properties)
		if err != nil {
			return plan, fmt.Errorf("schedule: pipeline %s, table %s: %w", pipeline.Name, info.Name, err)
		}
		declaration := resolveFreshness(info, properties, defaults)
		if err := declaration.Validate(); err != nil {
			return plan, fmt.Errorf("schedule: pipeline %s, table %s: %w", pipeline.Name, info.Name, err)
		}
		if declaration.Declared() {
			plan.tables = append(plan.tables, TableFreshness{pipeline: pipeline.Name, Table: info.Name,
				Declaration: declaration, inputs: info.Inputs})
		}
		own := freshness.Resolve(info.Freshness, properties)
		if own.Mode == freshness.ModeNone {
			continue
		}
		if owner != "" && (own.Mode != plan.mode || own.Every != plan.every) {
			return plan, fmt.Errorf("schedule: pipeline %s: tables %s and %s declare different freshness modes (%s and %s); "+
				"a mode triggers the whole pipeline, so declare one mode for it", pipeline.Name, owner, info.Name, plan.mode, own.Mode)
		}
		plan.mode, plan.every, owner = own.Mode, own.Every, info.Name
	}
	switch plan.mode {
	case freshness.ModeEager:
		plan.trigger = OnArrival(0, 0)
	case freshness.ModeDeferred:
		plan.trigger = Every(plan.every)
	}
	return plan, nil
}

// newFreshChecker returns the checker for the service's declared tables,
// or nil when nothing declared a bound.
func (service *Service) newFreshChecker() *freshChecker {
	checker := &freshChecker{service: service, now: service.cfg.now}
	for _, pipeline := range service.pipes {
		checker.tables = append(checker.tables, pipeline.freshTables()...)
	}
	if len(checker.tables) == 0 {
		return nil
	}
	return checker
}

func (pipeline *pipe) freshTables() []*freshTable {
	var tables []*freshTable
	for _, info := range pipeline.info.Tables {
		declaration := pipeline.tableFreshness(info)
		if !declaration.Bounded() {
			continue
		}
		sources, chain := readsOfTable(pipeline.info, info.Name)
		tables = append(tables, &freshTable{
			pipeline: pipeline, generation: pipeline.generation, name: info.Name, location: info.Location,
			declaration: declaration, tracker: freshness.NewTracker(declaration),
			sources: sources, chain: chain, failedAt: map[string]time.Time{},
		})
	}
	return tables
}

// tableFreshness is the declaration of one table: its own freshness.*
// properties, with everything it does not set taken from the pipeline's.
func (pipeline *pipe) tableFreshness(info *observe.TableInfo) freshness.Declaration {
	own, err := freshness.FromProperties(info.Properties)
	if err != nil {
		// Add rejected a bad property; a stale description cannot be
		// fixed here, so fall back to the pipeline's declaration.
		return pipeline.fresh
	}
	return resolveFreshness(info, own, pipeline.fresh)
}

// resolveFreshness combines the three levels that may declare a bound for
// a table: its data contract, its own freshness.* properties, then the
// pipeline's declaration (see freshness.Resolve).
func resolveFreshness(info *observe.TableInfo, own, pipeline freshness.Declaration) freshness.Declaration {
	return freshness.Resolve(info.Freshness, own, pipeline)
}

// readsOfTable returns the sources a table reads, directly or through
// other tables of its pipeline, and for each one the chain of table names
// that reaches it, as "orders <- source:landing".
func readsOfTable(info *observe.PipelineInfo, table string) ([]*observe.SourceInfo, map[string]string) {
	chain := map[string]string{}
	var sources []*observe.SourceInfo
	type step struct {
		table string
		path  []string
	}
	queue := []step{{table: table, path: []string{table}}}
	seen := map[string]bool{table: true}
	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		current := info.Table(node.table)
		if current == nil {
			continue
		}
		for _, input := range current.Inputs {
			if name, isSource := strings.CutPrefix(input, "source:"); isSource {
				source := info.Source(name)
				if source == nil || chain[name] != "" {
					continue
				}
				chain[name] = strings.Join(append(slices.Clone(node.path), input), " <- ")
				sources = append(sources, source)
				continue
			}
			if seen[input] {
				continue
			}
			seen[input] = true
			queue = append(queue, step{table: input, path: append(slices.Clone(node.path), input)})
		}
	}
	return sources, chain
}

// startFreshness starts the timer only if a table needs it (with service.mu held).
func (service *Service) startFreshness() {
	checker := service.newFreshChecker()
	if checker == nil {
		return
	}
	service.fresh = checker
	ctx, cancel := context.WithCancel(service.runCtx)
	checker.stop = cancel
	service.freshWG.Go(func() { checker.run(ctx, service.cfg.freshCheck) })
}

// replaceFreshness swaps only the replaced pipeline's trackers. Other
// pipelines keep their alert levels and the same timer.
func (service *Service) replaceFreshness(target *pipe) {
	if service.met != nil {
		for _, status := range target.freshness {
			service.met.TableFreshness.Delete(target.name, status.Table)
			for _, level := range []freshness.Level{freshness.Fresh, freshness.Warn, freshness.Breach} {
				service.met.TableFreshnessState.Delete(target.name, status.Table, string(level))
			}
		}
	}
	target.freshness = nil
	if service.fresh == nil {
		service.startFreshness()
		return
	}
	var tables []*freshTable
	for _, table := range service.fresh.tables {
		if table.pipeline != target {
			tables = append(tables, table)
		}
	}
	tables = append(tables, target.freshTables()...)
	service.fresh.tables = tables
	if len(tables) == 0 {
		service.fresh.stop()
		service.fresh = nil
	}
}

// run measures every declared table on its own timer until ctx is done.
func (checker *freshChecker) run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = DefaultFreshnessCheck
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	checker.checkOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			checker.checkOnce(ctx)
		}
	}
}

// checkOnce measures every declared table and reports the level changes.
func (checker *freshChecker) checkOnce(ctx context.Context) {
	now := checker.now()
	service := checker.service
	service.mu.Lock()
	tables := checker.tables // replaceFreshness installs a new slice
	service.mu.Unlock()
	for _, table := range tables {
		if ctx.Err() != nil {
			return
		}
		service.mu.Lock()
		if table.pipeline.generation != table.generation || service.replacing == table.pipeline {
			service.mu.Unlock()
			continue
		}
		table.pipeline.measuring = true
		service.mu.Unlock()
		reading := checker.measure(ctx, table, now)
		if !table.restored {
			table.restored = true
			table.tracker.Restore(reading, now)
		} else if change, moved := table.tracker.Observe(reading, now); moved {
			checker.report(ctx, table, change)
		}
		checker.publish(table)
		service.mu.Lock()
		table.pipeline.measuring = false
		service.mu.Unlock()
	}
}

// measure reads one table's lag from durable facts.
func (checker *freshChecker) measure(ctx context.Context, table *freshTable, now time.Time) freshness.Reading {
	if table.declaration.Of() == freshness.Processing {
		return checker.processingAge(ctx, table, now)
	}
	return checker.backlogAge(ctx, table, now)
}

// processingAge is now minus the time of the table's last commit. A table
// that has never committed is measured from when the service started, so
// that a pipeline which never produced anything does breach.
func (checker *freshChecker) processingAge(ctx context.Context, table *freshTable, now time.Time) freshness.Reading {
	since, committed := checker.lastCommit(ctx, table)
	if !committed {
		since = checker.service.Started()
	}
	if since.IsZero() {
		return freshness.Reading{Unknown: true}
	}
	age := now.Sub(since)
	if age < 0 {
		age = 0
	}
	cause := ""
	if age > 0 {
		cause = fmt.Sprintf("%s last committed %s ago", table.name, age.Round(time.Second))
	}
	return freshness.Reading{Age: age, Cause: cause}
}

// backlogAge is now minus the landing time of the oldest input that is
// available and not yet committed, over every source the table reads. It
// is 0 when nothing waits, so a quiet source does not age.
//
// A source that cannot be listed is counted from the table's last commit
// instead: the engine cannot see what is waiting there, so it reports how
// long it has been since the table last produced anything, and names the
// source as the cause. That keeps a failing source from looking fresh.
// Another source can keep the table committing, though, so that age can be
// small while old input waits unseen.
//
// A source can also have input waiting that it cannot date. In both cases
// the age leaves out input that may be older, so the reading is marked
// AtLeast: it can raise the table's level but not lower it.
func (checker *freshChecker) backlogAge(ctx context.Context, table *freshTable, now time.Time) freshness.Reading {
	committed, known := checker.offsets(ctx, table.pipeline)
	if !known {
		return freshness.Reading{Unknown: true}
	}
	var oldest time.Time
	cause := ""
	take := func(landed time.Time, why string) {
		if landed.IsZero() || !oldest.IsZero() && !landed.Before(oldest) {
			return
		}
		oldest, cause = landed, why
	}
	// partial notes that the age leaves out a source: one that could not
	// be listed, or one that has input waiting but cannot say when it
	// landed. Neither is the same as having nothing to read, and must not
	// be treated as one: see the end of this function.
	partial := false
	for _, source := range table.sources {
		if source.Backlog == nil {
			continue
		}
		count, _, landed, err := source.Backlog(ctx, committed[source.Name])
		switch {
		case err != nil:
			partial = true
			take(table.blindSince(ctx, checker, source.Name, now),
				table.chain[source.Name]+" (cannot be read: "+err.Error()+")")
		case count == 0:
			// Nothing waits in this source; it does not age the table.
		case landed.IsZero():
			delete(table.failedAt, source.Name)
			partial = true
		default:
			delete(table.failedAt, source.Name)
			take(landed, table.chain[source.Name]+" (waiting since "+landed.UTC().Format(time.RFC3339)+")")
		}
	}
	if oldest.IsZero() {
		if partial {
			// Input is waiting that nothing can date, and no other
			// source gave a time to measure from. The lag is not zero,
			// it is unmeasured, so say so: an Unknown reading leaves the
			// level where it was, where a zero age would declare the
			// table current and quietly clear a breach.
			return freshness.Reading{Unknown: true}
		}
		return freshness.Reading{} // nothing waits: the table is current
	}
	age := now.Sub(oldest)
	if age < 0 {
		age = 0
	}
	return freshness.Reading{Age: age, Cause: cause, AtLeast: partial}
}

// blindSince is the time a table has been unable to see what waits in a
// source: its own last commit, else the service's start, else when the
// listing first failed. Something has to age, or a source that cannot be
// listed at all would look as fresh as an empty one.
func (table *freshTable) blindSince(ctx context.Context, checker *freshChecker, source string, now time.Time) time.Time {
	if since, committed := checker.lastCommit(ctx, table); committed {
		return since
	}
	if started := checker.service.Started(); !started.IsZero() {
		return started
	}
	if since, ok := table.failedAt[source]; ok {
		return since
	}
	table.failedAt[source] = now
	return now
}

// offsets reads the committed source offsets of a pipeline. They are the
// durable record of what the pipeline has read, so the lag rebuilt from
// them after a restart is the lag the last process measured.
func (checker *freshChecker) offsets(ctx context.Context, pipeline *pipe) (map[string][]byte, bool) {
	checkpoint, err := engine.ReadCheckpoint(ctx, checker.service.cfg.checkpoints, pipeline.name)
	if err != nil {
		return nil, false
	}
	return checkpoint.Ends, true
}

// lastCommit reads when the table last committed, from its own log.
func (checker *freshChecker) lastCommit(ctx context.Context, table *freshTable) (time.Time, bool) {
	if table.location == "" {
		return time.Time{}, false
	}
	stats, _, err := observe.TableSize(ctx, table.location)
	if err != nil || stats.LastCommit == nil {
		return time.Time{}, false
	}
	return *stats.LastCommit, true
}

// report records a level change: one event in the run model, the metric
// gauges, and the webhook when there is one. A level that does not change
// reports nothing, so a breach that lasts says it once.
func (checker *freshChecker) report(ctx context.Context, table *freshTable, change freshness.Change) {
	service := checker.service
	message := fmt.Sprintf("table %s is %s: %s is %s, %s is %s",
		table.name, levelText(change.Level), table.declaration.Of(), change.Age.Round(time.Second),
		boundText(change.Level), boundOf(table.declaration, change.Level))
	if change.Level == freshness.Fresh {
		message = fmt.Sprintf("table %s is fresh again: %s is %s",
			table.name, table.declaration.Of(), change.Age.Round(time.Second))
	}
	if change.Cause != "" {
		message += "; cause: " + change.Cause
	}
	service.rec.ServiceEvent(table.pipeline.name, change.Event(), change.Level.Severity(), message)
	service.cfg.log.Log(ctx, levelOfChange(change.Level), "schedule: "+change.Event(),
		"pipeline", table.pipeline.name, "table", table.name, "age", change.Age, "cause", change.Cause)
	checker.notify(ctx, table, change)
}

// levelOfChange is the log level a freshness change is written at.
func levelOfChange(level freshness.Level) slog.Level {
	switch level {
	case freshness.Breach:
		return slog.LevelError
	case freshness.Warn:
		return slog.LevelWarn
	}
	return slog.LevelInfo
}

// webhookClient is the HTTP client the freshness webhook uses. It is built
// once, so that several deliveries share its connections.
func (service *Service) webhookClient() *http.Client {
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.hooks == nil {
		service.hooks = &http.Client{Timeout: service.cfg.webhookTimeout}
	}
	return service.hooks
}

func levelText(level freshness.Level) string {
	if level == freshness.Breach {
		return "in breach of its freshness bound"
	}
	return "behind its freshness warning"
}

func boundText(level freshness.Level) string {
	if level == freshness.Breach {
		return "error_after"
	}
	return "warn_after"
}

func boundOf(declaration freshness.Declaration, level freshness.Level) time.Duration {
	if level == freshness.Breach {
		return declaration.ErrorAfter
	}
	return declaration.WarnAfter
}

// publish writes the table's freshness to the metric gauges and to the
// pipeline's snapshot. Only declared tables get a series.
func (checker *freshChecker) publish(table *freshTable) {
	service := checker.service
	status := observe.FreshnessStatus{
		Table: table.name, Measure: string(table.declaration.Of()), Level: string(table.tracker.Level()),
		AgeSeconds: table.tracker.Age().Seconds(), Since: table.tracker.Since().UTC(),
		Cause: table.tracker.Cause(), Mode: string(table.declaration.Mode),
		WarnAfterSeconds:  table.declaration.WarnAfter.Seconds(),
		ErrorAfterSeconds: table.declaration.ErrorAfter.Seconds(),
	}
	service.mu.Lock()
	replaced := false
	for i, old := range table.pipeline.freshness {
		if old.Table == status.Table {
			table.pipeline.freshness[i], replaced = status, true
			break
		}
	}
	if !replaced {
		table.pipeline.freshness = append(table.pipeline.freshness, status)
	}
	service.publish(table.pipeline)
	service.mu.Unlock()
	if service.met == nil {
		return
	}
	service.met.TableFreshness.With(table.pipeline.name, table.name).Set(status.AgeSeconds)
	for _, level := range []freshness.Level{freshness.Fresh, freshness.Warn, freshness.Breach} {
		value := 0.0
		if level == table.tracker.Level() {
			value = 1
		}
		service.met.TableFreshnessState.With(table.pipeline.name, table.name, string(level)).Set(value)
	}
}

// freshnessPayload is the JSON a webhook receives, one per level change.
type freshnessPayload struct {
	Pipeline   string    `json:"pipeline"`
	Table      string    `json:"table"`
	Level      string    `json:"level"`
	Previous   string    `json:"previous"`
	Measure    string    `json:"measure"`
	AgeSeconds float64   `json:"age_seconds"`
	BoundSecs  float64   `json:"bound_seconds"`
	Cause      string    `json:"cause,omitempty"`
	Seen       time.Time `json:"at"`
}

// notify posts one payload per level change to the configured webhook.
// Delivery is best effort: a webhook that is slow or down is logged and
// does not hold the checker up for more than its timeout, and it never
// changes what a pipeline commits.
func (checker *freshChecker) notify(ctx context.Context, table *freshTable, change freshness.Change) {
	service := checker.service
	if service.cfg.webhook == "" {
		return
	}
	payload := freshnessPayload{
		Pipeline: table.pipeline.name, Table: table.name, Level: string(change.Level), Previous: string(change.Previous),
		Measure: string(table.declaration.Of()), AgeSeconds: change.Age.Seconds(),
		BoundSecs: boundOf(table.declaration, change.Level).Seconds(), Cause: change.Cause, Seen: change.Seen.UTC(),
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	post, cancel := context.WithTimeout(context.WithoutCancel(ctx), service.cfg.webhookTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(post, http.MethodPost, service.cfg.webhook, bytes.NewReader(body))
	if err != nil {
		service.cfg.log.Warn("schedule: freshness webhook", "error", err)
		return
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := service.webhookClient().Do(request)
	if err != nil {
		service.cfg.log.Warn("schedule: freshness webhook", "url", service.cfg.webhook, "error", err)
		return
	}
	response.Body.Close()
	if response.StatusCode >= 300 {
		service.cfg.log.Warn("schedule: freshness webhook", "url", service.cfg.webhook, "status", response.Status)
	}
}

// Freshness returns the freshness of every declared table of a pipeline.
func (service *Service) Freshness(name string) []observe.FreshnessStatus {
	service.mu.Lock()
	defer service.mu.Unlock()
	if pipeline, known := service.byName[name]; known {
		return slices.Clone(pipeline.freshness)
	}
	return nil
}
