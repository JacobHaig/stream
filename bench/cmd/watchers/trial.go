package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"slices"
	"sync"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/processtime"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// Trial is one scale of one layout, run in its own process so that its
// memory and CPU are its own.
type Trial struct {
	Pipelines int    `json:"pipelines"`
	Layout    string `json:"layout"` // shared: one folder for all; separate: one folder each
	// Changed is how many pipelines get new input. With the shared layout
	// one file reaches all of them, so it is always Pipelines.
	Changed       int           `json:"changed"`
	Interval      time.Duration `json:"interval"`
	IdleIntervals int           `json:"idle_intervals"`
	Dir           string        `json:"dir"`
	MaxResident   int64         `json:"max_resident_bytes"`
	Timeout       time.Duration `json:"timeout"`
	Restart       bool          `json:"restart"`
	// MaxUpdates limits how many updates run at once (0: the service
	// default, no limit).
	MaxUpdates int `json:"max_updates"`
	// MaxChecks limits how many source checks run at once (0: the
	// service default, no limit).
	MaxChecks int `json:"max_checks"`
	// Profile, when set, is a folder to write CPU, lock and blocking
	// profiles of the first commits and of the idle window to. Profiling slows the run: a
	// profiled run measures where the time goes, not how much there is.
	Profile string `json:"profile,omitempty"`
}

// Result is what a trial measured. A trial that stopped early keeps what
// it measured before it stopped, and says why in Stopped.
type Result struct {
	Trial   Trial  `json:"trial"`
	Stopped string `json:"stopped,omitempty"` // why the trial ended early; empty when it finished
	Phase   string `json:"phase"`             // the last phase it reached

	GenerateMS int64 `json:"generate_ms"` // writing the seed input, outside every timed phase
	// Startup: adding the pipelines, until the service is ready, and until
	// every pipeline committed its seed row.
	RegisterMS    int64 `json:"register_ms"`
	ReadyMS       int64 `json:"ready_ms"`
	FirstCommitMS int64 `json:"first_commit_ms"`
	FirstFailed   int   `json:"first_failed"`
	// FirstSyncs are the local sync calls the first commits made.
	FirstSyncs storage.SyncStats `json:"first_syncs"`

	Idle    *Idle    `json:"idle,omitempty"`
	Arrival *Latency `json:"arrival,omitempty"`
	// ArrivalCalls are the bucket calls from publishing the file until the
	// last pipeline committed it (or the wait ended).
	ArrivalCalls  Counts `json:"arrival_calls,omitempty"`
	ArrivalWallMS int64  `json:"arrival_wall_ms,omitempty"`
	// Unchanged pipelines that advanced anyway (separate layout only).
	SpuriousUpdates int `json:"spurious_updates"`

	OutputsWrong   int      `json:"outputs_wrong"`
	RestartReadyMS int64    `json:"restart_ready_ms,omitempty"`
	RestartWrong   int      `json:"restart_wrong"`
	RestartMoved   int      `json:"restart_moved"`
	Problems       []string `json:"problems,omitempty"`
	PeakResident   int64    `json:"peak_resident_bytes"`
	// LeaseWrites counts the engine's lease writes, and SlowestLeaseMS
	// is the longest one took. The lease is lost when renewals fail for
	// its whole time to live (30s).
	LeaseWrites    int64   `json:"lease_writes"`
	SlowestLeaseMS float64 `json:"slowest_lease_ms"`
	// LeaseLists counts the listings of the lease after each renewal, and
	// SlowestLeaseListMS is the longest one took.
	LeaseLists         int64   `json:"lease_lists"`
	SlowestLeaseListMS float64 `json:"slowest_lease_list_ms"`
	// Threads is how many OS threads the Go runtime created in all.
	Threads int `json:"threads_created"`
}

// Idle is the idle window: every pipeline caught up, nothing arrives.
type Idle struct {
	WallMS     int64   `json:"wall_ms"`
	CPUMS      int64   `json:"cpu_ms"`
	CPUPerWall float64 `json:"cpu_per_wall"` // cores busy on average
	// Checks is how many source checks finished in the window, Expected
	// how many the triggers asked for.
	Checks        int64             `json:"checks"`
	Expected      int64             `json:"expected_checks"`
	CPUPerCheckUS float64           `json:"cpu_per_check_us"`
	GCs           uint64            `json:"gcs"`
	GCPauseMS     float64           `json:"gc_pause_ms"`
	HeapBytes     uint64            `json:"heap_bytes"`     // live heap objects at the end
	GoBytes       uint64            `json:"go_bytes"`       // all memory the Go runtime mapped, at the end
	Goroutines    uint64            `json:"goroutines"`     // at the end
	WorstAgeMS    int64             `json:"worst_check_ms"` // oldest last check at the end of the window
	Calls         Counts            `json:"calls"`
	Syncs         storage.SyncStats `json:"syncs"`
	LandingReads  int64             `json:"landing_reads"`  // listings and revision checks of the watched folders
	DistinctDirs  int               `json:"distinct_dirs"`  // folders the pipelines watch
	Writes        int64             `json:"writes"`         // any write, in any area
	Updates       int               `json:"updates"`        // updates that ran in the window; must be 0
	VersionsMoved int               `json:"versions_moved"` // output versions that moved; must be 0
}

// trialRun holds the moving parts of one trial.
type trialRun struct {
	trial       Trial
	landing     string
	lake        string
	checkpoints string
	staging     string
	names       []string
	tally       *counter
	result      *Result
}

func pipelineName(index int) string { return fmt.Sprintf("p%06d", index) }

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// runTrial runs one trial and always returns a Result, with the reason it
// stopped when it did not finish.
func runTrial(parent context.Context, trial Trial) Result {
	result := Result{Trial: trial, Phase: "setup"}
	run := &trialRun{
		trial: trial, result: &result,
		landing:     filepath.Join(trial.Dir, "landing"),
		lake:        filepath.Join(trial.Dir, "lake"),
		checkpoints: filepath.Join(trial.Dir, "checkpoints"),
		staging:     filepath.Join(trial.Dir, "staging"),
	}
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	if trial.Timeout > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeoutCause(ctx, trial.Timeout, errors.New("the trial timed out"))
		defer stop()
	}
	var watchers sync.WaitGroup
	watchers.Go(func() { watchResident(ctx, cancel, trial.MaxResident) })
	err := run.steps(ctx)
	cancel(nil)
	watchers.Wait()
	result.PeakResident = peakResident()
	if run.tally != nil {
		result.LeaseWrites = run.tally.leaseWrites.Load()
		result.SlowestLeaseMS = float64(run.tally.slowestLease.Load()) / 1e6
		result.LeaseLists = run.tally.leaseLists.Load()
		result.SlowestLeaseListMS = float64(run.tally.slowestLeaseList.Load()) / 1e6
	}
	result.Threads = pprof.Lookup("threadcreate").Count()
	if err != nil {
		if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
			err = fmt.Errorf("%w (%v)", cause, err)
		}
		result.Stopped = err.Error()
	}
	return result
}

// watchResident cancels the trial when the process's resident set passes
// limit. A limit of 0 watches nothing.
func watchResident(ctx context.Context, cancel context.CancelCauseFunc, limit int64) {
	if limit <= 0 {
		return
	}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if resident := peakResident(); resident > limit {
				cancel(fmt.Errorf("resident set %d MiB passed the limit of %d MiB", resident>>20, limit>>20))
				return
			}
		}
	}
}

func (run *trialRun) steps(ctx context.Context) error {
	trial, result := run.trial, run.result
	for _, dir := range []string{run.landing, run.lake, run.checkpoints, run.staging} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	run.names = make([]string, trial.Pipelines)
	for index := range run.names {
		run.names[index] = pipelineName(index)
	}
	result.Phase = "generate"
	began := time.Now()
	if err := run.seed(); err != nil {
		return err
	}
	result.GenerateMS = time.Since(began).Milliseconds()

	run.tally = newCounter(run.landing, run.lake, run.checkpoints)
	service, err := run.start(ctx, &result.RegisterMS, &result.ReadyMS)
	if err != nil {
		return err
	}
	defer service.stop()

	result.Phase = "first commits"
	stopProfile, err := startProfile(profileFolder(trial.Profile, "first-commits"))
	if err != nil {
		return err
	}
	syncs0 := storage.LocalSyncStats()
	began = time.Now()
	finished, failed, unfinished, err := service.waitCommits(ctx, run.names, nil, began, 0)
	result.FirstSyncs = subtractSyncs(storage.LocalSyncStats(), syncs0)
	if profileErr := stopProfile(); profileErr != nil && err == nil {
		err = profileErr
	}
	result.FirstCommitMS = time.Since(began).Milliseconds()
	result.FirstFailed = failed
	result.Problems = append(result.Problems, service.failureLines(5)...)
	if err != nil {
		return err
	}
	if failed+unfinished > 0 {
		return fmt.Errorf("%d first updates failed and %d did not finish (of %d)", failed, unfinished, len(finished)+failed+unfinished)
	}

	// Two unchanged checks before the idle window starts.
	result.Phase = "settle"
	if err := sleep(ctx, 2*trial.Interval+trial.Interval/2); err != nil {
		return err
	}
	if err := run.idle(ctx, service); err != nil {
		return err
	}
	if err := run.arrive(ctx, service); err != nil {
		return err
	}
	result.Phase = "verify"
	after, err := run.readOutputs(ctx)
	if err != nil {
		return err
	}
	problems, wrong := checkOutputs(after, run.wantAfter, 5)
	result.OutputsWrong = wrong
	if wrong > 0 {
		result.Problems = append(result.Problems, joinProblems("after arrival", problems, wrong))
		return errors.New("outputs are wrong after the new file")
	}
	if !trial.Restart {
		result.Phase = "done"
		return nil
	}
	return run.restart(ctx, service, after)
}

// profileFolder returns the folder for the profiles of one phase, or ""
// when the trial is not profiled.
func profileFolder(root, phase string) string {
	if root == "" {
		return ""
	}
	return filepath.Join(root, phase)
}

// startProfile starts a CPU profile and samples lock contention and
// blocking into dir. The returned function stops them and writes the
// profiles. An empty dir profiles nothing.
func startProfile(dir string) (func() error, error) {
	if dir == "" {
		return func() error { return nil }, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	cpuFile, err := os.Create(filepath.Join(dir, "cpu.pprof"))
	if err != nil {
		return nil, err
	}
	if err := pprof.StartCPUProfile(cpuFile); err != nil {
		cpuFile.Close()
		return nil, err
	}
	runtime.SetMutexProfileFraction(10)
	runtime.SetBlockProfileRate(int(time.Millisecond))
	return func() error {
		pprof.StopCPUProfile()
		runtime.SetMutexProfileFraction(0)
		runtime.SetBlockProfileRate(0)
		errs := []error{cpuFile.Close()}
		for _, name := range []string{"mutex", "block", "goroutine"} {
			file, err := os.Create(filepath.Join(dir, name+".pprof"))
			if err != nil {
				errs = append(errs, err)
				continue
			}
			errs = append(errs, pprof.Lookup(name).WriteTo(file, 0), file.Close())
		}
		return errors.Join(errs...)
	}, nil
}

// subtractSyncs returns the sync calls made between two readings.
func subtractSyncs(later, earlier storage.SyncStats) storage.SyncStats {
	return storage.SyncStats{Writes: later.Writes - earlier.Writes, FullSyncs: later.FullSyncs - earlier.FullSyncs,
		Barriers: later.Barriers - earlier.Barriers, PlainSyncs: later.PlainSyncs - earlier.PlainSyncs}
}

// seed writes one file holding id 1 into each watched folder.
func (run *trialRun) seed() error {
	if run.trial.Layout == "shared" {
		return os.WriteFile(filepath.Join(run.landing, "seed.json"), []byte(`{"id": 1}`+"\n"), 0o644)
	}
	for _, name := range run.names {
		dir := filepath.Join(run.landing, name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "seed.json"), []byte(`{"id": 1}`+"\n"), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// folder returns the folder a pipeline watches.
func (run *trialRun) folder(name string) string {
	if run.trial.Layout == "shared" {
		return run.landing
	}
	return filepath.Join(run.landing, name)
}

// changed returns the pipelines that get the new file. With the separate
// layout they are spread evenly over all pipelines.
func (run *trialRun) changed() []string {
	if run.trial.Layout == "shared" || run.trial.Changed >= len(run.names) {
		return run.names
	}
	picked := make([]string, 0, run.trial.Changed)
	for index := range run.trial.Changed {
		picked = append(picked, run.names[index*len(run.names)/run.trial.Changed])
	}
	return picked
}

func (run *trialRun) wantAfter(name string) []int64 {
	if run.trial.Layout == "shared" || slices.Contains(run.changed(), name) {
		return []int64{1, 2}
	}
	return []int64{1}
}

// service is one running scheduler with its recorder and metrics.
type service struct {
	svc    *schedule.Service
	rec    *observe.Recorder
	met    *observe.Metrics
	cancel context.CancelFunc
	done   chan error
	// failures counts the errors of failed updates by their text, so a
	// size that fails says why.
	failures map[string]int
}

// start builds a service, adds every pipeline and runs it until it is
// ready. It writes how long adding and readiness took.
func (run *trialRun) start(ctx context.Context, registerMS, readyMS *int64) (*service, error) {
	run.result.Phase = "register"
	ctx = storage.WithOpener(ctx, run.tally.open)
	met := observe.NewMetrics()
	rec := observe.NewRecorder(observe.WithMetrics(met), observe.Persist(run.checkpoints), observe.Logger(quiet()))
	options := []schedule.Option{schedule.Checkpoints(run.checkpoints), schedule.Logger(quiet())}
	if run.trial.MaxUpdates > 0 {
		options = append(options, schedule.MaxConcurrentUpdates(run.trial.MaxUpdates))
	}
	if run.trial.MaxChecks > 0 {
		options = append(options, schedule.MaxConcurrentChecks(run.trial.MaxChecks))
	}
	svc := schedule.New(rec, met, options...)
	began := time.Now()
	for _, name := range run.names {
		pipeline := stream.NewPipeline(name, stream.Storage(filepath.Join(run.lake, name)))
		raw := pipeline.ReadFiles("input", run.folder(name)+string(filepath.Separator), stream.JSON)
		pipeline.StreamingTable("out", raw)
		if err := svc.Add(ctx, pipeline, schedule.Every(run.trial.Interval)); err != nil {
			return nil, fmt.Errorf("add %s: %w", name, err)
		}
	}
	*registerMS = time.Since(began).Milliseconds()
	run.result.Phase = "ready"
	runCtx, cancel := context.WithCancel(ctx)
	running := &service{svc: svc, rec: rec, met: met, cancel: cancel, done: make(chan error, 1), failures: map[string]int{}}
	go func() { running.done <- svc.Run(runCtx) }()
	began = time.Now()
	for {
		if ready, _ := svc.Ready(); ready {
			break
		}
		select {
		case err := <-running.done:
			return nil, fmt.Errorf("the service stopped before it was ready: %v", err)
		case <-ctx.Done():
			running.stop()
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	*readyMS = time.Since(began).Milliseconds()
	return running, nil
}

// stop stops the service and waits for Run to return.
func (running *service) stop() {
	if running.cancel == nil {
		return
	}
	running.cancel()
	running.cancel = nil
	<-running.done
}

// waitCommits waits until every named pipeline has finished an update
// newer than after[name] (0 when after is nil). It returns how long each
// took from since to the end of its update, and how many failed or did
// not finish within limit (0: until ctx ends).
func (running *service) waitCommits(ctx context.Context, names []string, after map[string]int64, since time.Time, limit time.Duration) (finished []time.Duration, failed, unfinished int, err error) {
	pending := slices.Clone(names)
	var deadline <-chan time.Time
	if limit > 0 {
		timer := time.NewTimer(limit)
		defer timer.Stop()
		deadline = timer.C
	}
	for {
		kept := pending[:0]
		for _, name := range pending {
			last, recorded := running.rec.Last(name)
			switch {
			case !recorded || last.ID <= after[name] || last.Ended == nil:
				kept = append(kept, name)
			case last.State == observe.UpdateCompleted:
				finished = append(finished, last.Ended.Sub(since))
			default:
				failed++
				running.failures[fmt.Sprintf("%s (%s, kind %q): %.300s", last.State, last.Cause, last.ErrorKind, last.Error)]++
			}
		}
		pending = kept
		if len(pending) == 0 {
			return finished, failed, 0, nil
		}
		select {
		case <-ctx.Done():
			return finished, failed, len(pending), ctx.Err()
		case <-deadline:
			return finished, failed, len(pending), nil
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// failureLines returns the most common failure texts, with their counts,
// and forgets them.
func (running *service) failureLines(limit int) []string {
	texts := slices.Collect(maps.Keys(running.failures))
	slices.SortFunc(texts, func(left, right string) int { return running.failures[right] - running.failures[left] })
	lines := []string{}
	for _, text := range texts[:min(limit, len(texts))] {
		lines = append(lines, fmt.Sprintf("%d updates: %s", running.failures[text], text))
	}
	clear(running.failures)
	return lines
}

// lastIDs returns the id of each pipeline's last update.
func (running *service) lastIDs(names []string) map[string]int64 {
	ids := make(map[string]int64, len(names))
	for _, name := range names {
		if last, recorded := running.rec.Last(name); recorded {
			ids[name] = last.ID
		}
	}
	return ids
}

// checks returns how many source checks have finished, over all pipelines.
func (running *service) checks(names []string) int64 {
	var total int64
	for _, name := range names {
		total += int64(running.met.SourcePoll.With(name).Count())
	}
	return total
}

var runtimeNames = []string{
	"/gc/cycles/total:gc-cycles",
	"/sched/pauses/total/gc:seconds",
	"/memory/classes/heap/objects:bytes",
	"/memory/classes/total:bytes",
	"/sched/goroutines:goroutines",
}

func readRuntime() []metrics.Sample {
	samples := make([]metrics.Sample, len(runtimeNames))
	for index, name := range runtimeNames {
		samples[index].Name = name
	}
	metrics.Read(samples)
	return samples
}

func pauseSeconds(sample metrics.Sample) float64 {
	if sample.Value.Kind() != metrics.KindFloat64Histogram {
		return 0
	}
	histogram := sample.Value.Float64Histogram()
	var total float64
	for index, count := range histogram.Counts {
		// The middle of each bucket; the outer buckets may be infinite.
		low, high := histogram.Buckets[index], histogram.Buckets[index+1]
		switch {
		case low < -1e300:
			total += float64(count) * high
		case high > 1e300:
			total += float64(count) * low
		default:
			total += float64(count) * (low + high) / 2
		}
	}
	return total
}

// idle measures the idle window. Reading the outputs and the check ages
// happens before and after it, not inside it.
func (run *trialRun) idle(ctx context.Context, running *service) error {
	trial, result := run.trial, run.result
	result.Phase = "idle"
	before, err := run.readOutputs(ctx)
	if err != nil {
		return err
	}
	updates := running.lastIDs(run.names)
	runtime.GC()
	calls0, checks0, samples0 := run.tally.snapshot(), running.checks(run.names), readRuntime()
	syncs0 := storage.LocalSyncStats()
	stopProfile, err := startProfile(profileFolder(trial.Profile, "idle"))
	if err != nil {
		return err
	}
	cpu0, wall0 := processtime.CPU(), time.Now()
	err = sleep(ctx, time.Duration(trial.IdleIntervals)*trial.Interval)
	if profileErr := stopProfile(); err == nil {
		err = profileErr
	}
	if err != nil {
		return err
	}
	wall, cpu := time.Since(wall0), processtime.CPU()-cpu0
	calls, checks, samples := run.tally.snapshot().minus(calls0), running.checks(run.names)-checks0, readRuntime()
	syncs := subtractSyncs(storage.LocalSyncStats(), syncs0)
	now := time.Now()

	idle := &Idle{
		WallMS: wall.Milliseconds(), CPUMS: cpu.Milliseconds(), CPUPerWall: cpu.Seconds() / wall.Seconds(),
		Checks: checks, Expected: int64(len(run.names)) * int64(wall/trial.Interval),
		GCs:        samples[0].Value.Uint64() - samples0[0].Value.Uint64(),
		GCPauseMS:  (pauseSeconds(samples[1]) - pauseSeconds(samples0[1])) * 1000,
		HeapBytes:  samples[2].Value.Uint64(),
		GoBytes:    samples[3].Value.Uint64(),
		Goroutines: samples[4].Value.Uint64(),
		Calls:      calls, LandingReads: calls.reads("landing"), Syncs: syncs,
		Writes: calls.writes("landing") + calls.writes("lake") + calls.writes("checkpoints") + calls.writes("other"),
	}
	if checks > 0 {
		idle.CPUPerCheckUS = float64(cpu.Microseconds()) / float64(checks)
	}
	idle.DistinctDirs = 1
	if trial.Layout != "shared" {
		idle.DistinctDirs = len(run.names)
	}
	for _, name := range run.names {
		for _, source := range running.svc.Sources(name) {
			if source.LastCheck == nil {
				idle.WorstAgeMS = max(idle.WorstAgeMS, now.Sub(wall0).Milliseconds())
				continue
			}
			idle.WorstAgeMS = max(idle.WorstAgeMS, now.Sub(*source.LastCheck).Milliseconds())
		}
	}
	for name, last := range running.lastIDs(run.names) {
		if last != updates[name] {
			idle.Updates++
		}
	}
	result.Idle = idle
	after, err := run.readOutputs(ctx)
	if err != nil {
		return err
	}
	problems, moved := checkVersions(before, after, 5)
	idle.VersionsMoved = moved
	if moved > 0 || idle.Updates > 0 {
		result.Problems = append(result.Problems, joinProblems("idle window", problems, moved))
		return fmt.Errorf("the idle window ran %d updates and moved %d output versions", idle.Updates, moved)
	}
	return nil
}

// arrive publishes the new file and times each pipeline's commit of it.
func (run *trialRun) arrive(ctx context.Context, running *service) error {
	result := run.result
	result.Phase = "arrival"
	changed := run.changed()
	updates := running.lastIDs(run.names)
	// Write every file to the staging folder first, so that publishing is
	// one rename per folder and nothing reads a half-written file.
	staged := make([]string, len(changed))
	for index, name := range changed {
		staged[index] = filepath.Join(run.staging, name+".json")
		if err := os.WriteFile(staged[index], []byte(`{"id": 2}`+"\n"), 0o644); err != nil {
			return err
		}
		if run.trial.Layout == "shared" {
			break
		}
	}
	calls0 := run.tally.snapshot()
	published := time.Now()
	if run.trial.Layout == "shared" {
		if err := os.Rename(staged[0], filepath.Join(run.landing, "new.json")); err != nil {
			return err
		}
	} else {
		for index, name := range changed {
			if err := os.Rename(staged[index], filepath.Join(run.folder(name), "new.json")); err != nil {
				return err
			}
		}
	}
	// A pipeline gets ten intervals to see and commit the file.
	finished, failed, unfinished, err := running.waitCommits(ctx, changed, updates, published, 10*run.trial.Interval)
	result.ArrivalWallMS = time.Since(published).Milliseconds()
	result.ArrivalCalls = run.tally.snapshot().minus(calls0)
	result.Problems = append(result.Problems, running.failureLines(5)...)
	latency := summarize(finished, failed, unfinished)
	result.Arrival = &latency
	if err != nil {
		return err
	}
	if run.trial.Layout != "shared" {
		for name, last := range running.lastIDs(run.names) {
			if last != updates[name] && !slices.Contains(changed, name) {
				result.SpuriousUpdates++
			}
		}
	}
	if failed+unfinished > 0 {
		return fmt.Errorf("%d pipelines failed and %d did not commit the new file in time", failed, unfinished)
	}
	return nil
}

// restart stops the service, starts a new one on the same folders, and
// checks that it is ready without writing anything, and that one more
// interval changes nothing.
func (run *trialRun) restart(ctx context.Context, running *service, before []destination) error {
	result := run.result
	result.Phase = "restart"
	running.stop()
	var registerMS int64
	again, err := run.start(ctx, &registerMS, &result.RestartReadyMS)
	if err != nil {
		return err
	}
	defer again.stop()
	result.Phase = "restart idle"
	if err := sleep(ctx, 2*run.trial.Interval+run.trial.Interval/2); err != nil {
		return err
	}
	after, err := run.readOutputs(ctx)
	if err != nil {
		return err
	}
	problems, wrong := checkOutputs(after, run.wantAfter, 5)
	result.RestartWrong = wrong
	if wrong > 0 {
		result.Problems = append(result.Problems, joinProblems("after restart", problems, wrong))
	}
	problems, moved := checkVersions(before, after, 5)
	result.RestartMoved = moved
	if moved > 0 {
		result.Problems = append(result.Problems, joinProblems("restart versions", problems, moved))
	}
	if wrong+moved > 0 {
		return fmt.Errorf("after the restart %d outputs are wrong and %d versions moved", wrong, moved)
	}
	result.Phase = "done"
	return nil
}

// readOutputs reads every output table. It opens buckets without the
// counting opener, so verification never shows up in the counts.
func (run *trialRun) readOutputs(ctx context.Context) ([]destination, error) {
	ctx = storage.WithOpener(ctx, nil)
	found := make([]destination, 0, len(run.names))
	for _, name := range run.names {
		snapshot, err := table.Read(ctx, filepath.Join(run.lake, name, "out"))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		dest := destination{pipeline: name, version: snapshot.Version, ids: map[int64]int64{}}
		if snapshot.Schema != nil {
			column, present := snapshot.Schema.Index("id")
			if !present {
				return nil, fmt.Errorf("%s: the output has no id column", name)
			}
			for record, weight := range snapshot.Rows.Rows() {
				value := record.Get(column)
				switch {
				case value.IsNull():
					return nil, fmt.Errorf("%s: a row has no id", name)
				case value.Kind() == row.KindInt:
					dest.ids[value.Int()] += weight
				default:
					dest.ids[int64(value.Float())] += weight
				}
			}
		}
		found = append(found, dest)
	}
	return found, nil
}

func sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}
