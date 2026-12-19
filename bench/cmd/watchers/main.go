// Command watchers runs many real pipelines that watch folders, in one
// service, and measures what they cost while idle and how fast they commit
// a new file. It is experiments 01 and 02 of
// plans/development/2026-12-18-extreme-benchmarks.md.
//
//	# 01: every pipeline watches one shared folder, then one file lands
//	go run ./bench/cmd/watchers -layout shared -sizes 10,100,1000
//	# 01 control and 02: one folder each; only 100 of them change
//	go run ./bench/cmd/watchers -layout separate -changed 100 -sizes 1000,10000
//	# a quick look, not a measurement
//	go run ./bench/cmd/watchers -sizes 10 -interval 1s -idle-intervals 3
//
// Each size runs in its own child process, so its memory, CPU and
// goroutines are its own. A size has three phases:
//
//  1. Startup: add the pipelines (each with its own output, checkpoint and
//     a seed file holding id 1), run the service until it is ready, and
//     wait until every pipeline committed the seed row.
//  2. Idle: after two unchanged checks, leave the service alone for
//     -idle-intervals trigger intervals. Measure process CPU, checks done,
//     garbage collection, memory, the oldest last check, and every bucket
//     call by area (landing, lake, checkpoints). Nothing may commit.
//  3. Arrival: atomically publish a file holding id 2 (one rename per
//     folder) and time each pipeline from the rename to the end of the
//     update that committed it. Pipelines that fail or do not finish in
//     ten intervals count in the denominator. Then read every output: each
//     changed pipeline holds ids 1 and 2 once, every other one only id 1.
//
// With -restart, the service is then stopped and started again on the
// same folders; after two more intervals every output must hold the same
// ids at the same version.
//
// Generating input and reading outputs happen outside the timed windows,
// and the outputs are read through a bucket opener that is not counted.
//
// The ramp stops at the first size that fails, times out, passes
// -max-resident, or would leave less than -reserve free on the scratch
// disk. The disk budget for a size is the space and file count the
// previous size used per pipeline, times the new size, times two. The
// scratch folder of each size is removed when it ends, even when it fails
// or is interrupted, unless -keep is given.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
)

const resultPrefix = "RESULT "

// The budget guesses for the first size, before any size has measured
// what a pipeline really uses.
const (
	firstBytesPerPipeline = 256 << 10
	firstFilesPerPipeline = 64
)

func main() {
	child := flag.String("child", "", "internal: run one trial, given as JSON, and print its result")
	sizes := flag.String("sizes", "10,100,1000", "pipeline counts to ramp through, smallest first")
	layout := flag.String("layout", "shared", "shared: all pipelines watch one folder; separate: one folder each")
	changed := flag.Int("changed", 0, "separate layout: how many folders get the new file (0: all)")
	interval := flag.Duration("interval", 10*time.Second, "the trigger interval of every pipeline")
	idleIntervals := flag.Int("idle-intervals", 30, "how many intervals the idle window lasts")
	restart := flag.Bool("restart", true, "restart the service after the arrival and check the outputs again")
	maxResident := flag.String("max-resident", "8GiB", "stop a size whose resident set passes this (0: no limit)")
	reserve := flag.String("reserve", "20GiB", "free space to leave on the scratch disk")
	timeout := flag.Duration("timeout", 30*time.Minute, "stop a size that runs longer than this")
	scratch := flag.String("scratch", "", "folder for the scratch data of each size (default: the system temp folder)")
	out := flag.String("out", "", "folder to save results.jsonl and meta.json in, such as bench/results/2026-12-18-01")
	keep := flag.Bool("keep", false, "keep each size's scratch folder")
	profile := flag.String("profile", "", "write CPU, lock and blocking profiles of each size's first commits under this folder")
	maxChecks := flag.Int("max-checks", 0, "limit how many source checks run at once (0: the service default, no limit)")
	maxUpdates := flag.Int("max-updates", 0, "limit how many updates run at once (0: the service default, no limit)")
	flag.Parse()

	if *child != "" {
		os.Exit(runChild(*child))
	}
	settings := settings{layout: *layout, changed: *changed, interval: *interval, idleIntervals: *idleIntervals,
		restart: *restart, timeout: *timeout, scratch: *scratch, out: *out, keep: *keep, maxUpdates: *maxUpdates, maxChecks: *maxChecks, profile: *profile}
	var err error
	if settings.sizes, err = parseSizes(*sizes); err != nil {
		fail(err)
	}
	if settings.maxResident, err = parseBytes(*maxResident); err != nil {
		fail(fmt.Errorf("-max-resident: %w", err))
	}
	if settings.reserve, err = parseBytes(*reserve); err != nil {
		fail(fmt.Errorf("-reserve: %w", err))
	}
	if settings.layout != "shared" && settings.layout != "separate" {
		fail(fmt.Errorf("-layout must be shared or separate, not %q", settings.layout))
	}
	if settings.interval <= 0 || settings.idleIntervals <= 0 {
		fail(errors.New("-interval and -idle-intervals must be positive"))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := ramp(ctx, settings); err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

type settings struct {
	sizes         []int
	layout        string
	changed       int
	interval      time.Duration
	idleIntervals int
	restart       bool
	maxResident   int64
	reserve       int64
	timeout       time.Duration
	scratch       string
	out           string
	keep          bool
	maxUpdates    int
	maxChecks     int
	profile       string
}

// Record is one line of results.jsonl.
type Record struct {
	Result
	ScratchBytes int64 `json:"scratch_bytes"` // disk the size used, measured at its end
	ScratchFiles int64 `json:"scratch_files"`
	ChildWallMS  int64 `json:"child_wall_ms"`
}

// Meta describes the run, for meta.json.
type Meta struct {
	Command    []string  `json:"command"`
	Started    time.Time `json:"started"`
	Revision   string    `json:"revision"`
	Modified   bool      `json:"modified"`
	GoVersion  string    `json:"go_version"`
	System     string    `json:"os"`
	Arch       string    `json:"arch"`
	CPUs       int       `json:"cpus"`
	GOMAXPROCS int       `json:"gomaxprocs"`
	GOGC       string    `json:"gogc"`
	GOMEMLIMIT string    `json:"gomemlimit"`
	Scratch    string    `json:"scratch"`
	FreeBytes  int64     `json:"scratch_free_bytes"`
	// The largest size that finished, and why the ramp stopped.
	Largest    int    `json:"largest_finished"`
	StoppedBy  string `json:"stopped_by"`
	FinishedAt string `json:"finished"`
}

func ramp(ctx context.Context, settings settings) error {
	scratch := settings.scratch
	if scratch == "" {
		scratch = os.TempDir()
	}
	if err := os.MkdirAll(scratch, 0o755); err != nil {
		return err
	}
	free, known := freeBytes(scratch)
	meta := newMeta(scratch, free)
	var results *os.File
	if settings.out != "" {
		if err := os.MkdirAll(settings.out, 0o755); err != nil {
			return err
		}
		var err error
		if results, err = os.OpenFile(filepath.Join(settings.out, "results.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err != nil {
			return err
		}
		defer results.Close()
		if err := writeMeta(settings.out, meta); err != nil {
			return err
		}
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	bytesPer, filesPer := int64(firstBytesPerPipeline), int64(firstFilesPerPipeline)
	fmt.Printf("layout %s, interval %v, idle %d intervals, max updates %d, max checks %d, %d cpus, GOMAXPROCS %d\n",
		settings.layout, settings.interval, settings.idleIntervals, settings.maxUpdates, settings.maxChecks, runtime.NumCPU(), runtime.GOMAXPROCS(0))
	printHeader()
	for _, size := range settings.sizes {
		if err := ctx.Err(); err != nil {
			meta.StoppedBy = "interrupted"
			break
		}
		budget := 2 * bytesPer * int64(size)
		if free, known = freeBytes(scratch); known && free-budget < settings.reserve {
			meta.StoppedBy = fmt.Sprintf("size %d needs about %d MiB and %d files; only %d MiB is free above the %d MiB reserve",
				size, budget>>20, 2*filesPer*int64(size), max(free-settings.reserve, 0)>>20, settings.reserve>>20)
			break
		}
		record, err := runSize(ctx, executable, scratch, settings, size)
		if err != nil {
			return err
		}
		printRow(record)
		if results != nil {
			line, _ := json.Marshal(record)
			if _, err := results.Write(append(line, '\n')); err != nil {
				return err
			}
		}
		if record.ScratchBytes > 0 {
			bytesPer = max(record.ScratchBytes/int64(size), 1)
			filesPer = max(record.ScratchFiles/int64(size), 1)
		}
		if record.Stopped != "" {
			meta.StoppedBy = fmt.Sprintf("size %d: %s (phase %s)", size, record.Stopped, record.Phase)
			for _, problem := range record.Problems {
				fmt.Println("  ", problem)
			}
			break
		}
		meta.Largest = size
	}
	if meta.StoppedBy == "" {
		meta.StoppedBy = "every size finished"
	}
	meta.FinishedAt = time.Now().UTC().Format(time.RFC3339)
	fmt.Printf("largest size that finished: %d; stopped: %s\n", meta.Largest, meta.StoppedBy)
	if settings.out != "" {
		return writeMeta(settings.out, meta)
	}
	return nil
}

// runSize runs one size in a child process and measures its scratch use.
func runSize(ctx context.Context, executable, scratch string, settings settings, size int) (Record, error) {
	dir, err := os.MkdirTemp(scratch, fmt.Sprintf("watchers-%s-%d-", settings.layout, size))
	if err != nil {
		return Record{}, err
	}
	if !settings.keep {
		defer os.RemoveAll(dir)
	}
	changed := size
	if settings.layout == "separate" && settings.changed > 0 {
		changed = min(settings.changed, size)
	}
	trial := Trial{Pipelines: size, Layout: settings.layout, Changed: changed, Interval: settings.interval,
		IdleIntervals: settings.idleIntervals, Dir: dir, MaxResident: settings.maxResident,
		Timeout: settings.timeout, Restart: settings.restart, MaxUpdates: settings.maxUpdates, MaxChecks: settings.maxChecks}
	if settings.profile != "" {
		trial.Profile = filepath.Join(settings.profile, fmt.Sprintf("%s-%d", settings.layout, size))
	}
	encoded, _ := json.Marshal(trial)
	command := exec.CommandContext(ctx, executable, "-child", string(encoded))
	command.Stderr = os.Stderr
	command.Cancel = func() error { return command.Process.Signal(os.Interrupt) }
	command.WaitDelay = time.Minute
	var stdout bytes.Buffer
	command.Stdout = &stdout
	began := time.Now()
	runErr := command.Run()
	record := Record{ChildWallMS: time.Since(began).Milliseconds()}
	record.ScratchBytes, record.ScratchFiles = usage(dir)
	found := false
	scanner := bufio.NewScanner(&stdout)
	scanner.Buffer(nil, 64<<20)
	for scanner.Scan() {
		if line, prefixed := strings.CutPrefix(scanner.Text(), resultPrefix); prefixed {
			if err := json.Unmarshal([]byte(line), &record.Result); err != nil {
				return Record{}, fmt.Errorf("size %d: bad result: %w", size, err)
			}
			found = true
		}
	}
	if !found {
		record.Trial = trial
		record.Stopped = fmt.Sprintf("the child process gave no result (%v)", runErr)
		if ctx.Err() != nil {
			record.Stopped = "interrupted"
		}
	}
	return record, nil
}

// usage returns the bytes and files under dir.
func usage(dir string) (total, files int64) {
	filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		if info, err := entry.Info(); err == nil {
			total += info.Size()
			files++
		}
		return nil
	})
	return total, files
}

// runChild runs one trial and prints its result. Its exit code is 0 when
// a result was printed, even for a trial that stopped early: the result
// says why.
func runChild(encoded string) int {
	var trial Trial
	if err := json.Unmarshal([]byte(encoded), &trial); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	result := runTrial(ctx, trial)
	line, err := json.Marshal(result)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 2
	}
	fmt.Println(resultPrefix + string(line))
	return 0
}

func newMeta(scratch string, free int64) Meta {
	meta := Meta{Command: os.Args, Started: time.Now().UTC(), GoVersion: runtime.Version(), System: runtime.GOOS,
		Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0),
		GOGC: os.Getenv("GOGC"), GOMEMLIMIT: os.Getenv("GOMEMLIMIT"), Scratch: scratch, FreeBytes: free}
	if info, built := debug.ReadBuildInfo(); built {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				meta.Revision = setting.Value
			case "vcs.modified":
				meta.Modified = setting.Value == "true"
			}
		}
	}
	if meta.Revision == "" {
		if output, err := exec.Command("git", "rev-parse", "HEAD").Output(); err == nil {
			meta.Revision = strings.TrimSpace(string(output))
		}
		if output, err := exec.Command("git", "status", "--porcelain", "--untracked-files=no").Output(); err == nil {
			meta.Modified = len(bytes.TrimSpace(output)) > 0
		}
	}
	return meta
}

func writeMeta(dir string, meta Meta) error {
	encoded, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "meta.json"), append(encoded, '\n'), 0o644)
}

func printHeader() {
	fmt.Printf("%9s %8s %8s %9s | %8s %9s %9s %8s %10s %9s | %8s %8s %8s %6s | %8s %7s %s\n",
		"pipelines", "add ms", "ready ms", "first ms",
		"cpu/wall", "checks", "expected", "cpu/chk", "dir reads", "worst ms",
		"p50 ms", "p99 ms", "last ms", "miss",
		"peak MiB", "threads", "result")
}

func printRow(record Record) {
	idle := record.Idle
	if idle == nil {
		idle = &Idle{}
	}
	arrival := record.Arrival
	if arrival == nil {
		arrival = &Latency{}
	}
	status := "ok"
	if record.Stopped != "" {
		status = "stopped in " + record.Phase + ": " + record.Stopped
	}
	fmt.Printf("%9d %8d %8d %9d | %8.3f %9d %9d %6.0fµs %10d %9d | %8s %8s %8s %6d | %8d %7d %s\n",
		record.Trial.Pipelines, record.RegisterMS, record.ReadyMS, record.FirstCommitMS,
		idle.CPUPerWall, idle.Checks, idle.Expected, idle.CPUPerCheckUS, idle.LandingReads, idle.WorstAgeMS,
		millis(arrival.P50MS), millis(arrival.P99MS), millis(arrival.MaxMS), arrival.Failed+arrival.Unfinished,
		record.PeakResident>>20, record.Threads, status)
}

func millis(value *float64) string {
	if value == nil {
		return "-"
	}
	return strconv.FormatFloat(*value, 'f', 0, 64)
}

func parseSizes(text string) ([]int, error) {
	var sizes []int
	for field := range strings.SplitSeq(text, ",") {
		size, err := strconv.Atoi(strings.TrimSpace(field))
		if err != nil || size <= 0 {
			return nil, fmt.Errorf("bad size %q in -sizes", field)
		}
		if len(sizes) > 0 && size <= sizes[len(sizes)-1] {
			return nil, errors.New("-sizes must grow")
		}
		sizes = append(sizes, size)
	}
	return sizes, nil
}

// parseBytes reads a size such as 512MiB, 8GiB or a plain number of bytes.
func parseBytes(text string) (int64, error) {
	units := []struct {
		suffix string
		scale  int64
	}{{"TiB", 1 << 40}, {"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"B", 1}}
	scale := int64(1)
	for _, unit := range units {
		if number, matched := strings.CutSuffix(text, unit.suffix); matched {
			text, scale = number, unit.scale
			break
		}
	}
	value, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
	if err != nil || value < 0 {
		return 0, fmt.Errorf("bad size %q", text)
	}
	return int64(value * float64(scale)), nil
}
