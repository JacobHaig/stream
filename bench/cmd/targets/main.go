// Command targets runs the steps behind the speed and memory targets of the
// roadmap, each in a process of its own.
//
//	go build -o /tmp/targets ./bench/cmd/targets
//	/tmp/targets -do make -dir /tmp/lake
//	/usr/bin/time -l /tmp/targets -do load -dir /tmp/lake
//	/tmp/targets -do sum -dir /tmp/lake
//	/tmp/targets -do cold -dir /tmp/lake
//	/usr/bin/time -l /tmp/targets -do warm -dir /tmp/lake
//	/tmp/targets -do schema -dir /tmp/lake
//	/usr/bin/time -l /tmp/targets -do recompute -dir /tmp/lake
//	/tmp/targets -do sum -edited -dir /tmp/lake
//	/usr/bin/time -l /tmp/targets -do cdc -dir /tmp/lake
//	/tmp/targets -do sumcdc -dir /tmp/lake
//
// The report (bench/cmd/report) runs every step in one process, so the
// resident set of that process belongs to its largest step, and the peak
// heap of a step counts what the suite still holds. Here the resident set
// that time reports (time -v on Linux) is that of one step, and "cdc" holds
// none of the events it wrote.
//
// The steps and their order are those of the report, without the one-row
// updates, so "recompute" reads the same number of page views. A measured
// step prints one line of JSON. "sum" and "sumcdc" check the tables against
// the generator and print the rows and a checksum of each one: two runs are
// only worth comparing when those are equal.
//
// The command uses only what package bench exported before and after the
// table reader changed, so it also builds in an older tree when its folder
// is copied there. bench/targets.py drives two such builds.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/bench"
	"github.com/uhstray-io/stream/bench/gen"
	"github.com/uhstray-io/stream/storage"
)

// workload is what the flags ask for.
type workload struct {
	dir    string
	size   bench.Size
	edited bool
}

// sample is what a measured step prints.
type sample struct {
	Step      string             `json:"step"`
	Rows      int                `json:"rows"`
	WallMS    []float64          `json:"wall_ms"` // one for each update, or one
	CPUMS     []float64          `json:"cpu_ms"`
	PeakHeap  float64            `json:"peak_heap_mib"`
	Allocated float64            `json:"allocated_mib"`
	GCs       uint64             `json:"gcs"`
	StagesMS  map[string]float64 `json:"stages_ms"` // of the last epoch
	// Writes and FullSyncs count the storage calls of the measured part,
	// for each update.
	Writes    int64 `json:"writes"`
	FullSyncs int64 `json:"full_syncs"`
}

func main() {
	var work workload
	step := flag.String("do", "", "make, load, cold, warm, schema, recompute, cdc, sum or sumcdc")
	flag.StringVar(&work.dir, "dir", "", "the folder of the input files and the runs")
	sizeName := flag.String("size", "full", "small or full, the same for every step of one folder")
	flag.BoolVar(&work.edited, "edited", false, "for sum: the silver filter has been edited")
	flag.Parse()
	work.size = bench.Full
	if *sizeName == "small" {
		work.size = bench.Small
	}
	steps := map[string]func(context.Context) error{
		"make": work.make, "load": work.load, "cold": work.cold, "warm": work.warm, "schema": work.schema,
		"recompute": work.recompute, "cdc": work.cdc, "sum": work.sum, "sumcdc": work.sumCDC,
	}
	chosen, known := steps[*step]
	if !known || work.dir == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := chosen(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "targets: %s: %v\n", *step, err)
		os.Exit(1)
	}
}

func (work workload) cdcDir() string { return filepath.Join(work.dir, "landing", "cdc_users") }

func (work workload) target(name string) bench.Target {
	root := filepath.Join(work.dir, "runs", name)
	return bench.Target{Storage: filepath.Join(root, "tables"), Checkpoints: filepath.Join(root, "ckpt")}
}

func (work workload) nextRowFile() string { return filepath.Join(work.dir, "next-row") }

// lake describes the files that "make" and the updates wrote so far.
func (work workload) lake() (*bench.Lake, error) {
	text, err := os.ReadFile(work.nextRowFile())
	if err != nil {
		return nil, err
	}
	next, err := strconv.Atoi(strings.TrimSpace(string(text)))
	if err != nil {
		return nil, err
	}
	return &bench.Lake{Root: work.dir, Views: filepath.Join(work.dir, "landing", "page_views"), UserDir: filepath.Join(work.dir, "landing", "users"),
		ViewGen: gen.DefaultPageViews(work.size.Users), UserGen: gen.DefaultUsers(work.size.Users), Campaign: map[int]bool{}, NextRow: next}, nil
}

func (work workload) keepNextRow(lake *bench.Lake) error {
	return os.WriteFile(work.nextRowFile(), []byte(strconv.Itoa(lake.NextRow)), 0o644)
}

// make writes the input into a folder that is new or empty, so that it never
// replaces what someone else keeps there.
func (work workload) make(context.Context) error {
	if found, err := os.ReadDir(work.dir); err == nil && len(found) > 0 {
		return fmt.Errorf("%s is not empty", work.dir)
	}
	lake, err := bench.NewLake(work.dir, work.size)
	if err != nil {
		return err
	}
	if _, err := gen.DefaultUsers(work.size.CDCUsers).WriteFiles(work.cdcDir()); err != nil {
		return err
	}
	for _, name := range []string{"medallion", "cdc"} {
		if _, err := lake.NewTarget(name); err != nil {
			return err
		}
	}
	return work.keepNextRow(lake)
}

// once measures one run of the medallion with a new engine.
func (work workload) once(ctx context.Context, step string, lake *bench.Lake, def bench.Def, rows int) error {
	target := work.target("medallion")
	before := storage.LocalSyncStats()
	took, err := bench.Run(func() error { return bench.RunOnce(ctx, lake.GoPipeline(target, def), target) })
	if err != nil {
		return err
	}
	return report(ctx, step, rows, []bench.Measure{took}, storage.LocalSyncStats().Sub(before), target, bench.PipelineName)
}

func (work workload) load(ctx context.Context) error {
	lake, err := work.lake()
	if err != nil {
		return err
	}
	return work.once(ctx, "load", lake, bench.FullDef, lake.NextRow)
}

// cold adds files one at a time, each with a new engine.
func (work workload) cold(ctx context.Context) error {
	lake, err := work.lake()
	if err != nil {
		return err
	}
	target := work.target("medallion")
	for range work.size.Updates {
		if err := lake.AddViews(work.size.UpdateRows, false); err != nil {
			return err
		}
		if err := bench.RunOnce(ctx, lake.GoPipeline(target, bench.FullDef), target); err != nil {
			return err
		}
	}
	return work.keepNextRow(lake)
}

// warm adds files one at a time to a running engine, and measures from the
// moment a file appears until its epoch is committed.
func (work workload) warm(ctx context.Context) error {
	lake, err := work.lake()
	if err != nil {
		return err
	}
	target := work.target("medallion")
	running, err := bench.StartWarm(ctx, lake.GoPipeline(target, bench.FullDef), target, 5*time.Millisecond)
	if err != nil {
		return err
	}
	var all []bench.Measure
	var syncs storage.SyncStats
	for range work.size.Updates {
		publish, err := lake.PrepareViews(work.size.UpdateRows, false)
		if err != nil {
			running.Stop()
			return err
		}
		epochs, before := running.Epochs(), storage.LocalSyncStats()
		took, err := bench.Run(func() error {
			if err := publish(); err != nil {
				return err
			}
			return running.WaitEpoch(epochs, time.Minute)
		})
		if err != nil {
			running.Stop()
			return err
		}
		syncs = syncs.Add(storage.LocalSyncStats().Sub(before))
		all = append(all, took)
	}
	if err := running.Stop(); err != nil {
		return err
	}
	if err := work.keepNextRow(lake); err != nil {
		return err
	}
	return report(ctx, "warm", work.size.UpdateRows, all, syncs, target, bench.PipelineName)
}

// schema adds one file whose rows have a new field.
func (work workload) schema(ctx context.Context) error {
	lake, err := work.lake()
	if err != nil {
		return err
	}
	target := work.target("medallion")
	if err := lake.AddViews(work.size.UpdateRows, true); err != nil {
		return err
	}
	if err := bench.RunOnce(ctx, lake.GoPipeline(target, bench.FullDef), target); err != nil {
		return err
	}
	return work.keepNextRow(lake)
}

func (work workload) recompute(ctx context.Context) error {
	lake, err := work.lake()
	if err != nil {
		return err
	}
	return work.once(ctx, "recompute", lake, bench.Def{Stage: bench.StageJoin, SilverWhere: bench.EditedWhere}, lake.NextRow)
}

func (work workload) cdc(ctx context.Context) error {
	target := work.target("cdc")
	before := storage.LocalSyncStats()
	took, err := bench.Run(func() error { return bench.RunOnce(ctx, bench.CDCPipeline(target, work.cdcDir()), target) })
	if err != nil {
		return err
	}
	users := gen.DefaultUsers(work.size.CDCUsers)
	return report(ctx, "cdc", users.Users+users.Updates+users.Users/users.DeleteEvery, []bench.Measure{took}, storage.LocalSyncStats().Sub(before), target, "users_only")
}

func report(ctx context.Context, step string, rows int, all []bench.Measure, syncs storage.SyncStats, target bench.Target, pipeline string) error {
	count := int64(len(all))
	out := sample{Step: step, Rows: rows, StagesMS: map[string]float64{}, Writes: syncs.Writes / count, FullSyncs: syncs.FullSyncs / count}
	for _, took := range all {
		out.WallMS = append(out.WallMS, float64(took.Wall.Microseconds())/1000)
		out.CPUMS = append(out.CPUMS, float64(took.CPU.Microseconds())/1000)
		out.PeakHeap = max(out.PeakHeap, mib(took.PeakHeap))
		out.Allocated += mib(took.AllocBytes) / float64(count)
		out.GCs += took.GCs
	}
	committed, err := bench.LastCommit(ctx, target, pipeline)
	if err != nil {
		return err
	}
	for _, stage := range committed.Stages {
		out.StagesMS[stage.Name] += float64(stage.DurationUS) / 1000
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}

func mib(bytes uint64) float64 { return float64(bytes) / (1 << 20) }

// sum checks the medallion against the generator and prints its tables.
func (work workload) sum(ctx context.Context) error {
	lake, err := work.lake()
	if err != nil {
		return err
	}
	lake.Users = lake.UserGen.Events()
	where, target := bench.DefaultWhere, work.target("medallion")
	if work.edited {
		where = bench.EditedWhere
	}
	if err := lake.CheckGold(ctx, target, where); err != nil {
		return err
	}
	return printSums(ctx, target, bench.StageJoin.Tables())
}

// sumCDC does the same for the table of "cdc".
func (work workload) sumCDC(ctx context.Context) error {
	lake := bench.Lake{Users: gen.DefaultUsers(work.size.CDCUsers).Events()}
	target := work.target("cdc")
	if err := lake.CheckUsers(ctx, target.Location(bench.TUsers)); err != nil {
		return err
	}
	return printSums(ctx, target, []string{bench.TUsers})
}

// printSums prints a checksum that does not depend on the order of rows.
func printSums(ctx context.Context, target bench.Target, tables []string) error {
	for _, name := range tables {
		contents, _, err := bench.ReadTable(ctx, target.Location(name))
		if err != nil {
			return err
		}
		var rows int64
		var sum uint64
		for text, weight := range contents {
			hash := fnv.New64a()
			hash.Write([]byte(text))
			rows += weight
			sum += uint64(weight) * hash.Sum64()
		}
		fmt.Printf("%s %d %016x\n", name, rows, sum)
	}
	return nil
}
