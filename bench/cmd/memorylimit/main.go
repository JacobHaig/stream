// Command memorylimit measures what an engine's memory limit does to a
// process that runs several pipelines at once.
//
//	go build -o /tmp/memorylimit ./bench/cmd/memorylimit
//	/tmp/memorylimit -do make -dir /tmp/lake
//	/usr/bin/time -l /tmp/memorylimit -do run -dir /tmp/lake -out plain
//	/usr/bin/time -l /tmp/memorylimit -do run -dir /tmp/lake -out limited -limit 96
//	/tmp/memorylimit -do sum -dir /tmp/lake -out limited
//
// Each step is a process of its own, so that the resident set which time
// reports (time -v on Linux) is that of the run and of nothing else. "make"
// writes one large JSON file for every pipeline, "run" runs all pipelines
// once, and "sum" prints the rows and a checksum of every table: two runs
// are only worth comparing when those are equal.
//
// A pipeline keeps the records, adds them up for every user, and joins them
// to the users' cities unless -join=false says not to. "run" samples the heap a thousand times a second and prints the most
// it saw: objects is everything not yet collected, live what the last
// collection found in use.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strings"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/table"
)

// workload is what the flags ask for.
type workload struct {
	dir, out  string
	pipelines int
	size      int   // MiB of JSON for each pipeline
	limit     int64 // MiB, 0 for none
	bound     int64 // KiB, 0 to let the source decide
	disk      bool
	narrow    bool
	join      bool
}

func main() {
	var work workload
	step := flag.String("do", "run", "make, run or sum")
	flag.StringVar(&work.dir, "dir", "", "the folder of the input files and the runs")
	flag.StringVar(&work.out, "out", "plain", "the name of the run")
	flag.IntVar(&work.pipelines, "pipelines", 4, "how many pipelines run at once")
	flag.IntVar(&work.size, "size", 24, "MiB of JSON for each pipeline, for make")
	flag.BoolVar(&work.join, "join", true, "join the records to the people; without it the state is small and the rows are what counts")
	flag.BoolVar(&work.narrow, "narrow", false, "for make: records of many one-digit numbers, which take more memory as rows than as JSON")
	flag.Int64Var(&work.limit, "limit", 0, "the engine's memory limit in MiB, 0 for none")
	flag.Int64Var(&work.bound, "bound", 0, "files.MemoryBound in KiB, 0 to let the source decide")
	flag.BoolVar(&work.disk, "disk", false, "keep the state of the joins on disk (needs -limit)")
	flag.Parse()
	steps := map[string]func(context.Context) error{"make": work.make, "run": work.run, "sum": work.sum}
	chosen, known := steps[*step]
	if !known || work.dir == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := chosen(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "memorylimit:", err)
		os.Exit(1)
	}
}

func (work workload) landing(index int, kind string) string {
	return filepath.Join(work.dir, "landing", fmt.Sprint(index), kind)
}

func (work workload) storage(index int) string {
	return filepath.Join(work.dir, work.out, fmt.Sprint(index))
}

// make writes the input of every pipeline.
func (work workload) make(context.Context) error {
	for index := range work.pipelines {
		size := work.size << 20
		err := write(filepath.Join(work.landing(index, "records"), "one.json"), func(out *bufio.Writer) {
			for number := 0; size > 0; number++ {
				rest := fmt.Sprintf(`"note":"order %d of pipeline %d, packed and sent"`, number, index)
				if work.narrow {
					digit := number % 10
					rest = fmt.Sprintf(`"a":%d,"b":%d,"c":%d,"d":%d,"e":%d,"f":%d,"g":%d,"h":%d`, digit, digit, digit, digit, digit, digit, digit, digit)
				}
				count, _ := fmt.Fprintf(out, `{"id":%d,"user":"user-%05d","amount":%d,%s}`+"\n", number, number*7919%20_000, number%97, rest)
				size -= count
			}
		})
		if err != nil {
			return err
		}
		err = write(filepath.Join(work.landing(index, "people"), "one.json"), func(out *bufio.Writer) {
			for number := range 20_000 {
				fmt.Fprintf(out, `{"person":"user-%05d","city":"city-%03d"}`+"\n", number, number%200)
			}
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func write(path string, fill func(*bufio.Writer)) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	out := bufio.NewWriter(file)
	fill(out)
	return errors.Join(out.Flush(), file.Close())
}

func (work workload) pipeline(index int) *stream.Pipeline {
	pipeline := stream.NewPipeline(fmt.Sprintf("pipeline%d", index), stream.Storage(work.storage(index)))
	var options []files.Option
	if work.bound > 0 {
		options = append(options, files.MemoryBound(work.bound<<10))
	}
	pipeline.StreamingTable("records", pipeline.FromSource(files.Rows("record_files", work.landing(index, "records"), files.JSON, options...)))
	if work.join {
		pipeline.StreamingTable("people", pipeline.FromSource(files.Rows("people_files", work.landing(index, "people"), files.JSON, options...)))
		joined := pipeline.ReadTable("records").Join(pipeline.ReadTable("people"), "user = person")
		pipeline.StreamingTable("joined", joined.SelectExpr("id", "city", "amount"))
	}
	pipeline.MaterializedView("totals", pipeline.ReadTable("records").GroupBy("user").
		Agg(stream.Sum("amount").As("total"), stream.Count().As("n")))
	return pipeline
}

// run runs every pipeline once and prints what was held.
func (work workload) run(ctx context.Context) error {
	if err := os.RemoveAll(filepath.Join(work.dir, work.out)); err != nil {
		return err
	}
	options := []engine.Option{engine.Checkpoints(filepath.Join(work.dir, work.out, "checkpoints")), engine.Retries(0),
		engine.Logger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))}
	if work.limit > 0 {
		options = append(options, engine.MemoryLimit(work.limit<<20))
	}
	if work.disk {
		options = append(options, engine.StateOnDisk(filepath.Join(work.dir, work.out, "state")))
	}
	running := engine.New(options...)
	for index := range work.pipelines {
		if err := running.Add(work.pipeline(index), engine.Triggered()); err != nil {
			return err
		}
	}
	stop, seen := make(chan struct{}), make(chan heap)
	go watch(running, stop, seen)
	start := time.Now()
	err := running.Run(ctx)
	took := time.Since(start)
	close(stop)
	most := <-seen
	if err != nil {
		return err
	}
	fmt.Printf("%-10s wall %6.2fs  heap objects %7s live %7s  state %7s", work.out, took.Seconds(), mib(most.objects), mib(most.live), mib(uint64(most.state)))
	if usage, limited := running.MemoryUsage(); limited {
		fmt.Printf("  limit %s peak %s, %d waits for %.2fs", mib(uint64(usage.Limit)), mib(uint64(usage.Peak)), usage.Waits, usage.Waited.Seconds())
	}
	fmt.Println()
	return nil
}

// heap is the most that was seen at once.
type heap struct {
	objects, live uint64
	state         int64
}

func watch(running *engine.Engine, stop <-chan struct{}, seen chan<- heap) {
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/heap/live:bytes"}}
	var most heap
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			seen <- most
			return
		case <-ticker.C:
			metrics.Read(samples)
			most.objects = max(most.objects, samples[0].Value.Uint64())
			most.live = max(most.live, samples[1].Value.Uint64())
			if usage, limited := running.MemoryUsage(); limited {
				most.state = max(most.state, usage.State)
			}
		}
	}
}

func mib(bytes uint64) string { return fmt.Sprintf("%.1fM", float64(bytes)/(1<<20)) }

// sum prints what the tables of a run hold.
func (work workload) sum(ctx context.Context) error {
	tables := []string{"records", "totals"}
	if work.join {
		tables = append(tables, "people", "joined")
	}
	for index := range work.pipelines {
		var line strings.Builder
		for _, name := range tables {
			snapshot, err := table.Read(ctx, filepath.Join(work.storage(index), name))
			if err != nil {
				return err
			}
			var rows int64
			var sum uint64
			for _, change := range snapshot.Rows {
				hash := fnv.New64a()
				hash.Write([]byte(change.Row.Encoding()))
				rows += change.Weight
				sum += uint64(change.Weight) * hash.Sum64()
			}
			fmt.Fprintf(&line, "  %s %d %016x", name, rows, sum)
		}
		fmt.Printf("pipeline%d%s\n", index, line.String())
	}
	return nil
}
