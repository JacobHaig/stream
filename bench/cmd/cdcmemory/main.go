// Command cdcmemory measures what an AUTO CDC table costs a process in
// memory: to build it, and to open it again and apply a small update.
//
//	go build -o /tmp/cdcmemory ./bench/cmd/cdcmemory
//	/tmp/cdcmemory -do make -dir /tmp/lake -users 100000
//	/usr/bin/time -l /tmp/cdcmemory -do run -dir /tmp/lake -out plain
//	/tmp/cdcmemory -do more -dir /tmp/lake -users 100000
//	/usr/bin/time -l /tmp/cdcmemory -do again -dir /tmp/lake -out plain
//	/tmp/cdcmemory -do sum -dir /tmp/lake -out plain
//
// Each step is a process of its own, so that the resident set which time
// reports (time -v on Linux) is that of one engine and of nothing else.
// "make" writes the events of the report's "AUTO CDC only" step, "run"
// applies them, "more" adds one file of updates to a tenth of the users,
// and "again" opens the same checkpoint with a new engine and applies what
// is new. "sum" prints the rows and a checksum of the table: two runs are
// only worth comparing when those are equal.
//
// "run" and "again" sample the heap a thousand times a second and print the
// most they saw: objects is everything not yet collected, live what the
// last collection found in use. With -profile they write what was
// allocated, for go tool pprof.
package main

import (
	"context"
	"flag"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"time"

	"github.com/uhstray-io/stream/bench"
	"github.com/uhstray-io/stream/bench/gen"
	"github.com/uhstray-io/stream/table"
)

// workload is what the flags ask for.
type workload struct {
	dir, out, profile string
	users             int
}

func main() {
	var work workload
	step := flag.String("do", "run", "make, run, more, again or sum")
	flag.StringVar(&work.dir, "dir", "", "the folder of the input files and the runs")
	flag.StringVar(&work.out, "out", "plain", "the name of the run")
	flag.IntVar(&work.users, "users", 100_000, "how many users, for make and more")
	flag.StringVar(&work.profile, "profile", "", "write an allocation profile to this file")
	flag.Parse()
	steps := map[string]func(context.Context) error{
		"make": work.make, "run": work.run, "more": work.more, "again": work.again, "sum": work.sum,
	}
	chosen, known := steps[*step]
	if !known || work.dir == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := chosen(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "cdcmemory:", err)
		os.Exit(1)
	}
}

func (work workload) landing() string { return filepath.Join(work.dir, "landing") }

func (work workload) target() bench.Target {
	root := filepath.Join(work.dir, work.out)
	return bench.Target{Storage: filepath.Join(root, "tables"), Checkpoints: filepath.Join(root, "checkpoints")}
}

// make writes the first events of every user, and half as many updates.
func (work workload) make(context.Context) error {
	_, err := gen.DefaultUsers(work.users).WriteFiles(work.landing())
	return err
}

// more writes one file of updates. Their sequences are above all that make
// wrote, so each one wins.
func (work workload) more(context.Context) error {
	events := make([]gen.UserEvent, 0, work.users/10)
	for user := 1; user <= work.users; user += 10 {
		events = append(events, gen.UserEvent{ID: int64(user), Op: "upsert", Seq: 1 << 40,
			Name: fmt.Sprintf("renamed%d", user), Country: "SE", Tier: "pro"})
	}
	file, err := os.Create(filepath.Join(work.dir, "more.csv"))
	if err != nil {
		return err
	}
	if err := gen.WriteCSV(file, events); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), filepath.Join(work.landing(), "users-more.csv"))
}

// run builds the table from nothing.
func (work workload) run(ctx context.Context) error {
	if err := os.RemoveAll(filepath.Join(work.dir, work.out)); err != nil {
		return err
	}
	return work.again(ctx)
}

// again runs the pipeline over what it has not read yet.
func (work workload) again(ctx context.Context) error {
	target := work.target()
	stop, seen := make(chan struct{}), make(chan heap)
	go watch(stop, seen)
	start := time.Now()
	err := bench.RunOnce(ctx, bench.CDCPipeline(target, work.landing()), target)
	took := time.Since(start)
	close(stop)
	most := <-seen
	if err != nil {
		return err
	}
	fmt.Printf("%-10s wall %6.2fs  heap objects %7s  live %7s  allocated %8s  state on disk %7s\n", work.out, took.Seconds(),
		mib(most.objects), mib(most.live), mib(most.allocated), mib(uint64(bench.StateBytes(target, "users_only"))))
	return work.writeProfile()
}

func (work workload) writeProfile() error {
	if work.profile == "" {
		return nil
	}
	file, err := os.Create(work.profile)
	if err != nil {
		return err
	}
	runtime.GC()
	if err := pprof.Lookup("allocs").WriteTo(file, 0); err != nil {
		return err
	}
	return file.Close()
}

// heap is the most that was seen at once, and all that was allocated.
type heap struct{ objects, live, allocated uint64 }

func watch(stop <-chan struct{}, seen chan<- heap) {
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/heap/live:bytes"}, {Name: "/gc/heap/allocs:bytes"}}
	var most heap
	look := func() {
		metrics.Read(samples)
		most.objects = max(most.objects, samples[0].Value.Uint64())
		most.live = max(most.live, samples[1].Value.Uint64())
		most.allocated = samples[2].Value.Uint64()
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			look()
			seen <- most
			return
		case <-ticker.C:
			look()
		}
	}
}

func mib(bytes uint64) string { return fmt.Sprintf("%.1fM", float64(bytes)/(1<<20)) }

// sum prints what the table of a run holds.
func (work workload) sum(ctx context.Context) error {
	snapshot, err := table.Read(ctx, work.target().Location(bench.TUsers))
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
	fmt.Printf("%-10s %s %d %016x\n", work.out, bench.TUsers, rows, sum)
	return nil
}
