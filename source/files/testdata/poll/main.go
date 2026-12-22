// Command poll prints rows for bench/ab.py. Wall and CPU are totals.
// The last two numbers are allocated objects and bytes per operation.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/uhstray-io/stream/bench"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func report(name string, took bench.Measure, count int) {
	fmt.Printf("| %s | %d | %dns | - | %dns | %d | %d | - | - |\n",
		name, count, took.Wall, took.CPU, took.AllocObjects/uint64(count), took.AllocBytes/uint64(count))
}

func main() {
	period := flag.Bool("period", false, "1,000 files and 100 ms idle after each commit")
	flag.Parse()
	ctx := context.Background()
	root, err := os.MkdirTemp("", "file-poll-")
	check(err)
	defer os.RemoveAll(root)
	size, updates := bench.Full, 25
	if *period {
		size.Files, updates = 1000, 12
	} else {
		idle(ctx, root, 100)
		idle(ctx, root, 1000)
	}
	lake, err := bench.NewLake(filepath.Join(root, "full"), size)
	check(err)
	target, err := lake.NewTarget("warm")
	check(err)
	check(bench.RunOnce(ctx, lake.GoPipeline(target, bench.FullDef), target))
	running, err := bench.StartWarm(ctx, lake.GoPipeline(target, bench.FullDef), target, 5*time.Millisecond)
	check(err)
	var total, commit bench.Measure
	for range updates {
		publish, err := lake.PrepareViews(10000, false)
		check(err)
		epochs := running.Epochs()
		measured, err := bench.Run(func() error {
			cpu, started := bench.CPUTime(), time.Now()
			check(publish())
			check(running.WaitEpoch(epochs, time.Minute))
			if *period {
				commit.CPU += bench.CPUTime() - cpu
				commit.Wall += time.Since(started)
				time.Sleep(100 * time.Millisecond)
			}
			return nil
		})
		check(err)
		if running.Epochs() != epochs+1 {
			panic("extra epoch")
		}
		total = total.Add(measured)
	}
	check(running.Stop())
	if *period {
		report("warm (time only)", commit, updates)
		report("period", total, updates)
	} else {
		report("warm", total, updates)
		sourceUpdates(ctx, lake, updates)
	}
	fmt.Println("- [x] done")
}

func idle(ctx context.Context, root string, count int) {
	dir := filepath.Join(root, fmt.Sprint(count))
	check(os.MkdirAll(dir, 0755))
	for index := range count {
		check(os.WriteFile(filepath.Join(dir, fmt.Sprintf("%05d.json", index)), []byte("{\"id\":1}\n"), 0644))
	}
	src := files.Rows("landing", dir, files.JSON)
	src.UseCheckpointArea(storage.NewMem())
	offset, err := src.Latest(ctx, nil)
	check(err)
	_, err = src.Latest(ctx, offset)
	check(err)
	const polls = 60
	took, err := bench.Run(func() error {
		for range polls {
			next, err := src.Latest(ctx, offset)
			check(err)
			if !bytes.Equal(offset, next) {
				panic("offset moved")
			}
		}
		return nil
	})
	check(err)
	report(fmt.Sprint("idle-", count), took, polls)
}

func sourceUpdates(ctx context.Context, lake *bench.Lake, updates int) {
	src := files.Rows("views", lake.Views, files.JSON)
	src.UseCheckpointArea(storage.NewMem())
	var offset []byte
	for {
		next, err := src.Latest(ctx, offset)
		check(err)
		if bytes.Equal(next, offset) {
			break
		}
		_, err = src.Read(ctx, offset, next)
		check(err)
		offset = next
	}
	var total bench.Measure
	for range updates {
		publish, err := lake.PrepareViews(10000, false)
		check(err)
		took, err := bench.Run(func() error {
			check(publish())
			next, err := src.Latest(ctx, offset)
			check(err)
			_, err = src.ReadsInPieces(ctx, offset, next)
			check(err)
			batch, err := src.Read(ctx, offset, next)
			check(err)
			if len(batch.Rows) != 10000 {
				panic("wrong row count")
			}
			_, err = src.SchemaChanges(ctx, offset, next)
			check(err)
			_, err = src.Inputs(ctx, offset, next)
			check(err)
			offset = next
			idleOffset, err := src.Latest(ctx, offset)
			check(err)
			if !bytes.Equal(idleOffset, offset) {
				panic("duplicate input")
			}
			return nil
		})
		check(err)
		total = total.Add(took)
	}
	report("source", total, updates)
}
