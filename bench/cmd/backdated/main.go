// Command backdated measures what it costs when files arrive with an old
// modification time, after a folder of files has already been read.
//
// cp -p, rsync -t, tar -x and a git checkout all keep a file's own
// modification time, so the file lands below the source's read watermark.
// The source answers that with its read set (see source/files): the exact
// keys read at or below the watermark, which it reads only when a
// listing's summary of what lies down there stops agreeing with the
// offset.
//
// This program fills a folder, reads it, moves the watermark over it, and
// then drops back-dated files into it and times the epoch that takes them
// in. It prints what an idle listing costs, what the epoch with the
// arrivals costs, and what the read set holds and takes on disk.
//
//	go run ./bench/cmd/backdated                       # 10000 read, 1000 late
//	go run ./bench/cmd/backdated -files 2000 -late 200
//	go run ./bench/cmd/backdated -dir ./scratch -keep
//
// Every row must come out exactly once, which the program checks: over
// all the epochs it must read each file's row, once.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
)

type order struct {
	Number int    `json:"order_id"`
	Who    string `json:"customer_id"`
	Amount int    `json:"amount"`
}

func main() {
	read := flag.Int("files", 10000, "files to read before the late ones arrive")
	late := flag.Int("late", 1000, "files that then arrive with an old modification time")
	dir := flag.String("dir", "", "run folder (default: a new temporary folder)")
	keep := flag.Bool("keep", false, "keep the run folder")
	flag.Parse()
	if err := run(*read, *late, *dir, *keep); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(read, late int, dir string, keep bool) error {
	if dir == "" {
		made, err := os.MkdirTemp("", "backdated-")
		if err != nil {
			return err
		}
		dir = made
	} else if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if !keep {
		defer os.RemoveAll(dir)
	}
	landing, area := filepath.Join(dir, "landing"), filepath.Join(dir, "readset")
	for _, path := range []string{landing, area} {
		if err := os.MkdirAll(path, 0o755); err != nil {
			return err
		}
	}
	fmt.Printf("folder %s: %d files read, then %d arrive back-dated\n", dir, read, late)

	ctx := context.Background()
	source := files.Source[order]("orders", landing, format.JSONLines[order]())
	keeper, ok := source.(interface{ UseCheckpointArea(storage.Bucket) })
	if !ok {
		return fmt.Errorf("the files source no longer keeps a read set")
	}
	bucket, err := storage.Open(ctx, area)
	if err != nil {
		return err
	}
	keeper.UseCheckpointArea(bucket)

	// The files read first are an hour old, so the watermark can pass
	// them; the one that makes it move is half an hour old; the late ones
	// are two hours old, which is below where the watermark then stands.
	now := time.Now()
	landed := &writer{dir: landing}
	if err := landed.fill("part", read, now.Add(-time.Hour)); err != nil {
		return err
	}
	seen := &tally{}
	offset, err := seen.epoch(ctx, source, nil)
	if err != nil {
		return err
	}
	if err := landed.fill("mover", 1, now.Add(-30*time.Minute)); err != nil {
		return err
	}
	if offset, err = seen.epoch(ctx, source, offset); err != nil {
		return err
	}
	covered, err := decode(offset)
	if err != nil {
		return err
	}
	if covered.Below.Count != int64(read) {
		return fmt.Errorf("the watermark covers %d files, want the %d read first", covered.Below.Count, read)
	}

	// An idle listing, which is what a trigger tick costs while the
	// summary agrees with the offset: the read set is not touched.
	idle := time.Now()
	if same, err := source.Latest(ctx, offset); err != nil {
		return err
	} else if string(same) != string(offset) {
		return fmt.Errorf("a folder that did not change reports new input")
	}
	fmt.Printf("idle listing of %d files: %v\n", read+1, time.Since(idle).Round(time.Microsecond))

	if err := landed.fill("late", late, now.Add(-2*time.Hour)); err != nil {
		return err
	}
	started := time.Now()
	after, err := seen.epoch(ctx, source, offset)
	if err != nil {
		return err
	}
	took := time.Since(started)
	fmt.Printf("epoch that read %d back-dated files: %v (%v a file)\n",
		late, took.Round(time.Microsecond), (took / time.Duration(max(late, 1))).Round(time.Nanosecond))

	if again, err := source.Latest(ctx, after); err != nil {
		return err
	} else if string(again) != string(after) {
		return fmt.Errorf("the epoch after the arrivals found more work")
	}
	if err := seen.exactlyOnce(landed.written); err != nil {
		return err
	}
	state, err := decode(after)
	if err != nil {
		return err
	}
	bytes, count, err := areaSize(area)
	if err != nil {
		return err
	}
	fmt.Printf("every one of the %d rows read exactly once\n", landed.written)
	fmt.Printf("offset %d bytes naming %d segments; read set %d keys in %d files, %d bytes on disk\n",
		len(after), len(state.Segments), state.keys(), count, bytes)
	return nil
}

// offsetShape is the part of a files offset this program reports. The
// offset is the source's own JSON, read here as data rather than through
// a type the source package would have to export.
type offsetShape struct {
	Below struct {
		Count int64 `json:"count"`
	} `json:"below"`
	Segments []struct {
		Keys int64 `json:"keys"`
	} `json:"segments"`
}

func (shape offsetShape) keys() int64 {
	var total int64
	for _, segment := range shape.Segments {
		total += segment.Keys
	}
	return total
}

func decode(offset typed.Offset) (offsetShape, error) {
	var shape offsetShape
	if err := json.Unmarshal(offset, &shape); err != nil {
		return offsetShape{}, fmt.Errorf("read the offset: %w", err)
	}
	return shape, nil
}

// tally runs epochs and collects the order number of every row they read.
type tally struct{ numbers []int }

func (seen *tally) epoch(ctx context.Context, source typed.Source[order], from typed.Offset) (typed.Offset, error) {
	upto, err := source.Latest(ctx, from)
	if err != nil {
		return nil, err
	}
	if string(upto) == string(from) {
		return upto, nil
	}
	batch, err := source.Read(ctx, from, upto)
	if err != nil {
		return nil, err
	}
	for _, change := range batch {
		for range change.Weight {
			seen.numbers = append(seen.numbers, change.Row.Number)
		}
	}
	return upto, nil
}

// exactlyOnce fails unless the epochs read the row of each of the written
// files once: order numbers 0 to written-1, each once.
func (seen *tally) exactlyOnce(written int) error {
	slices.Sort(seen.numbers)
	if len(seen.numbers) != written {
		return fmt.Errorf("the epochs read %d rows, want %d", len(seen.numbers), written)
	}
	for i, number := range seen.numbers {
		if number != i {
			return fmt.Errorf("row %d of the run is %d: a file was read twice or not at all", i, number)
		}
	}
	return nil
}

// writer fills the landing folder. Each file holds one row whose order
// number is its position in the whole run, so the run can check what was
// read.
type writer struct {
	dir     string
	written int
}

func (into *writer) fill(prefix string, count int, when time.Time) error {
	for i := range count {
		number := into.written
		into.written++
		line := fmt.Sprintf("{\"order_id\":%d,\"customer_id\":\"c%d\",\"amount\":%d}\n", number, number%100, number%997)
		name := filepath.Join(into.dir, fmt.Sprintf("%s-%06d.jsonl", prefix, i))
		if err := os.WriteFile(name, []byte(line), 0o644); err != nil {
			return err
		}
		if err := os.Chtimes(name, when, when); err != nil {
			return err
		}
	}
	return nil
}

// areaSize returns the bytes and the number of files the read set takes.
func areaSize(dir string) (bytes int64, count int, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, 0, err
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			return 0, 0, err
		}
		bytes += info.Size()
		count++
	}
	return bytes, count, nil
}
