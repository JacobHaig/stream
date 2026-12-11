// Command mirrordemo is a prototype driver for the table-format decision
// (see plans/development/2026-12-10-table-format.md). It builds a small
// dynamic table with every row kind, a row whose weight is more than one,
// and a row that is retracted, then writes a Delta Lake mirror of its
// contents beside it in both weight modes.
//
// It is not part of the product. Run it, then point an outside engine at
// the directories it prints.
//
//	go run ./internal/proto/cmd/mirrordemo -dir <path>
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/uhstray-io/stream/internal/proto/deltamirror"
	"github.com/uhstray-io/stream/internal/proto/parquet"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

func main() {
	dir := flag.String("dir", "", "where to build the table (default: a temp dir)")
	rows := flag.Int("rows", 0, "extra generated rows, for a size and speed reading")
	gzipPages := flag.Bool("gzip", false, "compress Parquet pages with gzip")
	flag.Parse()

	if *dir == "" {
		tempDir, err := os.MkdirTemp("", "mirrordemo")
		if err != nil {
			log.Fatal(err)
		}
		*dir = tempDir
	}
	if err := run(*dir, *rows, *gzipPages); err != nil {
		log.Fatal(err)
	}
}

func run(dir string, extra int, useGzip bool) error {
	ctx := context.Background()
	tableLoc := filepath.Join(dir, "orders")
	codec := parquet.None
	if useGzip {
		codec = parquet.GZIP
	}

	schema := row.MustSchema(
		row.Column{Name: "id", Kind: row.KindInt, Nullable: false},
		row.Column{Name: "name", Kind: row.KindString, Nullable: true},
		row.Column{Name: "amount", Kind: row.KindFloat, Nullable: true},
		row.Column{Name: "shipped", Kind: row.KindBool, Nullable: true},
		row.Column{Name: "placed_at", Kind: row.KindTimestamp, Nullable: true},
		row.Column{Name: "due_on", Kind: row.KindDate, Nullable: true},
		row.Column{Name: "payload", Kind: row.KindBytes, Nullable: true},
	)

	writer, err := table.OpenWriter(ctx, tableLoc, table.WriterID{Pipeline: "demo", Table: "orders"})
	if err != nil {
		return err
	}

	base := time.Date(2026, 12, 10, 9, 30, 0, 0, time.UTC)
	makeRow := func(orderID int64, name string, amount float64, shipped bool, days int64, payload string) row.Row {
		return row.Make(
			row.Int(orderID),
			row.String(name),
			row.Float(amount),
			row.Bool(shipped),
			row.Timestamp(base.Add(time.Duration(orderID)*time.Hour)),
			row.Date(20433+days),
			row.Bytes([]byte(payload)),
		)
	}

	// Epoch 1: four rows. Row 3 arrives with weight 2, which is the case a
	// row-level format has no way to say.
	first := zset.Batch[row.Row]{
		{Row: makeRow(1, "widget", 19.99, true, 0, "\x00\x01\x02"), Weight: 1},
		{Row: makeRow(2, "gadget", 5.5, false, 1, "ok"), Weight: 1},
		{Row: makeRow(3, "doodad", 0.25, false, 2, ""), Weight: 2},
		{Row: makeRow(4, "retracted", 100, true, 3, "gone"), Weight: 1},
	}
	// A row with NULLs after the second column, which is how the engine
	// stores a row written under a shorter schema.
	first = append(first, zset.Change[row.Row]{Row: row.Make(row.Int(5), row.String("partial")), Weight: 1})
	// Awkward values an outside reader has to survive.
	first = append(first,
		zset.Change[row.Row]{Row: makeRow(6, "unicode ☃ \" \\", math.Inf(1), true, 4, "\xff\xfe"), Weight: 1},
		zset.Change[row.Row]{Row: makeRow(7, "", math.NaN(), false, 5, ""), Weight: 1},
	)
	for i := range extra {
		first = append(first, zset.Change[row.Row]{
			Row:    makeRow(int64(100+i), fmt.Sprintf("row-%d", i), float64(i)/8, i%2 == 0, int64(i%365), "x"),
			Weight: 1,
		})
	}
	if _, _, err := writer.CommitRows(ctx, 1, schema, first); err != nil {
		return err
	}

	// Epoch 2: retract row 4 and change row 2's amount, which is one
	// retraction and one addition, the Z-set way to say an update.
	second := zset.Batch[row.Row]{
		{Row: makeRow(4, "retracted", 100, true, 3, "gone"), Weight: -1},
		{Row: makeRow(2, "gadget", 5.5, false, 1, "ok"), Weight: -1},
		{Row: makeRow(2, "gadget", 6.75, true, 1, "ok"), Weight: 1},
	}
	if _, _, err := writer.CommitRows(ctx, 2, schema, second); err != nil {
		return err
	}

	version, err := table.LatestVersion(ctx, tableLoc)
	if err != nil {
		return err
	}
	fmt.Printf("table      %s (version %d)\n", tableLoc, version)

	modes := []struct {
		name string
		mode deltamirror.Mode
	}{{"weights", deltamirror.Weights}, {"explode", deltamirror.Explode}}
	for _, weightMode := range modes {
		loc := filepath.Join(dir, "mirror-"+weightMode.name)
		start := time.Now()
		stats, err := deltamirror.Mirror(ctx, tableLoc, loc, weightMode.mode, codec)
		if err != nil {
			return err
		}
		fmt.Printf("mirror     %s\n", loc)
		fmt.Printf("  mode %-8s delta version %d of table version %d, %d parquet rows, total weight %d, %d bytes, %v\n",
			weightMode.name, stats.DeltaVersion, stats.TableVersion, stats.Rows, stats.Weight, stats.Bytes, time.Since(start).Round(time.Microsecond))

		// Running it again must do nothing: the Delta txn action already
		// names this table version.
		again, err := deltamirror.Mirror(ctx, tableLoc, loc, weightMode.mode, codec)
		if err != nil {
			return err
		}
		if !again.Skipped {
			return fmt.Errorf("mirror %s was not idempotent: it wrote delta version %d again", weightMode.name, again.DeltaVersion)
		}
		fmt.Printf("  rerun    skipped, already at table version %d\n", again.TableVersion)
	}

	// Epoch 3: a wider schema, which is the only kind of change the table
	// format allows without a full refresh. The mirror should carry it.
	wider, err := row.NewSchema(append(schema.Columns(),
		row.Column{Name: "region", Kind: row.KindString, Nullable: true})...)
	if err != nil {
		return err
	}
	third := zset.Batch[row.Row]{
		{Row: row.Concat(makeRow(8, "late", 3.5, false, 6, "new"), schema.Len(), row.Make(row.String("emea"))), Weight: 1},
	}
	if _, _, err := writer.CommitRows(ctx, 3, wider, third); err != nil {
		return err
	}
	version, err = table.LatestVersion(ctx, tableLoc)
	if err != nil {
		return err
	}
	fmt.Printf("table      grew a column and committed; now version %d\n", version)

	for _, weightMode := range modes {
		loc := filepath.Join(dir, "mirror-"+weightMode.name)
		stats, err := deltamirror.Mirror(ctx, tableLoc, loc, weightMode.mode, codec)
		if err != nil {
			return err
		}
		fmt.Printf("  mode %-8s delta version %d of table version %d, %d parquet rows, total weight %d, %d bytes\n",
			weightMode.name, stats.DeltaVersion, stats.TableVersion, stats.Rows, stats.Weight, stats.Bytes)
	}
	return nil
}
