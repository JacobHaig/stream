package shapes_test

import (
	"runtime"
	"testing"

	"github.com/uhstray-io/stream/bench/shapes"
)

func smallOptions(shape shapes.Shape, dir string) shapes.Options {
	return shapes.Options{Shape: shape, Seed: 1, Width: shapes.DefaultWidth, Format: shapes.JSONLines,
		Store: shapes.Memory, Source: shapes.Generated, Dir: dir}
}

// A tiny matrix runs end to end: every shape ingests the same rows, in
// the epochs it asked for, and nothing is written to disk.
func TestMatrixRunsEndToEnd(t *testing.T) {
	const rows = 120
	dir := t.TempDir()
	all := shapes.Matrix(rows)
	if len(all) < 3 {
		t.Fatalf("a matrix over %d rows has only %d shapes", rows, len(all))
	}
	for _, shape := range all {
		if shape.TotalRows() != rows {
			t.Fatalf("shape %q delivers %d rows, want %d", shape.Name, shape.TotalRows(), rows)
		}
		res, err := shapes.Run(t.Context(), smallOptions(shape, dir))
		if err != nil {
			t.Fatalf("shape %q: %v", shape.Name, err)
		}
		if res.Rows != rows {
			t.Errorf("shape %q took in %d rows, want %d", shape.Name, res.Rows, rows)
		}
		if res.Epochs != shape.Epochs {
			t.Errorf("shape %q ran %d epochs, want %d", shape.Name, res.Epochs, shape.Epochs)
		}
		if res.Inside.Fetched < int64(shape.Files) {
			t.Errorf("shape %q fetched %d files, want at least %d", shape.Name, res.Inside.Fetched, shape.Files)
		}
		if res.PeakDisk != 0 {
			t.Errorf("shape %q wrote %d bytes to disk with the memory store", shape.Name, res.PeakDisk)
		}
		if res.PeakLake <= 0 {
			t.Errorf("shape %q left nothing in the lake", shape.Name)
		}
	}
}

// The table a shape builds is the same whatever the number of cores: the
// files of an epoch are read in parallel, but their rows are taken in
// file order (AGENTS rule 10).
func TestResultDoesNotDependOnCores(t *testing.T) {
	shape := shapes.Shape{Name: "cores", Files: 24, RowsPerFile: 5, Epochs: 3}
	was := runtime.GOMAXPROCS(1)
	one, err := shapes.Run(t.Context(), smallOptions(shape, t.TempDir()))
	runtime.GOMAXPROCS(was)
	if err != nil {
		t.Fatal(err)
	}
	many, err := shapes.Run(t.Context(), smallOptions(shape, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if one.Checksum != many.Checksum || one.Rows != many.Rows {
		t.Errorf("GOMAXPROCS 1 gave %d rows, checksum %016x; GOMAXPROCS %d gave %d rows, checksum %016x",
			one.Rows, one.Checksum, was, many.Rows, many.Checksum)
	}
	if one.Checksum == 0 {
		t.Error("the checksum is zero: nothing was read back")
	}
}

// A shape with more epochs than the cap is sampled, and its totals are
// marked as extrapolated rather than passed off as measured.
func TestExtrapolatesLongShapes(t *testing.T) {
	options := smallOptions(shapes.Shape{Name: "sample", Files: 40, RowsPerFile: 1, Epochs: 40}, t.TempDir())
	options.MaxEpochs = 8
	res, err := shapes.Run(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Extrapolated || res.SampleEpochs != 8 {
		t.Fatalf("ran %d of %d epochs, extrapolated %v", res.SampleEpochs, res.Epochs, res.Extrapolated)
	}
	if res.Epochs != 40 || res.Rows < 30 {
		t.Errorf("scaled up to %d epochs and %d rows, want 40 and about 40", res.Epochs, res.Rows)
	}
}

// The disk store writes the lake to the run folder; the generated source
// still writes nothing of its own.
func TestDiskStoreWritesOnlyTheLake(t *testing.T) {
	dir := t.TempDir()
	options := smallOptions(shapes.Shape{Name: "disk", Files: 4, RowsPerFile: 10, Epochs: 2}, dir)
	options.Store = shapes.Disk
	res, err := shapes.Run(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 40 {
		t.Errorf("took in %d rows, want 40", res.Rows)
	}
	if res.PeakDisk <= 0 || res.PeakDisk != res.PeakLake {
		t.Errorf("peak disk %d, peak lake %d; with a disk store and a generated source they are the same",
			res.PeakDisk, res.PeakLake)
	}
}

// The written source puts the same files in a folder first, and reading
// them gives the same rows as reading them generated.
func TestWrittenSourceGivesTheSameRows(t *testing.T) {
	shape := shapes.Shape{Name: "written", Files: 5, RowsPerFile: 7, Epochs: 2}
	gotGen, err := shapes.Run(t.Context(), smallOptions(shape, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	options := smallOptions(shape, t.TempDir())
	options.Source = shapes.Written
	gotDisk, err := shapes.Run(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	if gotGen.Rows != gotDisk.Rows || gotGen.Rows != 35 {
		t.Errorf("generated took in %d rows, written %d; want 35 each", gotGen.Rows, gotDisk.Rows)
	}
	// The generated source touches no disk at all; the written one puts
	// every row in the landing folder.
	if gotGen.PeakDisk != 0 {
		t.Errorf("the generated source wrote %d bytes to disk", gotGen.PeakDisk)
	}
	if want := int64(shape.TotalRows() * shapes.DefaultWidth); gotDisk.PeakDisk < want {
		t.Errorf("the landing folder holds %d bytes, want at least %d", gotDisk.PeakDisk, want)
	}
}
