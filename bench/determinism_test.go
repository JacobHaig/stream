package bench

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// The output of a pipeline does not depend on the number of cores: the
// same input gives byte-identical table data at GOMAXPROCS=1 (every step
// sequential) and at GOMAXPROCS=8 (files decoded in parallel, nodes run at
// the same time, data files encoded in parts). The run includes an epoch
// in which a file in the middle adds a field, so the parallel decode must
// decode later files again, and an epoch of two large files, which are
// decoded in parts; the second adds a field, so its later parts are
// decoded again. (Not parallel: it sets GOMAXPROCS.)
func TestOutputIsTheSameAtAnyGOMAXPROCS(t *testing.T) {
	ctx := t.Context()
	l, err := NewLake(t.TempDir(), Small)
	if err != nil {
		t.Fatal(err)
	}
	procs := []int{1, 8}
	targets := make([]Target, len(procs))
	for i := range procs {
		if targets[i], err = l.NewTarget("procs" + string(rune('a'+i))); err != nil {
			t.Fatal(err)
		}
	}
	runAll := func() {
		t.Helper()
		for i, n := range procs {
			old := runtime.GOMAXPROCS(n)
			err := RunOnce(ctx, l.GoPipeline(targets[i], FullDef), targets[i])
			runtime.GOMAXPROCS(old)
			if err != nil {
				t.Fatalf("GOMAXPROCS=%d: %v", n, err)
			}
		}
	}
	runAll()
	for i := range 6 {
		if err := l.AddViews(300, i == 2); err != nil {
			t.Fatal(err)
		}
	}
	runAll()
	for i := range 2 {
		if err := l.AddViews(6000, i == 1); err != nil {
			t.Fatal(err)
		}
	}
	runAll()

	for _, table := range StageJoin.Tables() {
		want := tableData(t, targets[0].Location(table))
		if len(want) == 0 {
			t.Fatalf("table %s: no data files", table)
		}
		for i := 1; i < len(procs); i++ {
			got := tableData(t, targets[i].Location(table))
			if !slices.EqualFunc(got, want, bytes.Equal) {
				t.Errorf("table %s: data at GOMAXPROCS=%d differs from GOMAXPROCS=%d", table, procs[i], procs[0])
			}
		}
	}
	if err := l.CheckGold(ctx, targets[1], DefaultWhere); err != nil {
		t.Error(err)
	}
}

// tableData returns the contents of a table's data files, in version
// order. Data file names carry a random part after the version, so files
// of the same version are ordered by content.
func tableData(t *testing.T, loc string) [][]byte {
	t.Helper()
	dir := filepath.Join(loc, "data")
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	type file struct {
		version string
		data    []byte
	}
	var files []file
	for _, e := range ents {
		if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		version, _, _ := strings.Cut(e.Name(), "-")
		files = append(files, file{version, b})
	}
	slices.SortFunc(files, func(a, b file) int {
		if c := strings.Compare(a.version, b.version); c != 0 {
			return c
		}
		return bytes.Compare(a.data, b.data)
	})
	out := make([][]byte, len(files))
	for i, f := range files {
		out[i] = f.data
	}
	return out
}
