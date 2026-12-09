package bench

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// A saved record loads back the same, with one sample per run of each
// step, and keeps the error of a check that failed in any run.
func TestRecordRoundTrip(t *testing.T) {
	run := func(wall time.Duration, check error) *Report {
		return &Report{Size: Small,
			Results: []Result{{Key: "load", Step: "initial load", Rows: 10, M: Measure{Wall: wall, PeakHeap: 7}}},
			Checks:  []Check{{Name: "gold equals the generator", Err: check}}}
	}
	rec, err := NewRecord([]*Report{run(3*time.Millisecond, nil), run(5*time.Millisecond, errors.New("row 4 differs"))}, "join")
	if err != nil {
		t.Fatal(err)
	}
	if got := len(rec.Steps[0].Samples); got != 2 {
		t.Fatalf("%d samples, want one per run", got)
	}
	if !rec.Failed() || rec.Checks[0].Error != "row 4 differs" {
		t.Fatalf("checks %+v, want the failure of run 2", rec.Checks)
	}
	path, err := rec.Save(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(path, "-small-join.json") {
		t.Errorf("saved as %s", filepath.Base(path))
	}
	back, err := LoadRecord(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(back, rec) {
		t.Fatalf("loaded %+v\nsaved %+v", back, rec)
	}
}

// A record of a newer schema is refused, not misread.
func TestRecordNewerSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "r.json")
	if err := os.WriteFile(path, []byte(`{"schema": 99}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadRecord(path); err == nil || !strings.Contains(err.Error(), "schema 99") {
		t.Fatalf("got %v, want a schema error", err)
	}
}
