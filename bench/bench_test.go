package bench

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/bench/gen"
)

// TestSuite runs the whole suite at the small size and fails on any failed
// check. It also prints the report (go test -v).
func TestSuite(t *testing.T) {
	rep, err := Suite(t.Context(), Config{Size: Small, Dir: t.TempDir(), Log: t.Logf})
	if rep != nil {
		var sb strings.Builder
		rep.Markdown(&sb)
		t.Log("\n" + sb.String())
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := rep.Failed(); err != nil {
		t.Fatal(err)
	}
	if len(rep.Results) != len(Steps) || len(rep.Checks) != 8 {
		t.Fatalf("got %d steps and %d checks, want %d steps and 8 checks", len(rep.Results), len(rep.Checks), len(Steps))
	}
	last := rep.Results[len(rep.Results)-1]
	// Small has 20,000 inserts, 10,000 updates and 400 deletes.
	if last.Key != "cdc" || last.Rows != 30_400 || last.M.PeakHeap == 0 {
		t.Fatalf("want CDC with 30,400 events and peak heap, got %+v", last)
	}
	if lastCheck := rep.Checks[len(rep.Checks)-1]; lastCheck.Name != "CDC users table equals the latest event per id" {
		t.Fatalf("missing CDC check, got %q", lastCheck.Name)
	}
}

// The generator is deterministic: the same configuration gives the same
// bytes.
func TestGeneratorIsDeterministic(t *testing.T) {
	c := gen.DefaultPageViews(100)
	var a, b strings.Builder
	if err := c.WriteJSON(&a, 0, 500, true); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteJSON(&b, 0, 500, true); err != nil {
		t.Fatal(err)
	}
	if a.String() != b.String() || strings.Count(a.String(), "\n") != 500 {
		t.Fatal("page views differ between runs")
	}
	users := gen.DefaultUsers(1000)
	first, second := gen.Final(users.Events()), gen.Final(users.Events())
	if len(first) == 0 || !maps.Equal(first, second) {
		t.Fatal("user events differ between runs")
	}
}

// The reference regenerated after the CDC step must reproduce every
// input event, including updates and deletes shuffled across files.
func TestCDCFilesMatchReplay(t *testing.T) {
	dir := t.TempDir()
	users := gen.Users{Seed: 42, Users: 101, Updates: 37, DeleteEvery: 10, Files: 3}
	count, err := writeCDCFiles(dir, users)
	if err != nil {
		t.Fatal(err)
	}
	if count != 101+37+10 {
		t.Fatalf("got %d CDC events, want 148", count)
	}
	for index, events := range users.Events() {
		path := filepath.Join(dir, fmt.Sprintf("users-%04d.csv", index))
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var want bytes.Buffer
		if err := gen.WriteCSV(&want, events); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want.Bytes()) {
			t.Fatalf("%s differs from regenerated events", path)
		}
	}
}

// Benchmarks run at the full size (1M rows) unless BENCH_SIZE=small.

func benchSize() Size {
	if os.Getenv("BENCH_SIZE") == "small" {
		return Small
	}
	return Full
}

var shared struct {
	once sync.Once
	lake *Lake
	err  error
}

// TestMain removes the shared benchmark data when the run ends.
func TestMain(m *testing.M) {
	code := m.Run()
	if shared.lake != nil {
		os.RemoveAll(shared.lake.Root)
	}
	os.Exit(code)
}

// sharedLake generates the landing data once per process.
func sharedLake(b *testing.B) *Lake {
	shared.once.Do(func() {
		dir, err := os.MkdirTemp("", "stream-bench-")
		if err != nil {
			shared.err = err
			return
		}
		shared.lake, shared.err = NewLake(dir, benchSize())
	})
	if shared.err != nil {
		b.Fatal(shared.err)
	}
	return shared.lake
}

func benchLoad(b *testing.B, def Def, sql bool) {
	l := sharedLake(b)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		t, err := l.NewTarget("bench")
		if err != nil {
			b.Fatal(err)
		}
		p := l.GoPipeline(t, def)
		if sql {
			p = l.SQLPipeline(t, def)
		}
		b.StartTimer()
		if err := RunOnce(context.Background(), p, t); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(benchSize().Rows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}

func BenchmarkLoadBronze(b *testing.B) {
	benchLoad(b, Def{Stage: StageBronze, SilverWhere: DefaultWhere}, false)
}
func BenchmarkLoadSilver(b *testing.B) {
	benchLoad(b, Def{Stage: StageSilver, SilverWhere: DefaultWhere}, false)
}
func BenchmarkLoadGold(b *testing.B) {
	benchLoad(b, Def{Stage: StageGold, SilverWhere: DefaultWhere}, false)
}
func BenchmarkLoadFullGo(b *testing.B) { benchLoad(b, FullDef, false) }
func BenchmarkLoadFullSQL(b *testing.B) {
	benchLoad(b, FullDef, true)
}

// BenchmarkIncremental measures one update of UpdateRows rows on top of the
// initial load, with a new engine per update.
func BenchmarkIncremental(b *testing.B) {
	size := benchSize()
	dir := b.TempDir()
	l, err := NewLake(dir, size)
	if err != nil {
		b.Fatal(err)
	}
	t, err := l.NewTarget("inc")
	if err != nil {
		b.Fatal(err)
	}
	p := l.GoPipeline(t, FullDef)
	if err := RunOnce(context.Background(), p, t); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		if err := l.AddViews(size.UpdateRows, false); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if err := RunOnce(context.Background(), p, t); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(size.UpdateRows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}

// BenchmarkCDC measures AUTO CDC alone over CDCUsers users.
func BenchmarkCDC(b *testing.B) {
	size := benchSize()
	dir := b.TempDir()
	events, err := gen.DefaultUsers(size.CDCUsers).WriteFiles(dir + "/users")
	if err != nil {
		b.Fatal(err)
	}
	n := 0
	for _, f := range events {
		n += len(f)
	}
	l := &Lake{Root: dir}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		t, err := l.NewTarget("cdc")
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if err := RunOnce(context.Background(), CDCPipeline(t, dir+"/users"), t); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}
