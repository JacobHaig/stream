// Command compare reads benchmark records that `report -save` wrote and
// compares them.
//
//	go run ./bench/cmd/compare OLD.json NEW.json     # per step: median [range], ratio, verdict
//	go run ./bench/cmd/compare bench/results         # every record in a folder, oldest first
//	go run ./bench/cmd/compare -metric heap A.json B.json
//
// With two records it prints, for each step, the median and range of each
// side, the ratio, and a verdict: a step is faster or slower only when the
// ranges do not overlap and the medians differ by at least 10% (the rule
// of bench/ab.py), and each side has at least 5 runs. With more records it prints the median of each step in
// each record, as a history.
//
// Stored records are for tracking over time. Records from different
// machines are not comparable, and compare says so. A speed claim for a
// change still needs alternating runs on one machine (bench/ab.py).
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/bench"
)

// metrics are the figures compare can show, in the unit it prints.
var metrics = map[string]struct {
	unit string
	get  func(bench.Sample) float64
}{
	"wall":  {"ms", func(s bench.Sample) float64 { return float64(s.WallNS) / 1e6 }},
	"cpu":   {"ms", func(s bench.Sample) float64 { return float64(s.CPUNS) / 1e6 }},
	"heap":  {"MiB", func(s bench.Sample) float64 { return float64(s.PeakHeap) / (1 << 20) }},
	"alloc": {"MiB", func(s bench.Sample) float64 { return float64(s.AllocBytes) / (1 << 20) }},
}

func main() {
	metric := flag.String("metric", "wall", "figure to compare: wall, cpu, heap or alloc")
	flag.Parse()
	m, ok := metrics[*metric]
	if !ok {
		fail(fmt.Errorf("unknown -metric %q", *metric))
	}
	paths, err := expand(flag.Args())
	if err != nil {
		fail(err)
	}
	if len(paths) < 2 {
		fail(fmt.Errorf("give two or more records, or a folder of them"))
	}
	var recs []*bench.Record
	for _, p := range paths {
		r, err := bench.LoadRecord(p)
		if err != nil {
			fail(err)
		}
		recs = append(recs, r)
	}
	slices.SortStableFunc(recs, func(a, b *bench.Record) int { return a.Time.Compare(b.Time) })
	warn(recs)
	if len(recs) == 2 {
		pair(recs[0], recs[1], *metric, m.unit, m.get)
	} else {
		history(recs, *metric, m.unit, m.get)
	}
}

// expand turns folders into the records they hold.
func expand(args []string) ([]string, error) {
	var out []string
	for _, a := range args {
		fi, err := os.Stat(a)
		if err != nil {
			return nil, err
		}
		if !fi.IsDir() {
			out = append(out, a)
			continue
		}
		ms, err := filepath.Glob(filepath.Join(a, "*.json"))
		if err != nil {
			return nil, err
		}
		slices.Sort(ms)
		out = append(out, ms...)
	}
	return out, nil
}

// warn says what makes the records hard to compare.
func warn(recs []*bench.Record) {
	first := recs[0]
	for _, r := range recs {
		if r.Machine.OS != first.Machine.OS || r.Machine.CPU != first.Machine.CPU || r.Machine.Cores != first.Machine.Cores {
			fmt.Printf("warning: the records come from different machines (%s), so their numbers do not compare\n", describe(r))
		}
		if r.Size != first.Size {
			fmt.Printf("warning: %s ran size %s, not %s\n", r.Commit, r.Size.Name, first.Size.Name)
		}
		if r.Failed() {
			fmt.Printf("warning: %s failed a check; its numbers may measure wrong work\n", r.Commit)
		}
	}
}

func describe(r *bench.Record) string {
	return fmt.Sprintf("%s/%s, %s, %d cores", r.Machine.OS, r.Machine.Arch, r.Machine.CPU, r.Machine.Cores)
}

func header(r *bench.Record) string {
	h := r.Commit + " " + r.Time.Format("2006-01-02")
	if r.Label != "" {
		h += " " + r.Label
	}
	return h
}

// samples returns the values of a step's samples, sorted.
func samples(st bench.StepRecord, get func(bench.Sample) float64) []float64 {
	xs := make([]float64, len(st.Samples))
	for i, s := range st.Samples {
		xs[i] = get(s)
	}
	slices.Sort(xs)
	return xs
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	return xs[len(xs)/2]
}

// minRuns is the fewest runs per side from which compare gives a verdict.
const minRuns = 5

// verdict applies the rule of bench/ab.py to a step's sorted samples.
func verdict(a, b []float64) string {
	ma, mb := median(a), median(b)
	switch {
	case len(a) < minRuns || len(b) < minRuns:
		return fmt.Sprintf("too few runs for a verdict (%d and %d, need %d)", len(a), len(b), minRuns)
	case a[len(a)-1] < b[0] && mb >= ma*1.1:
		return "higher"
	case b[len(b)-1] < a[0] && ma >= mb*1.1:
		return "lower"
	}
	return "no measurable difference"
}

func pair(a, b *bench.Record, metric, unit string, get func(bench.Sample) float64) {
	fmt.Printf("%s: %s (%s), %d runs  vs  %s (%s), %d runs\n\n", metric, header(a), describe(a), runs(a), header(b), describe(b), runs(b))
	if runs(a) < minRuns || runs(b) < minRuns {
		fmt.Printf("note: a verdict needs %d or more runs per side; save with -repeat %d\n\n", minRuns, minRuns)
	}
	fmt.Printf("| Step | %s | %s | Ratio | Verdict |\n|---|---:|---:|---:|---|\n", header(a), header(b))
	for _, sb := range b.Steps {
		i := slices.IndexFunc(a.Steps, func(s bench.StepRecord) bool { return s.Key == sb.Key })
		xb := samples(sb, get)
		if i < 0 {
			fmt.Printf("| %s | n/a | %s | | new step |\n", sb.Name, spread(xb, unit))
			continue
		}
		xa := samples(a.Steps[i], get)
		ratio := ""
		if median(xb) > 0 {
			ratio = fmt.Sprintf("%.2f×", median(xa)/median(xb))
		}
		fmt.Printf("| %s | %s | %s | %s | %s |\n", sb.Name, spread(xa, unit), spread(xb, unit), ratio, verdict(xa, xb))
	}
	fmt.Printf("\nRatio is old / new: above 1 means the new record is lower.\n")
}

func history(recs []*bench.Record, metric, unit string, get func(bench.Sample) float64) {
	fmt.Printf("%s, median in %s\n\n| Step |", metric, unit)
	for _, r := range recs {
		fmt.Printf(" %s |", header(r))
	}
	fmt.Printf("\n|---|%s\n", strings.Repeat("---:|", len(recs)))
	var keys []bench.StepRecord
	for _, r := range recs {
		for _, s := range r.Steps {
			if !slices.ContainsFunc(keys, func(k bench.StepRecord) bool { return k.Key == s.Key }) {
				keys = append(keys, s)
			}
		}
	}
	for _, k := range keys {
		fmt.Printf("| %s |", k.Name)
		for _, r := range recs {
			i := slices.IndexFunc(r.Steps, func(s bench.StepRecord) bool { return s.Key == k.Key })
			if i < 0 {
				fmt.Print(" |")
				continue
			}
			fmt.Printf(" %.1f |", median(samples(r.Steps[i], get)))
		}
		fmt.Println()
	}
}

func runs(r *bench.Record) int {
	if len(r.Steps) == 0 {
		return 0
	}
	return len(r.Steps[0].Samples)
}

func spread(xs []float64, unit string) string {
	if len(xs) == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.1f %s [%.1f–%.1f]", median(xs), unit, xs[0], xs[len(xs)-1])
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "compare:", err)
	os.Exit(1)
}
