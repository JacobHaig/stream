package main

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

// destination is what one pipeline's output table held when it was read.
type destination struct {
	pipeline string
	version  int64
	// ids maps each id in the table to its total weight. Every id must be
	// there exactly once.
	ids map[int64]int64
}

// checkOutputs compares what each destination holds with what it must
// hold: every id in want[pipeline], each with weight 1, and nothing else.
// It returns one line per wrong destination, at most limit of them, and
// how many were wrong.
func checkOutputs(found []destination, want func(pipeline string) []int64, limit int) (problems []string, wrong int) {
	for _, dest := range found {
		expected := want(dest.pipeline)
		problem := ""
		for _, wanted := range expected {
			switch weight := dest.ids[wanted]; {
			case weight == 0:
				problem = fmt.Sprintf("id %d is missing", wanted)
			case weight != 1:
				problem = fmt.Sprintf("id %d has weight %d", wanted, weight)
			}
			if problem != "" {
				break
			}
		}
		if problem == "" && len(dest.ids) != len(expected) {
			extra := []int64{}
			for found := range dest.ids {
				if !slices.Contains(expected, found) {
					extra = append(extra, found)
				}
			}
			slices.Sort(extra)
			problem = fmt.Sprintf("unexpected ids %v", extra)
		}
		if problem != "" {
			wrong++
			if len(problems) < limit {
				problems = append(problems, dest.pipeline+": "+problem)
			}
		}
	}
	return problems, wrong
}

// checkVersions reports destinations whose version moved between two
// reads that must agree: an idle period commits nothing.
func checkVersions(before, after []destination, limit int) (problems []string, moved int) {
	was := make(map[string]int64, len(before))
	for _, dest := range before {
		was[dest.pipeline] = dest.version
	}
	for _, dest := range after {
		if previous, ok := was[dest.pipeline]; !ok || previous != dest.version {
			moved++
			if len(problems) < limit {
				problems = append(problems, fmt.Sprintf("%s: version %d became %d", dest.pipeline, previous, dest.version))
			}
		}
	}
	return problems, moved
}

// Latency summarizes how long the pipelines that had new input took to
// commit it. Unfinished and failed pipelines count in the denominator as
// never finishing, so a percentile they reach is reported as missing.
type Latency struct {
	Expected   int      `json:"expected"`
	Finished   int      `json:"finished"`
	Failed     int      `json:"failed"`
	Unfinished int      `json:"unfinished"`
	P50MS      *float64 `json:"p50_ms"`
	P95MS      *float64 `json:"p95_ms"`
	P99MS      *float64 `json:"p99_ms"`
	MaxMS      *float64 `json:"max_ms"`
}

// summarize builds a Latency from the finished times. failed and
// unfinished are the pipelines that never committed. A percentile that
// lands on one of them is nil, written as null.
func summarize(finished []time.Duration, failed, unfinished int) Latency {
	sorted := slices.Clone(finished)
	slices.Sort(sorted)
	total := len(sorted) + failed + unfinished
	result := Latency{Expected: total, Finished: len(sorted), Failed: failed, Unfinished: unfinished}
	percentile := func(fraction float64) *float64 {
		rank := max(int(math.Ceil(fraction*float64(total)))-1, 0)
		if rank >= len(sorted) {
			return nil
		}
		millis := float64(sorted[rank].Microseconds()) / 1000
		return &millis
	}
	result.P50MS, result.P95MS, result.P99MS, result.MaxMS = percentile(0.50), percentile(0.95), percentile(0.99), percentile(1)
	return result
}

// joinProblems formats problem lines for an error, with the total.
func joinProblems(what string, problems []string, total int) string {
	return fmt.Sprintf("%s: %d wrong, first %d: %s", what, total, len(problems), strings.Join(problems, "; "))
}
