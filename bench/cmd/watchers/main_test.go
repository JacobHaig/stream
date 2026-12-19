package main

import (
	"strings"
	"testing"
	"time"
)

// The checks must catch each kind of wrong output, or a run that passes
// proves nothing.
func TestCheckOutputsFindsWrongDestinations(t *testing.T) {
	want := func(string) []int64 { return []int64{1, 2} }
	cases := map[string]struct {
		ids     map[int64]int64
		problem string
	}{
		"correct":   {map[int64]int64{1: 1, 2: 1}, ""},
		"missing":   {map[int64]int64{1: 1}, "id 2 is missing"},
		"duplicate": {map[int64]int64{1: 1, 2: 2}, "id 2 has weight 2"},
		"extra":     {map[int64]int64{1: 1, 2: 1, 3: 1}, "unexpected ids [3]"},
		"stale":     {map[int64]int64{}, "id 1 is missing"},
	}
	for label, test := range cases {
		problems, wrong := checkOutputs([]destination{{pipeline: "p000000", ids: test.ids}}, want, 5)
		if test.problem == "" {
			if wrong != 0 {
				t.Errorf("%s: reported %v", label, problems)
			}
			continue
		}
		if wrong != 1 || len(problems) != 1 || !strings.Contains(problems[0], test.problem) {
			t.Errorf("%s: got %d wrong, %v; want %q", label, wrong, problems, test.problem)
		}
	}
}

func TestCheckVersionsFindsCommits(t *testing.T) {
	before := []destination{{pipeline: "p000000", version: 3}, {pipeline: "p000001", version: 3}}
	after := []destination{{pipeline: "p000000", version: 3}, {pipeline: "p000001", version: 4}}
	if _, moved := checkVersions(before, before, 5); moved != 0 {
		t.Errorf("unchanged versions: %d moved", moved)
	}
	if problems, moved := checkVersions(before, after, 5); moved != 1 || !strings.Contains(problems[0], "p000001") {
		t.Errorf("one moved: %d, %v", moved, problems)
	}
}

// Pipelines that never commit stay in the denominator, so the tail they
// reach is unknown rather than the best of the rest.
func TestSummarizeCountsUnfinished(t *testing.T) {
	finished := []time.Duration{3 * time.Millisecond, time.Millisecond, 2 * time.Millisecond}
	all := summarize(finished, 0, 0)
	if all.P50MS == nil || *all.P50MS != 2 || all.MaxMS == nil || *all.MaxMS != 3 {
		t.Errorf("all finished: %+v", all)
	}
	partial := summarize(finished, 1, 1)
	if partial.Expected != 5 || partial.P50MS == nil || *partial.P50MS != 3 || partial.P99MS != nil || partial.MaxMS != nil {
		t.Errorf("two never finished: %+v", partial)
	}
}

// A small trial runs every phase against real pipelines, including the
// restart, and finds the outputs right.
func TestTrialEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("runs a service for several seconds")
	}
	for _, layout := range []string{"shared", "separate"} {
		t.Run(layout, func(t *testing.T) {
			trial := Trial{Pipelines: 4, Layout: layout, Changed: 2, Interval: 300 * time.Millisecond,
				IdleIntervals: 2, Dir: t.TempDir(), Timeout: time.Minute, Restart: true}
			if layout == "shared" {
				trial.Changed = trial.Pipelines
			}
			result := runTrial(t.Context(), trial)
			if result.Stopped != "" || result.Phase != "done" || result.Idle == nil {
				t.Fatalf("stopped in %s: %s %v", result.Phase, result.Stopped, result.Problems)
			}
			if result.Arrival == nil || result.Arrival.Finished != trial.Changed {
				t.Errorf("arrival = %+v, want %d finished", result.Arrival, trial.Changed)
			}
			if result.SpuriousUpdates != 0 {
				t.Errorf("%d unchanged pipelines updated", result.SpuriousUpdates)
			}
			for area, ops := range result.Idle.Calls {
				if ops["uncounted_bucket"] != 0 {
					t.Errorf("the idle window opened %d uncounted buckets in %s", ops["uncounted_bucket"], area)
				}
			}
			if result.Idle.Checks == 0 || result.Idle.LandingReads == 0 {
				t.Errorf("the idle window saw no checks or folder reads: %+v", result.Idle)
			}
		})
	}
}
