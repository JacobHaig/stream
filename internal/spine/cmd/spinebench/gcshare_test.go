package main

import (
	"math"
	"testing"
)

// The reported GC share has to be the collector's part of the CPU the
// process actually used. The runtime's /cpu/classes/total is the CPU the
// process could have used, idle cores and all, so a measurement that
// divides by it answers a different question and shrinks as the machine
// grows, against AGENTS.md rule 10.
func TestCPUShareIsOfTheCPUTheProcessUsed(t *testing.T) {
	cases := []struct {
		name            string
		gcCPU           float64
		totalCPU        float64
		idleCPU         float64
		want            float64
		wantIfIdleCount float64
	}{{
		// Ten wall seconds on 24 cores: 240 CPU-seconds available, 100
		// of them spent, 3 of those collecting.
		name:  "one busy goroutine on a large machine",
		gcCPU: 3, totalCPU: 240, idleCPU: 140,
		want: 0.03, wantIfIdleCount: 0.0125,
	}, {
		name:  "every spent second collecting",
		gcCPU: 50, totalCPU: 240, idleCPU: 190,
		want: 1, wantIfIdleCount: 50.0 / 240,
	}, {
		name:  "nothing collected",
		gcCPU: 0, totalCPU: 240, idleCPU: 140,
		want: 0, wantIfIdleCount: 0,
	}}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			before := gcSample{}
			after := gcSample{gcCPU: test.gcCPU, totalCPU: test.totalCPU, idleCPU: test.idleCPU}
			if got := after.cpuShare(before); !closeEnough(got, test.want) {
				t.Fatalf("share is %.6f, want %.6f", got, test.want)
			}
			if test.want != test.wantIfIdleCount && closeEnough(test.want, test.wantIfIdleCount) {
				t.Fatalf("the case cannot tell the two divisors apart")
			}
		})
	}
}

// Idle cores are not the process's work, so adding them must not move the
// answer. This is the property the old divisor broke.
func TestCPUShareDoesNotMoveWithIdleCores(t *testing.T) {
	busy := gcSample{gcCPU: 3, totalCPU: 100, idleCPU: 0}
	share := busy.cpuShare(gcSample{})
	for _, extraCores := range []float64{100, 1000, 100000} {
		idle := gcSample{gcCPU: 3, totalCPU: 100 + extraCores, idleCPU: extraCores}
		if got := idle.cpuShare(gcSample{}); !closeEnough(got, share) {
			t.Fatalf("with %g idle CPU-seconds the share is %.6f, want %.6f", extraCores, got, share)
		}
	}
}

// The share is a difference of two samples, so only what happened between
// them counts.
func TestCPUShareIsBetweenTheSamples(t *testing.T) {
	before := gcSample{gcCPU: 7, totalCPU: 500, idleCPU: 400}
	after := gcSample{gcCPU: 7 + 3, totalCPU: 500 + 240, idleCPU: 400 + 140}
	if got := after.cpuShare(before); !closeEnough(got, 0.03) {
		t.Fatalf("share is %.6f, want 0.03", got)
	}
}

// A measurement too short to have spent any CPU, or one whose counters did
// not move, reports nothing rather than a divide by zero.
func TestCPUShareWithoutSpentCPU(t *testing.T) {
	cases := []struct {
		name  string
		after gcSample
	}{
		{"no samples at all", gcSample{}},
		{"every available second idle", gcSample{totalCPU: 240, idleCPU: 240}},
		{"more idle than total", gcSample{gcCPU: 1, totalCPU: 240, idleCPU: 250}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := test.after.cpuShare(gcSample{}); got != 0 {
				t.Fatalf("share is %.6f, want 0", got)
			}
		})
	}
}

func closeEnough(got, want float64) bool { return math.Abs(got-want) < 1e-9 }
