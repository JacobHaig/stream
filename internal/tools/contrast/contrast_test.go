package main

import (
	"math"
	"path/filepath"
	"testing"
)

// repoTokens is the real stylesheet, reached from this package's directory.
var repoTokens = filepath.Join("..", "..", "..", "server", "internal", "ui", "css", "tokens.css")

// TestDashboardMeetsAA is the gate: every pair the dashboard draws clears
// WCAG AA in both themes. A colour change in tokens.css that drops one below
// its level fails here, with the pair and the measured ratio named.
func TestDashboardMeetsAA(t *testing.T) {
	results, err := Measure(repoTokens, Themes)
	if err != nil {
		t.Fatalf("measuring %s: %v", repoTokens, err)
	}
	if len(results) != len(Pairs)*len(Themes) {
		t.Fatalf("measured %d pairs, want %d", len(results), len(Pairs)*len(Themes))
	}
	for _, result := range results {
		if !result.Passes() {
			t.Errorf("%s: --%s (%s) on --%s (%s) is %.2f:1, needs %.1f:1 — %s",
				result.Theme, result.Pair.Foreground, result.Foreground.Hex(),
				result.Pair.Background, result.Background.Hex(),
				result.Ratio, result.Pair.Level, result.Pair.Where)
		}
	}
}

// TestEveryColourTokenResolves catches a pair that one theme spells and the
// other does not, and a value a typo left unparseable.
func TestEveryColourTokenResolves(t *testing.T) {
	palettes, err := LoadPalettes(repoTokens)
	if err != nil {
		t.Fatalf("loading %s: %v", repoTokens, err)
	}
	for name := range palettes[Light] {
		if _, ok := palettes[Dark][name]; !ok {
			t.Errorf("--%s resolves in light but not in dark", name)
		}
	}
	for name := range palettes[Dark] {
		if _, ok := palettes[Light][name]; !ok {
			t.Errorf("--%s resolves in dark but not in light", name)
		}
	}
	if len(palettes[Light]) < 50 {
		t.Errorf("only %d colour tokens resolved; the parser is probably missing most of the file", len(palettes[Light]))
	}
}

func TestParseColor(t *testing.T) {
	cases := []struct {
		text   string
		want   Color
		parses bool
	}{
		{"#fff", Color{255, 255, 255, 1}, true},
		{"#0e7a4a", Color{14, 122, 74, 1}, true},
		{"rgba(16, 24, 40, .25)", Color{16, 24, 40, 0.25}, true},
		{"rgb(1,2,3)", Color{1, 2, 3, 1}, true},
		{"var(--something)", Color{}, false},
		{"12px", Color{}, false},
	}
	for _, testCase := range cases {
		got, parsed := ParseColor(testCase.text)
		if parsed != testCase.parses {
			t.Errorf("ParseColor(%q) parses = %v, want %v", testCase.text, parsed, testCase.parses)
			continue
		}
		if parsed && got != testCase.want {
			t.Errorf("ParseColor(%q) = %+v, want %+v", testCase.text, got, testCase.want)
		}
	}
}

// TestContrastRatio checks the two ends every implementation must agree on.
func TestContrastRatio(t *testing.T) {
	white := Color{255, 255, 255, 1}
	black := Color{0, 0, 0, 1}
	if got := ContrastRatio(white, black); math.Abs(got-21) > 0.001 {
		t.Errorf("white on black = %.4f, want 21", got)
	}
	if got := ContrastRatio(white, white); math.Abs(got-1) > 0.001 {
		t.Errorf("white on white = %.4f, want 1", got)
	}
	// A known value: #767676 on white is the canonical "just passes AA" grey.
	grey, _ := ParseColor("#767676")
	if got := ContrastRatio(grey, white); got < 4.5 || got > 4.6 {
		t.Errorf("#767676 on white = %.3f, want between 4.5 and 4.6", got)
	}
}

func TestSplitPair(t *testing.T) {
	light, dark, split := splitPair("rgba(16, 24, 40, .1), rgba(0, 0, 0, .5)")
	if !split || light != "rgba(16, 24, 40, .1)" || dark != "rgba(0, 0, 0, .5)" {
		t.Errorf("splitPair on nested commas gave (%q, %q, %v)", light, dark, split)
	}
	if _, _, split := splitPair("#fff"); split {
		t.Error("splitPair accepted a value with no top-level comma")
	}
}

// TestOverComposites proves a translucent colour is measured as it is seen.
func TestOverComposites(t *testing.T) {
	half := Color{0, 0, 0, 0.5}
	over := half.Over(Color{255, 255, 255, 1})
	if over.Alpha != 1 || math.Abs(over.Red-127.5) > 0.001 {
		t.Errorf("half-black over white = %+v, want opaque mid grey", over)
	}
}
