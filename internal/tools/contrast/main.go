// Command contrast measures the dashboard's colour tokens against WCAG AA.
//
// The design system writes every colour once, as a light-dark() pair in
// server/internal/ui/css/tokens.css. This reads that file, resolves both sides of
// every pair, and measures the foreground/background combinations the UI
// actually draws (pairs.go) in both themes. A pair must clear its level in
// light and in dark, because the reader picks the side.
//
// Usage:
//
//	go run ./internal/tools/contrast           every pair, worst first
//	go run ./internal/tools/contrast -gate     only failures; exit 1 if any
//	go run ./internal/tools/contrast -theme dark
//
// Exit status: 0 when nothing fails, 1 when -gate finds a failure, 2 when
// the tool itself cannot run.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

// defaultTokens is where the stylesheet lives, relative to the repo root.
const defaultTokens = "server/internal/ui/css/tokens.css"

func main() {
	gate := flag.Bool("gate", false, "print only failures and exit 1 if there are any")
	tokensPath := flag.String("tokens", "", "path to tokens.css (default: "+defaultTokens+" under the repo root)")
	only := flag.String("theme", "", `measure one theme only: "light" or "dark"`)
	flag.Parse()

	path := *tokensPath
	if path == "" {
		found, err := findTokens()
		if err != nil {
			fmt.Fprintln(os.Stderr, "contrast:", err)
			os.Exit(2)
		}
		path = found
	}
	results, err := Measure(path, themesToMeasure(*only))
	if err != nil {
		fmt.Fprintln(os.Stderr, "contrast:", err)
		os.Exit(2)
	}
	if report(os.Stdout, results, *gate) && *gate {
		os.Exit(1)
	}
}

func themesToMeasure(only string) []Theme {
	switch Theme(only) {
	case Light:
		return []Theme{Light}
	case Dark:
		return []Theme{Dark}
	}
	return Themes
}

// Result is one pair measured in one theme.
type Result struct {
	Pair       Pair
	Theme      Theme
	Ratio      float64
	Foreground Color
	Background Color
}

// Passes reports whether the measurement clears the level its pair asks for.
// The ratio is rounded to one decimal first, because that is the precision a
// contrast figure is quoted at and 4.49 would otherwise fail while reading
// as 4.5.
func (result Result) Passes() bool { return round1(result.Ratio) >= result.Pair.Level }

func round1(value float64) float64 { return float64(int(value*10+0.5)) / 10 }

// Measure resolves the tokens and measures every declared pair. A pair that
// names a token the stylesheet does not define is itself a failure: the UI
// draws something the system cannot account for.
func Measure(tokensPath string, themes []Theme) ([]Result, error) {
	palettes, err := LoadPalettes(tokensPath)
	if err != nil {
		return nil, err
	}
	results := make([]Result, 0, len(Pairs)*len(themes))
	for _, theme := range themes {
		palette := palettes[theme]
		for _, pair := range Pairs {
			background, haveBackground := palette[pair.Background]
			foreground, haveForeground := palette[pair.Foreground]
			if !haveBackground || !haveForeground {
				missing := pair.Foreground
				if haveForeground {
					missing = pair.Background
				}
				return nil, fmt.Errorf("pair %s on %s: %s is not a colour token in %s", pair.Foreground, pair.Background, missing, tokensPath)
			}
			// A soft background is itself drawn over the panel, and a
			// translucent foreground is seen over its background.
			background = background.Over(palette["surface-panel"])
			foreground = foreground.Over(background)
			results = append(results, Result{
				Pair: pair, Theme: theme,
				Ratio:      ContrastRatio(foreground, background),
				Foreground: foreground, Background: background,
			})
		}
	}
	return results, nil
}

// report prints the measurements and says whether any of them failed.
func report(out io.Writer, results []Result, onlyFailures bool) bool {
	shown := make([]Result, 0, len(results))
	failed := false
	for _, result := range results {
		if !result.Passes() {
			failed = true
		}
		if !onlyFailures || !result.Passes() {
			shown = append(shown, result)
		}
	}
	sort.SliceStable(shown, func(first, second int) bool {
		return shown[first].Ratio-shown[first].Pair.Level < shown[second].Ratio-shown[second].Pair.Level
	})
	if len(shown) == 0 {
		fmt.Fprintf(out, "contrast: ok (%d measurements, every pair clears WCAG AA)\n", len(results))
		return failed
	}
	fmt.Fprintf(out, "%-5s %-7s %-6s %-26s %-24s %s\n", "ratio", "needs", "theme", "foreground", "on background", "where")
	for _, result := range shown {
		verdict := "PASS"
		if !result.Passes() {
			verdict = "FAIL"
		}
		fmt.Fprintf(out, "%5.2f %7.1f %-6s %-26s %-24s %s  [%s %s on %s]\n",
			result.Ratio, result.Pair.Level, result.Theme,
			"--"+result.Pair.Foreground, "--"+result.Pair.Background, result.Pair.Where,
			verdict, result.Foreground.Hex(), result.Background.Hex())
	}
	if failed {
		fmt.Fprintf(out, "\ncontrast: %d of %d measurements fail WCAG AA\n", countFailures(results), len(results))
	} else {
		fmt.Fprintf(out, "\ncontrast: ok (%d measurements, every pair clears WCAG AA)\n", len(results))
	}
	return failed
}

func countFailures(results []Result) int {
	failures := 0
	for _, result := range results {
		if !result.Passes() {
			failures++
		}
	}
	return failures
}

// findTokens walks up from the working directory until it sees the token
// file, so the command runs from anywhere in the repo.
func findTokens() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		candidate := filepath.Join(dir, filepath.FromSlash(defaultTokens))
		if _, err := os.Stat(candidate); err == nil {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("no %s above the working directory; pass -tokens", defaultTokens)
		}
		dir = parent
	}
}
