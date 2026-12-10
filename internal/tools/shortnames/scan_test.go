package main

import (
	"bufio"
	"fmt"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// TestReportsEveryDeclarationKind reads each testdata folder and compares the
// report against the "want:" comments in the files themselves. A line with no
// comment must produce nothing, so testdata/allowed passes only when the
// check stays silent on every name in it.
func TestReportsEveryDeclarationKind(t *testing.T) {
	for _, folder := range []string{"allowed", "violations"} {
		t.Run(folder, func(t *testing.T) {
			dir := filepath.Join("testdata", folder)
			got, err := reportByLine(dir)
			if err != nil {
				t.Fatal(err)
			}
			want, err := wantByLine(dir)
			if err != nil {
				t.Fatal(err)
			}
			for place, names := range want {
				if !equalLists(got[place], names) {
					t.Errorf("%s: reported %v, want %v", place, got[place], names)
				}
			}
			for place, names := range got {
				if _, wanted := want[place]; !wanted {
					t.Errorf("%s: reported %v, want nothing", place, names)
				}
			}
		})
	}
}

// TestRangeKeyIsAnIndexOnlyWhenItNumbers is the rule the user's example turns
// on: a slice index may stay short, a map key may not, and a range value
// never may.
func TestRangeKeyIsAnIndexOnlyWhenItNumbers(t *testing.T) {
	source := `package sample

func counts(names []string, byName map[string]int, updates chan int) int {
	total := 0
	for i := range names {
		total += i
	}
	for i, n := range names {
		total += i + len(n)
	}
	for k := range byName {
		total += len(k)
	}
	for u := range updates {
		total += u
	}
	return total
}
`
	want := []string{
		"5: ",
		"8: n (range value)",
		"11: k (range key)",
		"14: u (range key)",
	}
	got := reportSource(t, "sample.go", source)
	for _, line := range want {
		number, names, _ := strings.Cut(line, ": ")
		if joined := strings.Join(got[number], "; "); joined != names {
			t.Errorf("line %s: reported %q, want %q", number, joined, names)
		}
	}
}

// TestTotalsPerPackage is what the baseline counts.
func TestTotalsPerPackage(t *testing.T) {
	fileSet := token.NewFileSet()
	findings, err := analyzeDir(fileSet, filepath.Join("testdata", "allowed"), newTolerantImporter())
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 0 {
		t.Fatalf("testdata/allowed has %d finding(s), want 0: %v", len(findings), findings)
	}
	findings, err = analyzeDir(fileSet, filepath.Join("testdata", "violations"), newTolerantImporter())
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) == 0 {
		t.Fatal("testdata/violations has no findings")
	}
}

// TestReportFormat pins the one line a user reads.
func TestReportFormat(t *testing.T) {
	finding := Finding{
		Pos:  token.Position{Filename: filepath.Join("root", "examples", "demo", "main.go"), Line: 12, Column: 7},
		Name: "t",
		Kind: KindRangeValue,
	}
	want := `examples/demo/main.go:12:7: name "t" (range value) — use a descriptive name`
	if got := finding.Report("root"); got != want {
		t.Errorf("Report() = %q, want %q", got, want)
	}
}

// reportSource runs the check over one file written on the fly.
func reportSource(t *testing.T, name, source string) map[string][]string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	byLine, err := reportByLine(dir)
	if err != nil {
		t.Fatal(err)
	}
	numbered := map[string][]string{}
	for place, names := range byLine {
		_, number, _ := strings.Cut(place, ":")
		numbered[number] = names
	}
	return numbered
}

// reportByLine groups what the check found by "file:line".
func reportByLine(dir string) (map[string][]string, error) {
	findings, err := analyzeDir(token.NewFileSet(), dir, newTolerantImporter())
	if err != nil {
		return nil, err
	}
	byLine := map[string][]string{}
	for _, finding := range findings {
		place := fmt.Sprintf("%s:%d", filepath.Base(finding.Pos.Filename), finding.Pos.Line)
		byLine[place] = append(byLine[place], fmt.Sprintf("%s (%s)", finding.Name, finding.Kind))
	}
	return byLine, nil
}

// wantByLine reads the "want:" comments of every Go file in a folder.
func wantByLine(dir string) (map[string][]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	want := map[string][]string{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		file, err := os.Open(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		lines := bufio.NewScanner(file)
		for number := 1; lines.Scan(); number++ {
			_, marker, found := strings.Cut(lines.Text(), "// want: ")
			if !found {
				continue
			}
			place := fmt.Sprintf("%s:%d", entry.Name(), number)
			for _, item := range strings.Split(marker, "; ") {
				want[place] = append(want[place], strings.TrimSpace(item))
			}
		}
		closeErr := file.Close()
		if err := lines.Err(); err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
	}
	return want, nil
}

func equalLists(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	sorted := func(items []string) []string {
		copied := append([]string(nil), items...)
		sort.Strings(copied)
		return copied
	}
	leftSorted, rightSorted := sorted(left), sorted(right)
	for index := range leftSorted {
		if leftSorted[index] != rightSorted[index] {
			return false
		}
	}
	return true
}
