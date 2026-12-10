package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The sample module has one clean package, one package with two short names,
// and one example with one. It is the smallest tree that shows the ratchet,
// the zero rule for examples, and a package that must stay clean.
const (
	cleanSource = `package clean

func Total(rows []int) int {
	total := 0
	for index := range rows {
		total += index
	}
	return total
}
`
	dustySource = `package dusty

func Total(rows []int) int {
	n := 0
	for _, v := range rows {
		n += v
	}
	return n
}
`
	exampleSource = `package main

func main() {
	p := 1
	_ = p
}
`
)

func sampleModule(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, dir, "go.mod", "module example.com/sample\n\ngo 1.27\n")
	writeFile(t, dir, "clean/clean.go", cleanSource)
	writeFile(t, dir, "dusty/dusty.go", dustySource)
	writeFile(t, dir, "examples/demo/main.go", exampleSource)
	return dir
}

func writeFile(t *testing.T, dir, name, body string) {
	t.Helper()
	path := filepath.Join(dir, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

// runIn drives the command the way the Makefile does and returns its exit
// code with everything it printed.
func runIn(t *testing.T, dir string, args ...string) (int, string) {
	t.Helper()
	t.Chdir(dir)
	var out bytes.Buffer
	code := run(args, &out, &out)
	return code, out.String()
}

func TestListReportsEveryShortNameAndFails(t *testing.T) {
	dir := sampleModule(t)
	code, out := runIn(t, dir, "-baseline", filepath.Join(dir, "baseline.txt"), "./...")
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	for _, want := range []string{
		`name "n" (short variable declaration)`,
		`name "v" (range value)`,
		`name "p" (short variable declaration)`,
		"3 name(s) in 2 package(s)",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output has no %q\n%s", want, out)
		}
	}
	if strings.Contains(out, "clean/clean.go") {
		t.Errorf("the clean package was reported\n%s", out)
	}
}

func TestGateFailsWithoutABaseline(t *testing.T) {
	dir := sampleModule(t)
	code, out := runIn(t, dir, "-gate", "-baseline", filepath.Join(dir, "missing.txt"), "./...")
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	for _, want := range []string{"example.com/sample/dusty: 2 short name(s), 0 allowed", "example.com/sample/examples/demo"} {
		if !strings.Contains(out, want) {
			t.Errorf("output has no %q\n%s", want, out)
		}
	}
}

func TestGateAllowsAPackageAtItsBaseline(t *testing.T) {
	dir := sampleModule(t)
	path := filepath.Join(dir, "baseline.txt")
	writeFile(t, dir, "baseline.txt", "example.com/sample/dusty 2\n")
	code, out := runIn(t, dir, "-gate", "-baseline", path, "./dusty", "./clean")
	if code != 0 {
		t.Errorf("exit code = %d, want 0\n%s", code, out)
	}
}

func TestGateFailsWhenAPackageRisesAboveItsBaseline(t *testing.T) {
	dir := sampleModule(t)
	path := filepath.Join(dir, "baseline.txt")
	writeFile(t, dir, "baseline.txt", "example.com/sample/dusty 1\n")
	code, out := runIn(t, dir, "-gate", "-baseline", path, "./dusty")
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(out, "example.com/sample/dusty: 2 short name(s), 1 allowed") {
		t.Errorf("output does not name the rise\n%s", out)
	}
}

func TestGateFailsForAPackageWithNoBaselineLine(t *testing.T) {
	dir := sampleModule(t)
	path := filepath.Join(dir, "baseline.txt")
	writeFile(t, dir, "baseline.txt", "example.com/sample/other 9\n")
	code, out := runIn(t, dir, "-gate", "-baseline", path, "./dusty")
	if code != 1 {
		t.Errorf("exit code = %d, want 1\n%s", code, out)
	}
}

// Examples carry the house style, so no baseline line can buy them room.
func TestExamplesStayAtZeroEvenWithABaselineLine(t *testing.T) {
	dir := sampleModule(t)
	path := filepath.Join(dir, "baseline.txt")
	writeFile(t, dir, "baseline.txt", "example.com/sample/examples/demo 5\n")
	code, out := runIn(t, dir, "-gate", "-baseline", path, "./examples/...")
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(out, "must stay at zero") {
		t.Errorf("output does not say why\n%s", out)
	}
}

// The first write has nothing to compare against, so it records the debt it
// finds. Every later write may only lower it.
func TestWriteBaselineSeedsWhenThereIsNoFile(t *testing.T) {
	dir := sampleModule(t)
	path := filepath.Join(dir, "baseline.txt")
	code, out := runIn(t, dir, "-write-baseline", "-baseline", path, "./dusty", "./clean")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\n%s", code, out)
	}
	written, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(written), "example.com/sample/dusty 2\n") {
		t.Errorf("the seeded count is missing:\n%s", written)
	}
	code, out = runIn(t, dir, "-gate", "-baseline", path, "./dusty", "./clean")
	if code != 0 {
		t.Errorf("the gate does not pass on the baseline it just wrote: %d\n%s", code, out)
	}
}

// A package that rises by one name must not bury the reason under the debt
// it already had.
func TestGateCapsWhatItPrintsForOnePackage(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "go.mod", "module example.com/sample\n\ngo 1.27\n")
	var body strings.Builder
	body.WriteString("package wide\n")
	for index := 0; index < maxShownPerPackage+5; index++ {
		fmt.Fprintf(&body, "func F%d(a int) int { return a }\n", index)
	}
	writeFile(t, dir, "wide/wide.go", body.String())
	path := filepath.Join(dir, "baseline.txt")
	writeFile(t, dir, "baseline.txt", "example.com/sample/wide 1\n")

	code, out := runIn(t, dir, "-gate", "-baseline", path, "./wide")
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\n%s", code, out)
	}
	if lines := strings.Count(out, "use a descriptive name"); lines != maxShownPerPackage {
		t.Errorf("printed %d finding(s), want %d\n%s", lines, maxShownPerPackage, out)
	}
	if !strings.Contains(out, "... and 5 more") {
		t.Errorf("output does not say how many are left\n%s", out)
	}
}

func TestWriteBaselineRefusesToRaiseACount(t *testing.T) {
	dir := sampleModule(t)
	path := filepath.Join(dir, "baseline.txt")
	writeFile(t, dir, "baseline.txt", "example.com/sample/dusty 1\n")
	code, out := runIn(t, dir, "-write-baseline", "-baseline", path, "./dusty")
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(out, "refusing to write") {
		t.Errorf("output does not refuse\n%s", out)
	}
	kept, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(kept) != "example.com/sample/dusty 1\n" {
		t.Errorf("the baseline was rewritten: %q", kept)
	}
}

func TestWriteBaselineLowersCountsAndDropsCleanPackages(t *testing.T) {
	dir := sampleModule(t)
	path := filepath.Join(dir, "baseline.txt")
	writeFile(t, dir, "baseline.txt", "example.com/sample/dusty 9\nexample.com/sample/clean 4\n")
	code, out := runIn(t, dir, "-write-baseline", "-baseline", path, "./dusty", "./clean")
	if code != 0 {
		t.Errorf("exit code = %d, want 0\n%s", code, out)
	}
	written, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(written), "example.com/sample/dusty 2\n") {
		t.Errorf("the lowered count is missing:\n%s", written)
	}
	if strings.Contains(string(written), "clean") {
		t.Errorf("a package at zero was recorded:\n%s", written)
	}
}

func TestWriteBaselineNeverRecordsAnExample(t *testing.T) {
	dir := sampleModule(t)
	path := filepath.Join(dir, "baseline.txt")
	code, out := runIn(t, dir, "-write-baseline", "-baseline", path, "./...")
	if code != 1 {
		t.Errorf("exit code = %d, want 1\n%s", code, out)
	}
	if !strings.Contains(out, "example.com/sample/examples/demo") {
		t.Errorf("output does not name the example\n%s", out)
	}
}

func TestACleanTreePasses(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "go.mod", "module example.com/sample\n\ngo 1.27\n")
	writeFile(t, dir, "clean/clean.go", cleanSource)
	code, out := runIn(t, dir, "-baseline", filepath.Join(dir, "baseline.txt"), "./...")
	if code != 0 {
		t.Errorf("exit code = %d, want 0\n%s", code, out)
	}
	if !strings.Contains(out, "no one- or two-character names") {
		t.Errorf("unexpected output\n%s", out)
	}
}
