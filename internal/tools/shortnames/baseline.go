package main

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// defaultBaselineRelPath is where the committed baseline lives, next to the
// tool that writes it.
const defaultBaselineRelPath = "internal/tools/shortnames/baseline.txt"

func (module Module) defaultBaselinePath() string {
	return filepath.Join(module.Root, filepath.FromSlash(defaultBaselineRelPath))
}

// zeroTolerance names the folders that may never carry a violation, whatever
// the baseline says. The examples are the first code a new reader opens, so
// they are the house style or they are nothing.
var zeroTolerance = []string{"examples"}

const zeroToleranceReason = "examples/ is what a new reader opens first"

// Baseline is how many short names each package is allowed to have. A
// package that is not listed must have none.
type Baseline map[string]int

// Allowed says how many violations a package may have. A zero-tolerance
// folder is always zero, so no later baseline write can quietly reopen it.
func (baseline Baseline) Allowed(module Module, importPath string) (int, bool) {
	if mustBeZero(module, importPath) {
		return 0, true
	}
	return baseline[importPath], false
}

// Rise is one package with more violations than it is allowed.
type Rise struct {
	ImportPath string
	Count      int
	Allowed    int
	MustBeZero bool
	Findings   []Finding
}

// Risen lists the packages that went over, in import-path order.
func (baseline Baseline) Risen(module Module, packages []Package) []Rise {
	var risen []Rise
	for _, pkg := range packages {
		allowed, forced := baseline.Allowed(module, pkg.ImportPath)
		if len(pkg.Findings) <= allowed {
			continue
		}
		risen = append(risen, Rise{
			ImportPath: pkg.ImportPath,
			Count:      len(pkg.Findings),
			Allowed:    allowed,
			MustBeZero: forced,
			Findings:   pkg.Findings,
		})
	}
	sort.Slice(risen, func(left, right int) bool {
		return risen[left].ImportPath < risen[right].ImportPath
	})
	return risen
}

// onlyZeroFolders keeps the rises a first baseline still has to refuse. A
// seeding write records the debt it finds, but never in a folder that must
// stay at zero.
func onlyZeroFolders(risen []Rise) []Rise {
	var forced []Rise
	for _, rise := range risen {
		if rise.MustBeZero {
			forced = append(forced, rise)
		}
	}
	return forced
}

func mustBeZero(module Module, importPath string) bool {
	relative := strings.TrimPrefix(strings.TrimPrefix(importPath, module.Path), "/")
	for _, folder := range zeroTolerance {
		if relative == folder || strings.HasPrefix(relative, folder+"/") {
			return true
		}
	}
	return false
}

// baselineFrom records the counts of this run. Packages at zero are left out:
// an absent package means zero, and the file stays short as the repo improves.
func baselineFrom(module Module, packages []Package) Baseline {
	next := Baseline{}
	for _, pkg := range packages {
		if len(pkg.Findings) > 0 && !mustBeZero(module, pkg.ImportPath) {
			next[pkg.ImportPath] = len(pkg.Findings)
		}
	}
	return next
}

// readBaseline reads the file and says whether it was there. A missing file
// is an empty baseline, which means every package must be at zero. The gate
// reads it that way; the writer uses the second result to tell seeding a
// first baseline from raising an existing one.
func readBaseline(path string) (Baseline, bool, error) {
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return Baseline{}, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer file.Close()

	baseline := Baseline{}
	lines := bufio.NewScanner(file)
	for lineNumber := 1; lines.Scan(); lineNumber++ {
		line := strings.TrimSpace(lines.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return nil, true, fmt.Errorf("%s:%d: want \"<import path> <count>\", got %q", path, lineNumber, line)
		}
		count, err := strconv.Atoi(fields[1])
		if err != nil {
			return nil, true, fmt.Errorf("%s:%d: %v", path, lineNumber, err)
		}
		baseline[fields[0]] = count
	}
	return baseline, true, lines.Err()
}

const baselineHeader = `# Short names allowed per package, for internal/tools/shortnames.
#
# Each line is an import path and how many one- or two-character names that
# package still declares. The check fails when a package goes above its line,
# and when a package with no line declares any at all. This is a ratchet: it
# lets old code stay as it is while new code holds the rule.
#
# Run "make names" to see the names behind these counts, and
# "make names-baseline" to record progress. A count may only go down.
# Packages under examples/ may never appear here.
`

func writeBaseline(path string, baseline Baseline) error {
	paths := make([]string, 0, len(baseline))
	for importPath := range baseline {
		paths = append(paths, importPath)
	}
	sort.Strings(paths)

	var text strings.Builder
	text.WriteString(baselineHeader)
	for _, importPath := range paths {
		fmt.Fprintf(&text, "%s %d\n", importPath, baseline[importPath])
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(text.String()), 0o644)
}
