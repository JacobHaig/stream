// Command shortnames reports every one- or two-character name that this
// repo's Go code declares.
//
// A short name makes the reader trace back to the declaration to learn what
// the value is, and it gets worse as the name travels downstream. Names must
// say what a thing is. The only names short enough to read on their own are
// the ones that mean "step the loop" or "did it work": those are listed in
// allowed.go and nothing else is exempt.
//
// Usage:
//
//	go run ./internal/tools/shortnames ./...                  list every violation
//	go run ./internal/tools/shortnames -gate ./...            fail above the baseline
//	go run ./internal/tools/shortnames -write-baseline ./...  lower the baseline
//
// The exit code is 1 when the run has something to report and 2 when the tool
// itself fails. README.md in this folder has the rule in full.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
)

// maxShownPerPackage caps what the gate prints for one package. A package
// that rises by one name should not bury the reason under a thousand lines
// of debt that was already there.
const maxShownPerPackage = 20

const usage = `shortnames reports one- and two-character names that Go code declares.

usage: shortnames [flags] [packages]

Packages default to ./... . Flags:
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run is the whole command. It returns the process exit code so that tests
// can drive it without ending the test binary.
func run(args []string, stdout, stderr io.Writer) int {
	commandFlags := flag.NewFlagSet("shortnames", flag.ContinueOnError)
	commandFlags.SetOutput(stderr)
	gateMode := commandFlags.Bool("gate", false, "fail only when a package has more violations than the baseline allows")
	writeMode := commandFlags.Bool("write-baseline", false, "rewrite the baseline file; a count may only go down")
	baselineFlag := commandFlags.String("baseline", "", "baseline file (default: "+defaultBaselineRelPath+" inside the module)")
	commandFlags.Usage = func() {
		fmt.Fprint(stderr, usage)
		commandFlags.PrintDefaults()
	}
	if err := commandFlags.Parse(args); err != nil {
		return 2
	}
	if *gateMode && *writeMode {
		fmt.Fprintln(stderr, "shortnames: -gate and -write-baseline do not go together")
		return 2
	}

	workDir, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(stderr, "shortnames:", err)
		return 2
	}
	module, err := findModule(workDir)
	if err != nil {
		fmt.Fprintln(stderr, "shortnames:", err)
		return 2
	}

	patterns := commandFlags.Args()
	if len(patterns) == 0 {
		patterns = []string{"./..."}
	}
	dirs, err := expandPatterns(workDir, patterns)
	if err != nil {
		fmt.Fprintln(stderr, "shortnames:", err)
		return 2
	}
	packages, err := analyzePackages(module, dirs)
	if err != nil {
		fmt.Fprintln(stderr, "shortnames:", err)
		return 2
	}

	baselinePath := *baselineFlag
	if baselinePath == "" {
		baselinePath = module.defaultBaselinePath()
	}

	switch {
	case *writeMode:
		return writeBaselineCommand(module, packages, baselinePath, stdout, stderr)
	case *gateMode:
		return gateCommand(module, packages, baselinePath, stdout, stderr)
	default:
		return listCommand(module, packages, stdout)
	}
}

// listCommand prints every violation, then a count per package, then the
// total.
func listCommand(module Module, packages []Package, stdout io.Writer) int {
	total := totalFindings(packages)
	if total == 0 {
		fmt.Fprintln(stdout, "shortnames: no one- or two-character names declared")
		return 0
	}
	for _, finding := range sortedFindings(packages) {
		fmt.Fprintln(stdout, finding.Report(module.Root))
	}
	fmt.Fprintln(stdout)
	fmt.Fprintln(stdout, "counts per package:")
	for _, pkg := range packages {
		if len(pkg.Findings) > 0 {
			fmt.Fprintf(stdout, "  %6d  %s\n", len(pkg.Findings), pkg.ImportPath)
		}
	}
	fmt.Fprintf(stdout, "\n%d name(s) in %d package(s)\n", total, countNonEmpty(packages))
	return 1
}

// gateCommand is the ratchet. It fails only for a package that has more
// violations than the baseline allows, so existing debt does not block work
// while new debt does.
func gateCommand(module Module, packages []Package, baselinePath string, stdout, stderr io.Writer) int {
	baseline, _, err := readBaseline(baselinePath)
	if err != nil {
		fmt.Fprintln(stderr, "shortnames:", err)
		return 2
	}
	risen := baseline.Risen(module, packages)
	if len(risen) == 0 {
		fmt.Fprintf(stdout, "shortnames: ok (%d name(s) within the baseline)\n", totalFindings(packages))
		return 0
	}
	for _, rise := range risen {
		fmt.Fprintf(stdout, "%s: %d short name(s), %d allowed\n", rise.ImportPath, rise.Count, rise.Allowed)
		if rise.Allowed == 0 && rise.MustBeZero {
			fmt.Fprintf(stdout, "  (%s, so it must stay at zero)\n", zeroToleranceReason)
		}
		shown := rise.Findings
		if len(shown) > maxShownPerPackage {
			shown = shown[:maxShownPerPackage]
		}
		for _, finding := range shown {
			fmt.Fprintln(stdout, "  "+finding.Report(module.Root))
		}
		if len(shown) < len(rise.Findings) {
			fmt.Fprintf(stdout, "  ... and %d more; run `go run ./internal/tools/shortnames ./%s` for the rest\n",
				len(rise.Findings)-len(shown), relativeDir(module, rise.ImportPath))
		}
	}
	fmt.Fprintf(stdout, "\nFix the names above, or run `make names-baseline` if a count went down elsewhere.\n")
	return 1
}

// writeBaselineCommand rewrites the baseline from the current counts. Once a
// baseline exists it refuses when a count went up, so the file can only ever
// record progress. The first write has nothing to compare against and seeds
// whatever is there, except in the folders that must stay at zero.
func writeBaselineCommand(module Module, packages []Package, baselinePath string, stdout, stderr io.Writer) int {
	baseline, exists, err := readBaseline(baselinePath)
	if err != nil {
		fmt.Fprintln(stderr, "shortnames:", err)
		return 2
	}
	risen := baseline.Risen(module, packages)
	if !exists {
		risen = onlyZeroFolders(risen)
	}
	if len(risen) > 0 {
		fmt.Fprintln(stdout, "shortnames: refusing to write the baseline; these counts went up:")
		for _, rise := range risen {
			fmt.Fprintf(stdout, "  %s: %d now, %d allowed\n", rise.ImportPath, rise.Count, rise.Allowed)
		}
		return 1
	}
	next := baselineFrom(module, packages)
	if err := writeBaseline(baselinePath, next); err != nil {
		fmt.Fprintln(stderr, "shortnames:", err)
		return 2
	}
	fmt.Fprintf(stdout, "shortnames: wrote %s (%d package(s), %d name(s))\n", baselinePath, len(next), totalFindings(packages))
	return 0
}

func sortedFindings(packages []Package) []Finding {
	var all []Finding
	for _, pkg := range packages {
		all = append(all, pkg.Findings...)
	}
	sort.Slice(all, func(left, right int) bool {
		if all[left].Pos.Filename != all[right].Pos.Filename {
			return all[left].Pos.Filename < all[right].Pos.Filename
		}
		if all[left].Pos.Line != all[right].Pos.Line {
			return all[left].Pos.Line < all[right].Pos.Line
		}
		return all[left].Pos.Column < all[right].Pos.Column
	})
	return all
}

func totalFindings(packages []Package) int {
	total := 0
	for _, pkg := range packages {
		total += len(pkg.Findings)
	}
	return total
}

func countNonEmpty(packages []Package) int {
	count := 0
	for _, pkg := range packages {
		if len(pkg.Findings) > 0 {
			count++
		}
	}
	return count
}
