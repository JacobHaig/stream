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
//	go run ./internal/tools/shortnames ./...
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
	commandFlags.Usage = func() {
		fmt.Fprint(stderr, usage)
		commandFlags.PrintDefaults()
	}
	if err := commandFlags.Parse(args); err != nil {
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
	return listCommand(module, packages, stdout)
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
