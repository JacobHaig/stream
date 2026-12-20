package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestListPages(t *testing.T) {
	every, err := listPages("testdata", nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"fail.html", "pass.html", "passed.html", "silent.html"}; !slices.Equal(every, want) {
		t.Fatalf("every page: %v, want %v", every, want)
	}
	named, err := listPages("testdata", []string{"pass", "tests/fail.html"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"pass.html", "fail.html"}; !slices.Equal(named, want) {
		t.Fatalf("named pages: %v, want %v", named, want)
	}
	if _, err := listPages("testdata", []string{"missing"}); err == nil {
		t.Fatal("a page that is not there was accepted")
	}
	if _, err := listPages(t.TempDir(), nil); err == nil {
		t.Fatal("a folder with no pages was accepted")
	}
}

func TestPassed(t *testing.T) {
	for verdict, want := range map[string]bool{
		"PASS":               true,
		`PASS {"open":120}`:  true,
		"PASSED":             false,
		"Passed":             false,
		"FAIL PASS expected": false,
		"":                   false,
	} {
		if got := passed(verdict); got != want {
			t.Errorf("passed(%q) = %v, want %v", verdict, got, want)
		}
	}
}

// TestFindRoot finds the dashboard from a folder below the repository
// root.
func TestFindRoot(t *testing.T) {
	root, err := findRoot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "tests", "cache.html")); err != nil {
		t.Fatalf("found %s, which has no dashboard test pages: %v", root, err)
	}
}

// TestRunInABrowser runs the pages in testdata in a real browser. Set
// STREAM_CHROMIUM to a Chromium executable to run it; scripts/check.sh
// does when it finds one.
func TestRunInABrowser(t *testing.T) {
	browser := os.Getenv("STREAM_CHROMIUM")
	if browser == "" {
		t.Skip("set STREAM_CHROMIUM to run the pages in a browser")
	}
	pages, err := listPages("testdata", nil)
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	failed, err := run(t.Context(), &out, "testdata", pages, browser, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	report := out.String()
	t.Log(report)
	if failed != 3 {
		t.Errorf("%d pages failed, want fail, passed and silent", failed)
	}
	for _, line := range []string{
		"PASS pass.html ",
		"FAIL fail.html ",
		"): FAIL two is not three\n",
		"the page said: Uncaught Error: two is not three",
		"FAIL passed.html ",
		"FAIL silent.html ",
		`no result in 3s (it says "Checking…")`,
		"uipages: 1 of 4 pages passed\n",
	} {
		if !strings.Contains(report, line) {
			t.Errorf("the report has no %q", line)
		}
	}

	if _, err := run(t.Context(), &out, "testdata", pages[:1], filepath.Join(t.TempDir(), "no-browser"), time.Second); err == nil {
		t.Error("a browser that is not there gave no error")
	}
}
