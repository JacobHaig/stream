// Command uipages runs the dashboard's test pages in a headless Chromium
// and reports each one as PASS or FAIL.
//
// The pages are server/internal/ui/tests/*.html. Each one imports the
// dashboard's own modules, checks them, and writes "PASS" or "FAIL <why>"
// into its #result element. This command serves server/internal/ui on a
// random port of 127.0.0.1, opens each page in a browser of its own (so
// that no page sees what another stored), waits for #result to leave
// "Checking", and reads it. It needs only the standard library and the
// DevTools client in internal/tools/cdp.
//
// Usage:
//
//	go run ./internal/tools/uipages                    every page
//	go run ./internal/tools/uipages canvas deploy      these pages only
//	go run ./internal/tools/uipages -browser /path/to/chromium
//
// The browser is -browser, else STREAM_CHROMIUM, else the first Chrome or
// Edge that is installed. scripts/check.sh finds a Playwright headless
// shell and sets STREAM_CHROMIUM.
//
// Exit status: 0 when every page passes, 1 when a page fails, 2 when the
// command cannot run.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/tools/cdp"
)

// defaultRoot is the folder that is served, relative to the repository
// root. Its tests folder holds the pages.
const defaultRoot = "server/internal/ui"

func main() {
	browserPath := flag.String("browser", os.Getenv("STREAM_CHROMIUM"), "the Chromium to run (default: $STREAM_CHROMIUM, else the first Chrome or Edge found)")
	root := flag.String("root", "", "the folder to serve; its tests folder holds the pages (default: "+defaultRoot+" under the repository root)")
	timeout := flag.Duration("timeout", time.Minute, "how long one page may take")
	flag.Parse()

	folder := *root
	if folder == "" {
		found, err := findRoot()
		if err != nil {
			fmt.Fprintln(os.Stderr, "uipages:", err)
			os.Exit(2)
		}
		folder = found
	}
	pages, err := listPages(folder, flag.Args())
	if err != nil {
		fmt.Fprintln(os.Stderr, "uipages:", err)
		os.Exit(2)
	}
	failed, err := run(context.Background(), os.Stdout, folder, pages, *browserPath, *timeout)
	if err != nil {
		fmt.Fprintln(os.Stderr, "uipages:", err)
		os.Exit(2)
	}
	if failed > 0 {
		os.Exit(1)
	}
}

// findRoot looks for defaultRoot in the working directory and the folders
// above it.
func findRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		candidate := filepath.Join(dir, filepath.FromSlash(defaultRoot))
		if info, err := os.Stat(filepath.Join(candidate, "tests")); err == nil && info.IsDir() {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("no %s/tests above the working directory; pass -root", defaultRoot)
		}
		dir = parent
	}
}

// listPages returns the pages to run, as names in the tests folder, sorted.
// With no names it is every .html file there. A name may leave out
// ".html".
func listPages(root string, names []string) ([]string, error) {
	folder := filepath.Join(root, "tests")
	if len(names) == 0 {
		matches, err := filepath.Glob(filepath.Join(folder, "*.html"))
		if err != nil {
			return nil, err
		}
		if len(matches) == 0 {
			return nil, fmt.Errorf("no test pages in %s", folder)
		}
		pages := make([]string, 0, len(matches))
		for _, match := range matches {
			pages = append(pages, filepath.Base(match))
		}
		slices.Sort(pages)
		return pages, nil
	}
	pages := make([]string, 0, len(names))
	for _, name := range names {
		page := strings.TrimSuffix(filepath.Base(name), ".html") + ".html"
		if _, err := os.Stat(filepath.Join(folder, page)); err != nil {
			return nil, fmt.Errorf("no test page %s in %s", page, folder)
		}
		pages = append(pages, page)
	}
	return pages, nil
}

// run serves root, runs every page, writes one line per page and a
// summary to out, and returns how many pages failed. An error means the
// pages could not be run at all.
func run(ctx context.Context, out io.Writer, root string, pages []string, browserPath string, timeout time.Duration) (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	server := &http.Server{Handler: http.FileServer(http.Dir(root)), ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = server.Serve(listener) }()
	defer server.Close()
	base := "http://" + listener.Addr().String() + "/tests/"

	profiles, err := os.MkdirTemp("", "uipages-")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(profiles)

	failed := 0
	for index, page := range pages {
		started := time.Now()
		verdict, complaints, err := runPage(ctx, browserPath, filepath.Join(profiles, fmt.Sprint(index)), base+page, timeout)
		if errors.Is(err, errNoBrowser) {
			return failed, err
		}
		took := time.Since(started).Round(10 * time.Millisecond)
		if err == nil && passed(verdict) {
			fmt.Fprintf(out, "PASS %s (%s)\n", page, took)
			continue
		}
		failed++
		if err != nil {
			verdict = err.Error()
		}
		fmt.Fprintf(out, "FAIL %s (%s): %s\n", page, took, verdict)
		for _, complaint := range complaints {
			fmt.Fprintf(out, "     the page said: %s\n", complaint)
		}
	}
	fmt.Fprintf(out, "uipages: %d of %d pages passed\n", len(pages)-failed, len(pages))
	return failed, nil
}

// errNoBrowser means the browser could not be started at all, so no page
// can run.
var errNoBrowser = errors.New("the browser did not start")

// runPage opens one page in a new browser, waits for its result, and
// returns the text of #result and what the page threw or logged as an
// error.
func runPage(ctx context.Context, browserPath, profile, address string, timeout time.Duration) (string, []string, error) {
	port, err := freePort()
	if err != nil {
		return "", nil, err
	}
	browser, err := cdp.Start(ctx, cdp.Options{Binary: browserPath, Profile: profile, Port: port, Width: 1366, Height: 850})
	if err != nil {
		return "", nil, fmt.Errorf("%w: %v", errNoBrowser, err)
	}
	defer browser.Close()
	if err := browser.Navigate(address); err != nil {
		return "", browser.Complaints(), err
	}
	const settled = `(() => { const result = document.querySelector('#result');
		return result && !/^\s*Checking/.test(result.textContent); })()`
	if err := browser.WaitFor(settled, timeout); err != nil {
		var text string
		_ = browser.Eval(`document.querySelector('#result')?.textContent ?? 'no #result element'`, &text)
		return "", browser.Complaints(), fmt.Errorf("no result in %s (it says %q)", timeout, text)
	}
	var verdict string
	if err := browser.Eval(`document.querySelector('#result').textContent.trim()`, &verdict); err != nil {
		return "", browser.Complaints(), err
	}
	return verdict, browser.Complaints(), nil
}

// freePort returns a loopback port that nothing listened on a moment ago.
// The browser takes it next; it is never 8080, which is outside the range
// the system hands out.
func freePort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port, nil
}

// passed reports whether a page's result says it passed: "PASS", or
// "PASS" and a space and what the page measured.
func passed(verdict string) bool {
	return verdict == "PASS" || strings.HasPrefix(verdict, "PASS ")
}
