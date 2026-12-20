#!/usr/bin/env bash
# check.sh: every check a change must pass before it is pushed.
#
# GitHub Actions only builds the code once a day (issue #1), so this is the
# gate: formatting, vet, the short-name ratchet, the colour-contrast gate,
# a build with no C code, Windows and Linux cross-builds, approved connector
# modules, the browser checks when a headless Chromium is found, and every
# test with the race detector. `make check` and the
# pre-push hook (.githooks/pre-push) run it, and so does scripts/land.sh
# before it moves main.
#
# Run it from anywhere in the repository. It checks the files on disk.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

step() { printf '\n== %s\n' "$1"; }

step "gofmt"
out="$(gofmt -l .)"
if [ -n "$out" ]; then
  echo "These files need gofmt:"
  echo "$out"
  exit 1
fi

step "go vet"
go vet ./...

step "short names"
go run ./internal/tools/shortnames -gate ./...

step "colour contrast"
go run ./internal/tools/contrast -gate

step "build with no C code"
CGO_ENABLED=0 go build ./...

step "Windows and Linux builds"
# Cross-compile the code and vet it, tests included, for the other two
# systems, so that code behind a build tag for one system still compiles.
# This does not run anything: scripts/test-linux.sh runs the tests on
# Linux, and README.md lists what a Windows test run needs.
GOOS=windows GOARCH=amd64 go build ./...
GOOS=windows GOARCH=amd64 go vet ./...
GOOS=linux GOARCH=amd64 go vet ./...

step "approved connector dependencies"
bash scripts/check-modules.sh

step "browser checks"
# The dashboard's test pages (internal/tools/uipages) and the editor
# walkthroughs in e2e run in a headless Chromium. It is STREAM_CHROMIUM if
# that is set, else the newest Playwright headless shell or Chromium, else
# a chromium on PATH. Without one the step is skipped, and says so.
find_chromium() {
  if [ -n "${STREAM_CHROMIUM:-}" ]; then
    echo "$STREAM_CHROMIUM"
    return
  fi
  local cache="${PLAYWRIGHT_BROWSERS_PATH:-}"
  if [ -z "$cache" ]; then
    case "$(uname -s)" in
      Darwin) cache="$HOME/Library/Caches/ms-playwright" ;;
      *) cache="$HOME/.cache/ms-playwright" ;;
    esac
  fi
  local pattern found="" newest=-1 folder version
  for pattern in "chromium_headless_shell-*/chrome-headless-shell-*/chrome-headless-shell" \
    "chromium-*/chrome-mac*/Chromium.app/Contents/MacOS/Chromium" "chromium-*/chrome-linux*/chrome"; do
    for candidate in "$cache"/$pattern; do
      [ -x "$candidate" ] || continue
      folder="${candidate#"$cache"/}"
      folder="${folder%%/*}"
      version="${folder##*-}"
      if [[ "$version" =~ ^[0-9]+$ ]] && [ "$version" -gt "$newest" ]; then
        newest="$version"
        found="$candidate"
      fi
    done
    if [ -n "$found" ]; then
      echo "$found"
      return
    fi
  done
  for name in chrome-headless-shell chromium chromium-browser; do
    if command -v "$name" >/dev/null 2>&1; then
      command -v "$name"
      return
    fi
  done
}
browser_note=""
chromium="$(find_chromium)"
if [ -z "$chromium" ]; then
  browser_note=" The browser checks were SKIPPED: no headless Chromium."
  echo "SKIPPED: no headless Chromium was found, so the dashboard test pages and"
  echo "the editor walkthroughs did not run. Set STREAM_CHROMIUM to a Chromium,"
  echo "or install one with: npx playwright install chromium-headless-shell"
elif [ ! -x "$chromium" ]; then
  echo "STREAM_CHROMIUM is $chromium, which is not a program that can run."
  exit 1
else
  echo "Chromium: $chromium"
  STREAM_CHROMIUM="$chromium" go run ./internal/tools/uipages
  if command -v node >/dev/null 2>&1; then
    STREAM_CHROMIUM="$chromium" go test -race -count=1 -run 'Browser$' ./e2e/ ./internal/tools/uipages/
  else
    browser_note=" The editor walkthroughs were SKIPPED: no node on PATH."
    echo "SKIPPED: the editor walkthroughs need node on PATH."
    STREAM_CHROMIUM="$chromium" go test -race -count=1 -run 'Browser$' ./internal/tools/uipages/
  fi
fi

step "tests with the race detector"
# The engine suite alone takes about ten minutes under -race, past Go's
# default timeout of ten minutes.
go test -race -timeout 40m ./...

printf '\nAll checks passed.%s\n' "$browser_note"
