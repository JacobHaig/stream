#!/usr/bin/env bash
# check.sh: every check a change must pass before it is pushed.
#
# GitHub Actions only builds the code once a day (issue #1), so this is the
# gate: formatting, vet, the short-name ratchet, the colour-contrast gate,
# a build with no C code, Windows and Linux cross-builds, approved connector
# modules, and every test with the race detector. `make check` and the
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

step "tests with the race detector"
# The engine suite alone takes about ten minutes under -race, past Go's
# default timeout of ten minutes.
go test -race -timeout 40m ./...

printf '\nAll checks passed.\n'
