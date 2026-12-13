#!/usr/bin/env bash
# check.sh: every check a change must pass before it is pushed.
#
# GitHub Actions only builds the code once a day (issue #1), so this is the
# gate: formatting, vet, the short-name ratchet, the colour-contrast gate,
# a build with no C code, no third-party modules, and every test with the
# race detector. `make check` and the pre-push hook (.githooks/pre-push) run
# it, and so does scripts/land.sh before it moves main.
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

step "no third-party modules"
if grep -q '^require' go.mod; then
  echo "go.mod has a require block; this repo uses the standard library only (ADR-0002)."
  exit 1
fi

step "tests with the race detector"
go test -race ./...

printf '\nAll checks passed.\n'
