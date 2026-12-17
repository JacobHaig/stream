#!/usr/bin/env bash
# Check the reviewed module graph and keep connector libraries at the edge.
set -euo pipefail
cd "$(dirname "$0")/.."
export LC_ALL=C
graph=$(go mod graph | sort)
if ! diff -u <(sort plans/development/2026-12-17-source-modules.txt) <(printf '%s\n' "$graph"); then
  echo "Dependency changes need owner review under ADR-0015." >&2
  exit 1
fi
replaced=$(go list -m -f '{{if .Replace}}{{.Path}}{{end}}' all | sed '/^$/d')
if [[ -n "$replaced" ]]; then
  echo "Module replacements bypass the reviewed graph." >&2
  exit 1
fi
module=$(go list -m)
# Check direct imports even in tests, and transitive imports of the core.
go list -f '{{range .Imports}}{{$.ImportPath}} {{.}}{{"\n"}}{{end}}{{range .TestImports}}{{$.ImportPath}} {{.}}{{"\n"}}{{end}}{{range .XTestImports}}{{$.ImportPath}} {{.}}{{"\n"}}{{end}}' ./... |
  awk -v root="$module/" '
    NF < 2 || $2 "/" == root || index($2, root) == 1 || $2 !~ /^[^\/]*\./ {next}
    $1 == root "source/kafka" && $2 ~ /^github\.com\/twmb\/franz-go\// {next}
    $1 == root "source/delta" && $2 ~ /^github\.com\/parquet-go\/parquet-go(\/|$)/ {next}
    {print "Unexpected external import:", $1, $2; failed=1}
    END {exit failed}'
external=$(go list -deps -f '{{if and .Module (not .Module.Main)}}{{.ImportPath}}{{end}}' ./row ./zset ./plan ./engine ./internal/dataflow | sed '/^$/d')
if [[ -n "$external" ]]; then
  printf 'External dependencies in the core:\n%s\n' "$external" >&2
  exit 1
fi
