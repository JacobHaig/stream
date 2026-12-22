#!/usr/bin/env bash
# Read every table of examples/table-delta-copy through its Delta copy with
# DuckDB and delta-rs (the Python deltalake package), and compare the rows
# with `stream show`. Run it from anywhere in the repo:
#
#   bash scripts/test-delta-readers.sh            # a throwaway Python venv under /tmp (needs uv)
#   bash scripts/test-delta-readers.sh --podman   # the same in a python container
#
#   STREAM_SERVICES=minio STREAM_DELTA_MINIO_READERS=1 bash scripts/test-services.sh
#     calls this script with --minio while the service is still running.
#
# It runs the example's pipeline one day of input at a time (inserts, then
# updates and deletes, then more), then a full refresh, and checks every
# copy after each run. Then it runs the Go crash tests of the copy and of
# its maintenance (checkpoints, log expiry, clean-up of data files) and a
# long run of 160 commits with STREAM_DELTA_CRASH_IMAGES set, which write
# the copy as each crash left it and after the recovery, and the long run
# at three points, and checks those with both readers too. Nested copies
# run through both crash matrices and both weight modes.
#
# Nothing is installed on the machine: the venv, the uv cache and every
# file live in one folder under /tmp, removed at the end (KEEP=1 keeps it).
# With --podman the readers run in a container that is removed at the end;
# the podman machine is started if it is not running, and stopped again.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$(pwd)

mode=venv
if [[ ${1:-} == --podman ]]; then
  mode=podman
elif [[ ${1:-} == --minio ]]; then
  : "${STREAM_DELTA_MINIO_CASE:?run through scripts/test-services.sh with STREAM_DELTA_MINIO_READERS=1}"
elif [[ -n ${1:-} ]]; then
  echo "usage: $0 [--podman]" >&2
  exit 2
fi

# The versions read on 2026-12-18 (plans/development/2026-12-18-outputs.md).
readers=(deltalake==1.7.0 duckdb==2.0.1 pyarrow)

# work holds what the readers read; bin holds the stream command.
work=$(mktemp -d /tmp/stream-delta-readers.XXXXXX)
bin=$(mktemp -d /tmp/stream-delta-readers-bin.XXXXXX)
started_machine=
container=
cleanup() {
  if [[ -n $container ]]; then podman rm -f "$container" >/dev/null 2>&1 || true; fi
  if [[ -n $started_machine ]]; then podman machine stop >/dev/null 2>&1 || true; fi
  rm -rf "$bin"
  if [[ -z ${KEEP:-} ]]; then rm -rf "$work"; else echo "kept: $work"; fi
}
trap cleanup EXIT

cp scripts/delta-readers.py source/delta/nested_copy_test.py source/delta/testdata/nested_delta_rs.py "$work/"
reader=delta-readers.py

echo "== setting up the readers ($mode)"
if [[ $mode == venv ]]; then
  command -v uv >/dev/null || { echo "uv is needed for the throwaway venv; or run with --podman" >&2; exit 1; }
  export UV_CACHE_DIR="$work/uv-cache" UV_PYTHON_INSTALL_DIR="$work/uv-python"
  uv venv -q --python 3.12 "$work/venv"
  uv pip install -q --python "$work/venv/bin/python" "${readers[@]}"
  # DuckDB keeps its extensions under HOME; keep them in the work folder.
  check() { HOME="$work/home" "$work/venv/bin/python" -I "$work/$reader" "$@"; }
else
  if ! podman info >/dev/null 2>&1; then
    podman machine start >/dev/null
    started_machine=1
  fi
  container=stream-delta-readers-$$
  podman run -d --name "$container" docker.io/library/python:3.12-slim sleep infinity >/dev/null
  podman exec "$container" pip install -q --disable-pip-version-check --root-user-action=ignore "${readers[@]}"
  # The podman machine does not share /tmp, so each check copies the work
  # folder into the container first, to the same path.
  check() {
    podman exec "$container" rm -rf "$work"
    podman cp "$work" "$container:$(dirname "$work")"
    podman exec -e HOME="$work/home" "$container" python -I "$work/$reader" "$@"
  }
fi
mkdir -p "$work/home"

if [[ ${1:-} == --minio ]]; then
  echo "== reading the nested MinIO copy over S3"
  reader=minio.py
  cp source/delta/testdata/minio.py "$work/"
  check
  exit 0
fi

echo "== building stream"
CGO_ENABLED=0 go build -o "$bin/stream" ./cmd/stream
tables=(order_events orders order_history revenue_per_day statuses status_counts)
project="$work/project"
mkdir -p "$project/landing"
cp examples/table-delta-copy/*.sql "$project/"

# readproject is a second project whose views read every copy with stream's
# own Delta reader (read_delta), one run after each run of the example:
# it follows the copies across their checkpoints, the expiry of their
# logs and the full refresh, starting again from its offsets each run.
readproject="$work/reader"
mkdir -p "$readproject"
for table in "${tables[@]}"; do
  printf "CREATE OR REFRESH MATERIALIZED VIEW %s AS SELECT * FROM read_delta('%s');\n" \
    "$table" "$project/_lake/${table}_delta" >>"$readproject/read.sql"
done

# compare runs `stream show` for every table and checks each copy, with
# the outside readers and with stream's own Delta reader.
compare() {
  local label=$1 expected="$work/expected/$1" read="$work/read/$1"
  mkdir -p "$expected" "$read"
  for table in "${tables[@]}"; do
    "$bin/stream" show "$table" --dir "$project" --json --limit 0 >"$expected/$table.json"
  done
  echo "== $label"
  check project "$project/_lake" "$expected" "${tables[@]}"
  (cd "$readproject" && "$bin/stream" run . --once --color never >>"$work/reader.log")
  for table in "${tables[@]}"; do
    "$bin/stream" show "$table" --dir "$readproject" --json --limit 0 >"$read/$table.json"
  done
  check stream "$expected" "$read" "${tables[@]}"
}

for day in 1 2 3; do
  cp "examples/table-delta-copy/days/$day/orders.jsonl" "$project/landing/day-$day.jsonl"
  (cd "$project" && "$bin/stream" run . --once --color never >"$work/run-$day.log")
  compare "day $day"
done
(cd "$project" && "$bin/stream" run . --once --full-refresh all --color never >"$work/run-refresh.log")
compare "after a full refresh"

echo "== read_delta follows a nested delta-rs table from a checkpoint"
reader=nested_delta_rs.py
foreignproject="$work/foreign-reader"
mkdir -p "$foreignproject"
printf "CREATE OR REFRESH MATERIALIZED VIEW records AS SELECT * FROM read_delta('%s');\n" \
  "$work/foreign" >"$foreignproject/read.sql"
for action in create update delete; do
  check "$action"
  if [[ $mode == podman ]]; then
    podman cp "$container:$work/foreign" "$work/"
  fi
  (cd "$foreignproject" && "$bin/stream" run . --once --color never >>"$work/reader.log")
  "$bin/stream" show records --dir "$foreignproject" --json --limit 0 >"$work/foreign.json"
  check compare
done
reader=delta-readers.py

echo "== crash images of a copy commit and of its maintenance, and a long run with checkpoints and clean-up"
STREAM_DELTA_CRASH_IMAGES="$work/crash" STREAM_DELTA_NESTED_IMAGES="$work/nested" go test -race -count=1 \
  -run '^(TestNestedCopyAfterEachCommit|TestNestedCopySurvivesACrashAtEveryWrite|TestTheDeltaCopySurvivesACrashAtEveryWrite|TestTheDeltaCopyMaintenanceSurvivesACrashAtEveryStep|TestTheDeltaCopyStaysBoundedOverManyCommits)$' \
  ./source/delta
check cases "$work/crash"
echo "== nested commits and crash images"
reader=nested_copy_test.py
check "$work/nested"

echo "== every reader read every copy as stream shows it"
