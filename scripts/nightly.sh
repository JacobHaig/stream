#!/usr/bin/env bash
# nightly.sh: run the Linux suite and the service tests once, keep a dated
# log of the run, and print a one-line summary.
#
# It is the evidence on a timer: deploy/launchd and deploy/systemd have the
# units that run it every night, and README.md says how to install them.
#
# By default it fetches, checks out origin/main into a git worktree of its
# own under the log folder, and runs from there, so that work in progress
# in this clone does not change what is tested. The steps:
#
#   linux     scripts/test-linux.sh: the checks and go test -race ./... in
#             a golang Linux container
#   services  scripts/test-services.sh: the connector tests against MinIO,
#             Azurite and Redpanda
#
# Each run writes one log, <time>-<commit>-pass.log or -fail.log, and adds
# its summary line to history.txt in the log folder. A failed run's log is
# kept. A passed run's log is deleted after STREAM_NIGHTLY_KEEP_DAYS.
#
# Usage:
#   bash scripts/nightly.sh
#   STREAM_NIGHTLY_REF=. STREAM_NIGHTLY_STEPS=services bash scripts/nightly.sh
#
# Settings (environment variables):
#   STREAM_NIGHTLY_DIR        the log folder (default: stream/nightly in the
#                             user's cache folder: $XDG_CACHE_HOME,
#                             ~/Library/Caches on macOS, else ~/.cache)
#   STREAM_NIGHTLY_REF        the commit to test (default origin/main); "."
#                             tests the files of this clone as they are
#   STREAM_NIGHTLY_FETCH=0    do not run git fetch first
#   STREAM_NIGHTLY_STEPS      the steps to run (default linux,services)
#   STREAM_NIGHTLY_KEEP_DAYS  days to keep the log of a passed run (default 30)
#   CONTAINER_ENGINE and the settings of the two scripts pass through.
#
# Exit status: 0 when every step passed, 1 when a step failed, 2 when the
# run could not start, 3 when another run holds the log folder.
set -uo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"

if [ -n "${STREAM_NIGHTLY_DIR:-}" ]; then
  out="$STREAM_NIGHTLY_DIR"
elif [ -n "${XDG_CACHE_HOME:-}" ]; then
  out="$XDG_CACHE_HOME/stream/nightly"
elif [ "$(uname -s)" = Darwin ]; then
  out="$HOME/Library/Caches/stream/nightly"
else
  out="$HOME/.cache/stream/nightly"
fi
ref="${STREAM_NIGHTLY_REF:-origin/main}"
steps="${STREAM_NIGHTLY_STEPS:-linux,services}"
keep_days="${STREAM_NIGHTLY_KEEP_DAYS:-30}"

fail_start() {
  echo "nightly.sh: $1" >&2
  exit 2
}

mkdir -p "$out" || fail_start "cannot make the log folder $out"
case ",$steps," in
  *,linux,* | *,services,*) ;;
  *) fail_start "no step to run in STREAM_NIGHTLY_STEPS=$steps (want linux, services or both)" ;;
esac

# One run at a time: the lock is a folder with the holder's process id.
lock="$out/.lock"
if ! mkdir "$lock" 2>/dev/null; then
  holder="$(cat "$lock/pid" 2>/dev/null || true)"
  if [ -n "$holder" ] && kill -0 "$holder" 2>/dev/null; then
    echo "nightly.sh: run $holder is still going (lock $lock)" >&2
    exit 3
  fi
  rm -rf "$lock"
  mkdir "$lock" || fail_start "cannot take the lock $lock"
fi
echo $$ >"$lock/pid"

stamp="$(date +%Y-%m-%dT%H%M%S)"
log="$out/$stamp-running.log"
work=""
cleanup() {
  if [ -n "$work" ] && [ -d "$work" ]; then
    git -C "$root" worktree remove --force "$work" >/dev/null 2>&1 || rm -rf "$work"
    git -C "$root" worktree prune >/dev/null 2>&1 || true
  fi
  rm -rf "$lock"
}
trap cleanup EXIT

note() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*" >>"$log"; }

: >"$log"
note "nightly.sh on $(uname -sm), log folder $out"
notes=""

# Choose what to test.
src="$root"
commit="$(git -C "$root" rev-parse --short HEAD 2>/dev/null || echo unknown)"
if [ "$ref" != . ]; then
  if [ "${STREAM_NIGHTLY_FETCH:-1}" = 1 ]; then
    if ! git -C "$root" fetch --quiet >>"$log" 2>&1; then
      note "git fetch failed; testing $ref as it was last fetched"
      notes=", fetch failed"
    fi
  fi
  if ! commit="$(git -C "$root" rev-parse --short "$ref^{commit}" 2>>"$log")"; then
    fail_start "no commit $ref (see $log)"
  fi
  # The work folder is under the log folder, not the system temp folder:
  # podman on macOS shares the home folder with its machine.
  work="$out/.work-$stamp"
  if ! git -C "$root" worktree add --quiet --detach "$work" "$commit" >>"$log" 2>&1; then
    fail_start "cannot check out $commit (see $log)"
  fi
  src="$work"
  note "testing $ref at $commit, $(git -C "$work" log -1 --format='%cI %s')"
else
  note "testing the files of $root as they are, at $commit"
  if [ -n "$(git -C "$root" status --porcelain 2>/dev/null)" ]; then
    notes=", uncommitted changes"
  fi
fi

# podman on macOS runs in a machine that may be stopped after a restart.
engine="${CONTAINER_ENGINE:-}"
if [ -z "$engine" ] && command -v podman >/dev/null 2>&1; then
  engine=podman
fi
if [ "$engine" = podman ] && [ "$(uname -s)" = Darwin ] && ! podman info >/dev/null 2>&1; then
  note "podman cannot reach its machine; starting it"
  podman machine start >>"$log" 2>&1 || note "podman machine start failed"
fi

seconds_text() { printf '%dm%02ds' $(($1 / 60)) $(($1 % 60)); }

result="pass"
parts=()
run_step() {
  local name="$1" script="$2" began status took
  note "== $name: bash $script"
  began=$(date +%s)
  (cd "$src" && bash "$script") >>"$log" 2>&1
  status=$?
  took=$(($(date +%s) - began))
  if [ "$status" -eq 0 ]; then
    note "== $name passed in $(seconds_text "$took")"
    parts+=("$name pass $(seconds_text "$took")")
  else
    note "== $name failed with exit status $status after $(seconds_text "$took")"
    parts+=("$name FAIL $(seconds_text "$took")")
    result="fail"
  fi
}
if [[ ",$steps," == *,linux,* ]]; then
  run_step linux scripts/test-linux.sh
fi
if [[ ",$steps," == *,services,* ]]; then
  run_step services scripts/test-services.sh
fi

final="$out/$stamp-$commit-$result.log"
mv "$log" "$final"
log="$final"

# Delete the logs of passed runs older than keep_days. A failed run's log
# stays until someone deletes it.
find "$out" -maxdepth 1 -name '*-pass.log' -mtime +"$keep_days" -delete 2>/dev/null || true

joined="$(printf '%s, ' "${parts[@]}")"
summary="stream nightly $stamp $commit: $(echo "$result" | tr '[:lower:]' '[:upper:]') (${joined%, }$notes) $final"
echo "$summary" >>"$out/history.txt"
echo "$summary"
[ "$result" = pass ]
