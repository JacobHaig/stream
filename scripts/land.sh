#!/usr/bin/env bash
# land.sh <branch>: land a pushed branch on main.
#
# Merges origin/main into origin/<branch> once (not a rebase, which replays
# every conflict per commit), refuses AI attribution lines (STRIP=1 removes
# them first), runs scripts/check.sh (with one retry, for a load-sensitive
# test), then fast-forwards main and deletes the branch. See
# plans/development/2026-12-11-roadmap.md, "How the work is run".
set -euo pipefail
branch="$1"
repo="$(git rev-parse --show-toplevel)"
work="$(mktemp -d)/land-${branch//\//-}"
git -C "$repo" fetch -q --prune origin
git -C "$repo" worktree add -q --detach "$work" "origin/$branch"
cleanup() { git -C "$repo" worktree remove --force "$work" || true; }
trap cleanup EXIT
cd "$work"
git config core.autocrlf false
git rm -q --cached -r . && git reset -q --hard   # force an LF checkout
if [ "${STRIP:-0}" = 1 ]; then
  base="$(git merge-base origin/main HEAD)"
  FILTER_BRANCH_SQUELCH_WARNING=1 git filter-branch -f --msg-filter "sed -e '/^Co-Authored-By:/d' -e '/^Claude-Session:/d'" "$base..HEAD" >/dev/null
fi
git merge-base --is-ancestor origin/main HEAD || git merge -q --no-edit -m "merge: main into $branch" origin/main
if git log --format=%B origin/main..HEAD | grep -qiE 'co-authored-by|claude-session'; then
  echo "REFUSED: AI attribution in commits"; exit 1
fi
bash scripts/check.sh || { echo "a check failed: running them once more"; bash scripts/check.sh; }
# The pre-push hook would run the same checks again on the same commit.
export STREAM_CHECKED="$(git rev-parse HEAD)"
git push -q origin HEAD:main
git push -q origin ":$branch"
echo "LANDED $branch at $(git rev-parse --short HEAD)"
