#!/usr/bin/env bash
# test-linux.sh: run the static checks and every test with the race
# detector on Linux, in a golang container, from any machine that has podman
# or docker.
#
# The repository is mounted read-only, so a test that writes into the source
# tree fails here. The module and build caches live in named volumes
# (stream-linux-gomod and stream-linux-gocache), so a second run does not
# download or compile everything again. The tests run as an ordinary user,
# not as root, because root ignores file permissions and some tests check
# that a permission is refused.
#
# Usage:
#   bash scripts/test-linux.sh                 every check and every test
#   bash scripts/test-linux.sh ./storage/...   the checks, then these packages only
#
# Settings (environment variables):
#   CONTAINER_ENGINE   podman or docker (default: podman if it is installed)
#   STREAM_LINUX_IMAGE the image (default docker.io/library/golang:1.27-bookworm)
#   STREAM_LINUX_P     packages tested at once, go test -p (default 2; the
#                      race detector needs about 1 GiB for each)
#   STREAM_LINUX_SKIP_CHECKS=1  skip gofmt, vet, short names and the build
#
# Remove the cache volumes with:
#   podman volume rm stream-linux-gomod stream-linux-gocache
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"

engine="${CONTAINER_ENGINE:-}"
if [ -z "$engine" ]; then
  if command -v podman >/dev/null 2>&1; then
    engine=podman
  elif command -v docker >/dev/null 2>&1; then
    engine=docker
  else
    echo "test-linux.sh: install podman or docker" >&2
    exit 2
  fi
fi
image="${STREAM_LINUX_IMAGE:-docker.io/library/golang:1.27-bookworm}"
parallel="${STREAM_LINUX_P:-2}"
skip_checks="${STREAM_LINUX_SKIP_CHECKS:-0}"
packages=("$@")
if [ ${#packages[@]} -eq 0 ]; then
  packages=(./...)
fi

# The script that runs in the container. It runs as root only to give the
# cache volumes to the test user, and then drops to that user.
inner=$(cat <<'EOF'
set -euo pipefail
mkdir -p /cache/mod /cache/build /tmp/home
chown -R 1000:1000 /cache /tmp/home
exec setpriv --reuid=1000 --regid=1000 --clear-groups env HOME=/tmp/home bash -c '
set -euo pipefail
cd /src
step() { printf "\n== %s\n" "$1"; }
go version
uname -sm
if [ "$SKIP_CHECKS" != 1 ]; then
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
  step "approved connector dependencies"
  bash scripts/check-modules.sh
fi
step "tests with the race detector"
go test -race -timeout 60m -p "$PARALLEL" "$@"
printf "\nAll Linux checks passed.\n"
' bash "$@"
EOF
)

echo "test-linux.sh: $engine run $image (packages: ${packages[*]})"
exec "$engine" run --rm \
  -v "$root":/src:ro \
  -v stream-linux-gomod:/cache/mod \
  -v stream-linux-gocache:/cache/build \
  -e GOMODCACHE=/cache/mod \
  -e GOCACHE=/cache/build \
  -e GOFLAGS=-buildvcs=false \
  -e GOTOOLCHAIN=local \
  -e SKIP_CHECKS="$skip_checks" \
  -e PARALLEL="$parallel" \
  "$image" bash -c "$inner" bash "${packages[@]}"
