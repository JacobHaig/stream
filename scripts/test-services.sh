#!/usr/bin/env bash
# test-services.sh: run the connector tests against real services in
# containers, and remove the containers at the end.
#
#   MinIO     the S3 API: the storage contract, conditional writes, a lost
#             answer to a commit write, and the engine's crash tests with
#             tables and checkpoints in S3, the Delta copy and reader
#   Azurite   Azure Blob storage: the Bucket contract and the Delta copy
#             and reader as on MinIO (Azurite has no DFS
#             endpoint, so List Paths is not tested; see
#             storage/adls/service_test.go)
#   Redpanda  the Kafka API: epochs cut by records and bytes, replays after
#             a crash, reads in pieces, a replaced topic, the engine's crash
#             tests reading Kafka, and the kafka-raw-first example (which
#             writes through Redpanda's HTTP proxy)
#
# The tests are Go tests with the integration build tag, named TestService*.
# They are skipped when their service is not set, so a plain `go test ./...`
# never needs these containers.
#
# Usage:
#   bash scripts/test-services.sh               every service
#   STREAM_SERVICES=minio STREAM_DELTA_MINIO_READERS=1 bash scripts/test-services.sh  # needs uv
#   STREAM_SERVICES=minio,redpanda bash scripts/test-services.sh
#
# Settings (environment variables):
#   CONTAINER_ENGINE   podman or docker (default: podman if it is installed)
#   STREAM_SERVICES    which services to start (default minio,azurite,redpanda)
#   STREAM_SERVICES_KEEP=1  leave the containers running at the end
#   STREAM_MINIO_IMAGE, STREAM_AZURITE_IMAGE, STREAM_REDPANDA_IMAGE
#   STREAM_MINIO_PORT (19000), STREAM_AZURITE_PORT (19010),
#   STREAM_REDPANDA_PORT (19092)   host ports, on 127.0.0.1 only
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

engine="${CONTAINER_ENGINE:-}"
if [ -z "$engine" ]; then
  if command -v podman >/dev/null 2>&1; then
    engine=podman
  elif command -v docker >/dev/null 2>&1; then
    engine=docker
  else
    echo "test-services.sh: install podman or docker" >&2
    exit 2
  fi
fi
services=",${STREAM_SERVICES:-minio,azurite,redpanda},"
minio_image="${STREAM_MINIO_IMAGE:-docker.io/minio/minio:latest}"
azurite_image="${STREAM_AZURITE_IMAGE:-mcr.microsoft.com/azure-storage/azurite:latest}"
redpanda_image="${STREAM_REDPANDA_IMAGE:-docker.io/redpandadata/redpanda:latest}"
minio_port="${STREAM_MINIO_PORT:-19000}"
azurite_port="${STREAM_AZURITE_PORT:-19010}"
redpanda_port="${STREAM_REDPANDA_PORT:-19092}"
redpanda_proxy_port="${STREAM_REDPANDA_PROXY_PORT:-18082}"
suffix="$$"
containers=()
last=""

reader_case=
cleanup() {
  if [ -n "$reader_case" ]; then rm -rf "$reader_case"; fi
  if [ "${STREAM_SERVICES_KEEP:-0}" = 1 ]; then
    echo "test-services.sh: leaving ${containers[*]:-nothing} running"
    return
  fi
  for name in "${containers[@]}"; do
    "$engine" rm -f "$name" >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT

wants() { [[ "$services" == *",$1,"* ]]; }

port_free() {
  ! (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null
}

start() {
  local name="$1" port="$2"
  shift 2
  if ! port_free "$port"; then
    echo "test-services.sh: port $port is in use; set another with the STREAM_*_PORT variables" >&2
    exit 2
  fi
  containers+=("$name")
  last="$name"
  "$engine" run -d --rm --name "$name" "$@" >/dev/null
}

# wait_for runs a command until it succeeds, for at most 90 seconds.
wait_for() {
  local what="$1"
  shift
  for _ in $(seq 1 180); do
    if "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "test-services.sh: $what did not start" >&2
  "$engine" logs "$last" 2>&1 | tail -20 >&2 || true
  exit 1
}

packages=()
if wants minio; then
  export AWS_ACCESS_KEY_ID=streamtest AWS_SECRET_ACCESS_KEY=streamtest-secret AWS_REGION=us-east-1
  start "stream-it-minio-$suffix" "$minio_port" -p "127.0.0.1:$minio_port:9000" \
    -e MINIO_ROOT_USER="$AWS_ACCESS_KEY_ID" -e MINIO_ROOT_PASSWORD="$AWS_SECRET_ACCESS_KEY" \
    "$minio_image" server /data
  wait_for MinIO curl -fsS "http://127.0.0.1:$minio_port/minio/health/live"
  export STREAM_S3_TEST_ENDPOINT="http://127.0.0.1:$minio_port" STREAM_S3_TEST_BUCKET=stream-test
  wait_for "the MinIO bucket" curl -fsS -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" \
    --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" "$STREAM_S3_TEST_ENDPOINT/$STREAM_S3_TEST_BUCKET"
  packages+=(./storage/s3/)
  if [ "${STREAM_DELTA_MINIO_READERS:-0}" = 1 ]; then
    reader_case=$(mktemp -d /tmp/stream-minio-readers.XXXXXX)
    export STREAM_DELTA_MINIO_CASE="$reader_case"
  fi
fi
if wants azurite; then
  start "stream-it-azurite-$suffix" "$azurite_port" -p "127.0.0.1:$azurite_port:10000" \
    "$azurite_image" azurite-blob --blobHost 0.0.0.0 --blobPort 10000 --skipApiVersionCheck --inMemoryPersistence
  wait_for Azurite curl -sS -o /dev/null "http://127.0.0.1:$azurite_port/"
  export STREAM_AZURITE_ENDPOINT="http://127.0.0.1:$azurite_port"
  packages+=(./storage/adls/)
fi
if wants redpanda; then
  if ! port_free "$redpanda_proxy_port"; then
    echo "test-services.sh: port $redpanda_proxy_port is in use; set STREAM_REDPANDA_PROXY_PORT" >&2
    exit 2
  fi
  # Two listeners: the HTTP proxy inside the container reaches the broker
  # on the internal one, and the tests on the external one, whose port is
  # the same inside and out.
  start "stream-it-redpanda-$suffix" "$redpanda_port" -p "127.0.0.1:$redpanda_port:$redpanda_port" \
    -p "127.0.0.1:$redpanda_proxy_port:8082" \
    "$redpanda_image" redpanda start --mode dev-container --smp 1 --memory 1G --overprovisioned \
    --kafka-addr "internal://0.0.0.0:9092,external://0.0.0.0:$redpanda_port" \
    --advertise-kafka-addr "internal://127.0.0.1:9092,external://127.0.0.1:$redpanda_port" \
    --pandaproxy-addr 0.0.0.0:8082 --advertise-pandaproxy-addr "127.0.0.1:$redpanda_proxy_port"
  wait_for Redpanda "$engine" exec "stream-it-redpanda-$suffix" rpk cluster health --exit-when-healthy --watch=false
  wait_for "the Redpanda HTTP proxy" curl -fsS "http://127.0.0.1:$redpanda_proxy_port/topics"
  export STREAM_KAFKA_TEST_BROKERS="127.0.0.1:$redpanda_port"
  export STREAM_KAFKA_TEST_PROXY="http://127.0.0.1:$redpanda_proxy_port" STREAM_KAFKA_EXAMPLE_TOPIC=example-orders
  "$engine" exec "stream-it-redpanda-$suffix" rpk topic create "$STREAM_KAFKA_EXAMPLE_TOPIC" --partitions 3 >/dev/null
  packages+=(./source/kafka/ ./examples/kafka-raw-first/)
fi
if [ ${#packages[@]} -eq 0 ]; then
  echo "test-services.sh: no service chosen (STREAM_SERVICES=$STREAM_SERVICES)" >&2
  exit 2
fi
if wants minio || wants azurite; then
  packages+=(./source/delta/)
fi
# The engine's tests need MinIO, and Redpanda for the Kafka cases.
if wants minio; then
  packages+=(./engine/)
fi

echo "test-services.sh: services ready; testing ${packages[*]}"
go test -race -count=1 -tags integration -run 'TestService' -v -timeout 20m "${packages[@]}"
if [ -n "$reader_case" ]; then
  bash scripts/test-delta-readers.sh --minio
fi
