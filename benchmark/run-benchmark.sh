#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

REDIS_IMAGE="${REDIS_IMAGE:-redis:8.4.0}"
REDIS_BENCH_PORT="${REDIS_BENCH_PORT:-16379}"
REDIS_BENCH_CPUS="${REDIS_BENCH_CPUS:-4}"
REDIS_BENCH_MEMORY="${REDIS_BENCH_MEMORY:-4g}"
BENCH_HEAP="${BENCH_HEAP:-4g}"
EXTERNAL_REDIS=false
KEEP_REDIS=false
BENCH_ARGS=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --external-redis)
      EXTERNAL_REDIS=true
      shift
      ;;
    --keep-redis)
      KEEP_REDIS=true
      shift
      ;;
    --redis-port=*)
      REDIS_BENCH_PORT="${1#*=}"
      BENCH_ARGS+=("$1")
      shift
      ;;
    --redis-port)
      REDIS_BENCH_PORT="$2"
      BENCH_ARGS+=("$1" "$2")
      shift 2
      ;;
    --es-processors=*)
      REDIS_BENCH_CPUS="${1#*=}"
      BENCH_ARGS+=("$1")
      shift
      ;;
    --es-processors)
      REDIS_BENCH_CPUS="$2"
      BENCH_ARGS+=("$1" "$2")
      shift 2
      ;;
    --bench-heap=*)
      BENCH_HEAP="${1#*=}"
      shift
      ;;
    --bench-heap)
      BENCH_HEAP="$2"
      shift 2
      ;;
    *)
      BENCH_ARGS+=("$1")
      shift
      ;;
  esac
done

# Ensure JAVA_HOME points to JDK 25 if not already set
if [[ -z "${JAVA_HOME:-}" ]]; then
  JDK25_CANDIDATE="$(find "${HOME}/.gradle/jdks" -maxdepth 1 -type d -name '*25*' 2>/dev/null | head -n 1 || true)"
  if [[ -n "${JDK25_CANDIDATE}" ]]; then
    export JAVA_HOME="${JDK25_CANDIDATE}"
  fi
fi

# Ensure --redis-port and --es-processors defaults match Docker Redis config
HAS_REDIS_PORT=false
HAS_ES_PROCS=false
HAS_OUTPUT_JSON=false
for a in "${BENCH_ARGS[@]:-}"; do
  [[ "$a" == --redis-port* ]] && HAS_REDIS_PORT=true
  [[ "$a" == --es-processors* ]] && HAS_ES_PROCS=true
  [[ "$a" == --output-json* ]] && HAS_OUTPUT_JSON=true
done
if [[ "${HAS_REDIS_PORT}" == "false" ]]; then
  BENCH_ARGS+=("--redis-port=${REDIS_BENCH_PORT}")
fi
if [[ "${HAS_ES_PROCS}" == "false" ]]; then
  BENCH_ARGS+=("--es-processors=${REDIS_BENCH_CPUS}")
fi
if [[ "${HAS_OUTPUT_JSON}" == "false" ]]; then
  mkdir -p "${SCRIPT_DIR}/results"
  BENCH_ARGS+=("--output-json=${SCRIPT_DIR}/results/latest.json")
fi

CONTAINER_NAME="redis-knn-bench-${REDIS_BENCH_PORT}"
STARTED_CONTAINER=false

cleanup() {
  if [[ "${STARTED_CONTAINER}" == "true" && "${KEEP_REDIS}" == "false" ]]; then
    echo "Stopping standalone Redis container [${CONTAINER_NAME}]..."
    docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [[ "${EXTERNAL_REDIS}" == "false" ]]; then
  docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
  echo "Starting 1-node standalone Redis (${REDIS_IMAGE}, cpus=${REDIS_BENCH_CPUS}, search-workers=${REDIS_BENCH_CPUS}, io-threads=${REDIS_BENCH_CPUS}, memory=${REDIS_BENCH_MEMORY}) on 127.0.0.1:${REDIS_BENCH_PORT}..."
  docker run -d --rm \
    --name "${CONTAINER_NAME}" \
    -p "127.0.0.1:${REDIS_BENCH_PORT}:6379" \
    --cpus="${REDIS_BENCH_CPUS}" \
    --memory="${REDIS_BENCH_MEMORY}" \
    "${REDIS_IMAGE}" \
    redis-server \
      --save "" \
      --appendonly no \
      --io-threads "${REDIS_BENCH_CPUS}" \
      --search-workers "${REDIS_BENCH_CPUS}" \
      --maxmemory "${REDIS_BENCH_MEMORY}" \
      --maxmemory-policy noeviction >/dev/null
  STARTED_CONTAINER=true

  for _ in $(seq 1 30); do
    if docker exec "${CONTAINER_NAME}" redis-cli PING 2>/dev/null | grep -q PONG; then
      break
    fi
    sleep 0.5
  done
  docker exec "${CONTAINER_NAME}" redis-cli FT._LIST >/dev/null
  echo "Standalone Redis with RediSearch is ready."
fi

cd "${REPO_ROOT}"
./gradlew :plugins:redis-knn:runLocalBenchmark \
  -PbenchHeap="${BENCH_HEAP}" \
  -PbenchArgs="${BENCH_ARGS[*]}"
