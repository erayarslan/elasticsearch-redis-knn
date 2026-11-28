#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PLUGIN_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="${ES_REPO_ROOT:-$(cd "${SCRIPT_DIR}/../../.." && pwd)}"

if [[ ! -x "${REPO_ROOT}/gradlew" ]]; then
  echo "ERROR: Cannot find executable gradlew at [${REPO_ROOT}/gradlew]." >&2
  echo "Set ES_REPO_ROOT=/path/to/elasticsearch (with this repo linked at <elasticsearch>/plugins/redis-knn)." >&2
  exit 1
fi
if [[ ! -f "${REPO_ROOT}/plugins/redis-knn/build.gradle" ]]; then
  echo "ERROR: [${REPO_ROOT}/plugins/redis-knn/build.gradle] not found." >&2
  echo "Link this repository into your Elasticsearch checkout first:" >&2
  echo "  ln -s \"${PLUGIN_ROOT}\" \"${REPO_ROOT}/plugins/redis-knn\"" >&2
  exit 1
fi

REDIS_IMAGE="${REDIS_IMAGE:-redis:8.4.0}"
REDIS_BENCH_PORT="${REDIS_BENCH_PORT:-16379}"
REDIS_BENCH_CPUS="${REDIS_BENCH_CPUS:-4}"
REDIS_BENCH_MEMORY="${REDIS_BENCH_MEMORY:-4g}"
BENCH_HEAP="${BENCH_HEAP:-4g}"
EXTERNAL_REDIS=false
KEEP_REDIS=false
BENCH_ARGS=()

require_value() {
  if [[ "$2" -lt 2 ]]; then
    echo "ERROR: Option [$1] requires a value." >&2
    exit 1
  fi
}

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
      require_value "$1" "$#"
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
      require_value "$1" "$#"
      REDIS_BENCH_CPUS="$2"
      BENCH_ARGS+=("$1" "$2")
      shift 2
      ;;
    --bench-heap=*)
      BENCH_HEAP="${1#*=}"
      shift
      ;;
    --bench-heap)
      require_value "$1" "$#"
      BENCH_HEAP="$2"
      shift 2
      ;;
    *)
      BENCH_ARGS+=("$1")
      shift
      ;;
  esac
done

# Ensure JAVA_HOME points to JDK 25 if not already set (supports Linux and macOS Contents/Home layout)
if [[ -z "${JAVA_HOME:-}" ]]; then
  JDK25_CANDIDATE="$(find "${HOME}/.gradle/jdks" -maxdepth 1 -type d -name '*25*' 2>/dev/null | head -n 1 || true)"
  if [[ -n "${JDK25_CANDIDATE}" ]]; then
    if [[ -d "${JDK25_CANDIDATE}/Contents/Home" ]]; then
      export JAVA_HOME="${JDK25_CANDIDATE}/Contents/Home"
    else
      export JAVA_HOME="${JDK25_CANDIDATE}"
    fi
  fi
fi

# Ensure --redis-port, --es-processors, and --output-json defaults match Docker Redis config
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
ARGS_FILE="$(mktemp "${TMPDIR:-/tmp}/redis-knn-bench-args.XXXXXX")"

cleanup() {
  rm -f "${ARGS_FILE}" >/dev/null 2>&1 || true
  if [[ "${STARTED_CONTAINER}" == "true" && "${KEEP_REDIS}" == "false" ]]; then
    STARTED_CONTAINER=false
    echo "Stopping standalone Redis container [${CONTAINER_NAME}]..."
    docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT INT TERM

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

  REDIS_READY=false
  for _ in $(seq 1 30); do
    if docker exec "${CONTAINER_NAME}" redis-cli PING 2>/dev/null | grep -q PONG; then
      REDIS_READY=true
      break
    fi
    sleep 0.5
  done
  if [[ "${REDIS_READY}" != "true" ]]; then
    echo "ERROR: Standalone Redis container [${CONTAINER_NAME}] did not become ready within 15s." >&2
    docker logs "${CONTAINER_NAME}" >&2 || true
    exit 1
  fi
  FT_LIST_OUT="$(docker exec "${CONTAINER_NAME}" redis-cli FT._LIST 2>&1 || true)"
  if [[ "${FT_LIST_OUT}" == *ERR* || "${FT_LIST_OUT}" == *"(error)"* ]]; then
    echo "ERROR: RediSearch module is unavailable in [${CONTAINER_NAME}]: ${FT_LIST_OUT}" >&2
    exit 1
  fi
  echo "Standalone Redis with RediSearch is ready."
fi

printf '%s\n' "${BENCH_ARGS[@]}" > "${ARGS_FILE}"

cd "${REPO_ROOT}"
./gradlew :plugins:redis-knn:runLocalBenchmark \
  -PbenchHeap="${BENCH_HEAP}" \
  -PbenchArgsFile="${ARGS_FILE}"
