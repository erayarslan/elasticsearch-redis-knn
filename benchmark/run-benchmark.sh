#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PLUGIN_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.yml"

if [[ ! -x "${PLUGIN_ROOT}/gradlew" ]]; then
  echo "ERROR: Cannot find executable gradlew at [${PLUGIN_ROOT}/gradlew]." >&2
  exit 1
fi

export ES_IMAGE="${ES_IMAGE:-docker.elastic.co/elasticsearch/elasticsearch:9.2.1}"
export REDIS_IMAGE="${REDIS_IMAGE:-redis:8.4.0}"
export ES_HEAP_SIZE="${ES_HEAP_SIZE:-2g}"
export ES_MEM_LIMIT="${ES_MEM_LIMIT:-4g}"
export REDIS_MEM_LIMIT="${REDIS_MEM_LIMIT:-2g}"
export REDIS_CHANNELS_PER_NODE="${REDIS_CHANNELS_PER_NODE:-4}"
export REDIS_CLUSTER_SEARCH_MODE="${REDIS_CLUSTER_SEARCH_MODE:-coordinator}"
export ES1_PORT="${ES1_PORT:-19201}"
export ES2_PORT="${ES2_PORT:-19202}"
export ES3_PORT="${ES3_PORT:-19203}"
export REDIS1_PORT="${REDIS1_PORT:-16371}"
export REDIS2_PORT="${REDIS2_PORT:-16372}"
export REDIS3_PORT="${REDIS3_PORT:-16373}"

BENCH_HEAP="${BENCH_HEAP:-2g}"
EXTERNAL_CLUSTER=false
KEEP_CLUSTER=false
BENCH_ARGS=()

require_value() {
  if [[ "$2" -lt 2 ]]; then
    echo "ERROR: Option [$1] requires a value." >&2
    exit 1
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --external-cluster|--external-redis)
      EXTERNAL_CLUSTER=true
      shift
      ;;
    --keep-cluster|--keep-redis)
      KEEP_CLUSTER=true
      shift
      ;;
    --cpus-per-node=*)
      CPUS_PER_NODE="${1#*=}"
      shift
      ;;
    --cpus-per-node)
      require_value "$1" "$#"
      CPUS_PER_NODE="$2"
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

# Auto-detect host CPU count and assign disjoint CPUsets for fair apples-to-apples pinning
HOST_CPUS="$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 12)"
if [[ -z "${CPUS_PER_NODE:-}" ]]; then
  if [[ "${HOST_CPUS}" -ge 16 ]]; then
    CPUS_PER_NODE=2
  else
    CPUS_PER_NODE=1
  fi
fi
export CPUS_PER_NODE

allocate_cpuset() {
  local start="$1"
  local count="$2"
  local max="$3"
  local list=()
  for ((i = 0; i < count; i++)); do
    list+=("$(( (start + i) % max ))")
  done
  local IFS=,
  echo "${list[*]}"
}

export ES1_CPUSET="${ES1_CPUSET:-$(allocate_cpuset 0 "${CPUS_PER_NODE}" "${HOST_CPUS}")}"
export ES2_CPUSET="${ES2_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE)) "${CPUS_PER_NODE}" "${HOST_CPUS}")}"
export ES3_CPUSET="${ES3_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE * 2)) "${CPUS_PER_NODE}" "${HOST_CPUS}")}"
export REDIS1_CPUSET="${REDIS1_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE * 3)) "${CPUS_PER_NODE}" "${HOST_CPUS}")}"
export REDIS2_CPUSET="${REDIS2_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE * 4)) "${CPUS_PER_NODE}" "${HOST_CPUS}")}"
export REDIS3_CPUSET="${REDIS3_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE * 5)) "${CPUS_PER_NODE}" "${HOST_CPUS}")}"
DRIVER_CPU_START=$((CPUS_PER_NODE * 6))
DRIVER_CPU_COUNT=2
if [[ "${HOST_CPUS}" -ge $((DRIVER_CPU_START + 4)) ]]; then
  DRIVER_CPU_COUNT=4
fi
DRIVER_CPUSET="${DRIVER_CPUSET:-$(allocate_cpuset "${DRIVER_CPU_START}" "${DRIVER_CPU_COUNT}" "${HOST_CPUS}")}"

CPU_PIN_INFO="es=[${ES1_CPUSET}|${ES2_CPUSET}|${ES3_CPUSET}] redis=[${REDIS1_CPUSET}|${REDIS2_CPUSET}|${REDIS3_CPUSET}] driver=[${DRIVER_CPUSET}] (${CPUS_PER_NODE} CPU/node)"

# Auto-detect JDK 21+ if JAVA_HOME is not set (supports Linux and macOS Contents/Home layout)
if [[ -z "${JAVA_HOME:-}" ]]; then
  JDK_CANDIDATE="$(find "${HOME}/.jdks" "${HOME}/.gradle/jdks" -maxdepth 1 -type d \( -name '*21*' -o -name '*25*' \) 2>/dev/null | head -n 1 || true)"
  if [[ -n "${JDK_CANDIDATE}" ]]; then
    if [[ -d "${JDK_CANDIDATE}/Contents/Home" ]]; then
      export JAVA_HOME="${JDK_CANDIDATE}/Contents/Home"
    else
      export JAVA_HOME="${JDK_CANDIDATE}"
    fi
  fi
fi

# Fill default cluster endpoints, shard count, CPU pin label, and JSON output path
HAS_ES_URLS=false
HAS_REDIS_NODES=false
HAS_SHARDS=false
HAS_OUTPUT_JSON=false
for a in "${BENCH_ARGS[@]:-}"; do
  [[ "$a" == --es-urls* || "$a" == --es-url* ]] && HAS_ES_URLS=true
  [[ "$a" == --redis-nodes* || "$a" == --redis-host* ]] && HAS_REDIS_NODES=true
  [[ "$a" == --shards* ]] && HAS_SHARDS=true
  [[ "$a" == --output-json* ]] && HAS_OUTPUT_JSON=true
done
if [[ "${HAS_ES_URLS}" == "false" ]]; then
  BENCH_ARGS+=("--es-urls=http://127.0.0.1:${ES1_PORT},http://127.0.0.1:${ES2_PORT},http://127.0.0.1:${ES3_PORT}")
fi
if [[ "${HAS_REDIS_NODES}" == "false" ]]; then
  BENCH_ARGS+=("--redis-nodes=127.0.0.1:${REDIS1_PORT},127.0.0.1:${REDIS2_PORT},127.0.0.1:${REDIS3_PORT}")
fi
if [[ "${HAS_SHARDS}" == "false" ]]; then
  BENCH_ARGS+=("--shards=3")
fi
if [[ "${HAS_OUTPUT_JSON}" == "false" ]]; then
  mkdir -p "${SCRIPT_DIR}/results"
  BENCH_ARGS+=("--output-json=${SCRIPT_DIR}/results/latest.json")
fi
BENCH_ARGS+=("--es-processors=${CPUS_PER_NODE}")
BENCH_ARGS+=("--cpu-pin-info=${CPU_PIN_INFO}")

STARTED_COMPOSE=false
ARGS_FILE="$(mktemp "${TMPDIR:-/tmp}/redis-knn-bench-args.XXXXXX")"

cleanup() {
  rm -f "${ARGS_FILE}" >/dev/null 2>&1 || true
  if [[ "${STARTED_COMPOSE}" == "true" && "${KEEP_CLUSTER}" == "false" ]]; then
    STARTED_COMPOSE=false
    echo "Stopping 3-ES + 3-Redis Docker Compose benchmark stack..."
    docker compose -f "${COMPOSE_FILE}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT INT TERM

cd "${PLUGIN_ROOT}"

if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
  echo "Building redis-knn 9.2.1 plugin ZIP..."
  ./gradlew bundlePlugin -q

  echo "Starting CPU-pinned 3-ES (3 shards) + 3-Redis-master cluster via Docker Compose..."
  echo "  CPU Pinning: ${CPU_PIN_INFO}"
  docker compose -f "${COMPOSE_FILE}" down -v --remove-orphans >/dev/null 2>&1 || true
  STARTED_COMPOSE=true
  docker compose -f "${COMPOSE_FILE}" up -d --build --wait

  # Verify all 3 Elasticsearch nodes formed a green cluster
  ES_READY=false
  for _ in $(seq 1 60); do
    HEALTH="$(curl -sf "http://127.0.0.1:${ES1_PORT}/_cluster/health?wait_for_status=green&wait_for_nodes=3&timeout=2s" 2>/dev/null || true)"
    if [[ "${HEALTH}" == *'"status":"green"'* && "${HEALTH}" == *'"number_of_nodes":3'* ]]; then
      ES_READY=true
      break
    fi
    sleep 1
  done
  if [[ "${ES_READY}" != "true" ]]; then
    echo "ERROR: 3-node Elasticsearch cluster did not reach green status with 3 nodes." >&2
    docker compose -f "${COMPOSE_FILE}" logs --tail=80 >&2 || true
    exit 1
  fi
  echo "3-node Elasticsearch 9.2.1 cluster (with redis-knn) and 3-master Redis Cluster are ready."
fi

printf '%s\n' "${BENCH_ARGS[@]}" > "${ARGS_FILE}"

if command -v taskset >/dev/null 2>&1; then
  taskset -c "${DRIVER_CPUSET}" ./gradlew runLocalBenchmark \
    -PbenchHeap="${BENCH_HEAP}" \
    -PbenchArgsFile="${ARGS_FILE}"
else
  ./gradlew runLocalBenchmark \
    -PbenchHeap="${BENCH_HEAP}" \
    -PbenchArgsFile="${ARGS_FILE}"
fi
