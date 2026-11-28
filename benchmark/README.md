# Local Apples-to-Apples Benchmark: ES Native KNN vs. ES + `redis_knn` (Standalone Redis HNSW)

This directory contains a self-contained, reproducible local performance benchmark comparing:

1. **Elasticsearch Native KNN (`es_knn`):**
   - `dense_vector` (`element_type: float`, `index_options.type: hnsw`, `similarity: cosine`)
   - Queried with Elasticsearch's native `knn` query (`num_candidates = ef_search`)
   - Full hardware acceleration enabled: Lucene Panama Vector API (AVX-512/AVX2 + FMA) and Elasticsearch's native C++ `libvec.so` SIMD library
2. **Elasticsearch + `redis_knn` Plugin + 1-Node Standalone Redis HNSW (`redis_knn`):**
   - Elasticsearch index with **no `dense_vector`** (only `ext_id: long` + lexical/filter fields)
   - Paired with a 1-node standalone open-source Redis 8.4.0 (`redis:8.4.0`) container running RediSearch HNSW (`TYPE FLOAT32`, `DISTANCE_METRIC COSINE`)
   - Queried through `redis_knn` → `RedisEventLoop` (striped multiplexed/auto-pipelined NIO) → Murmur3 shard partitioning → `RedisSliceQuery` (Lucene BKD `PointValues.intersect`)

---

## Apples-to-Apples Parity Guarantees

Every parameter is matched across both engines so neither side gets an unfair shortcut:

| Dimension | `es_knn` (Native ES) | `redis_knn` (ES + Standalone Redis) |
|---|---|---|
| **Dataset** | Deterministic seed, clustered unit-normalized `FLOAT32` embeddings ($\sigma = 0.75/\sqrt{D}$), identical text/category/price fields | Exact same documents & vectors |
| **Vector Precision** | Unquantized `FLOAT32` (`element_type: float`, `index_options.type: hnsw` — explicitly disables ES's default quantization) | Unquantized `FLOAT32` (`TYPE FLOAT32`) |
| **Distance Metric** | `cosine` | `COSINE` (converted to exact ES score) |
| **HNSW Construction** | `m = 16`, `ef_construction = 200` | `M 16`, `EF_CONSTRUCTION 200` |
| **HNSW Search Width** | `num_candidates = ef_search` (default `100`) | `EF_RUNTIME = ef_search` (default `100`) |
| **Segment / Graph Count** | `forcemerge?max_num_segments=1` (1 clean HNSW graph per shard) | 1 in-memory HNSW graph |
| **ES Shard Count** | Same `number_of_shards` (default `1`, configurable via `--shards`), `number_of_replicas: 0` | Same `number_of_shards`, `number_of_replicas: 0` |
| **Response Payload** | `"_source": ["ext_id", "title", "category", "price"]` (excludes raw vector array from JSON responses) | Exact same `"_source"` projection |
| **Request Cache** | `index.requests.cache.enable: false` | `index.requests.cache.enable: false` |
| **Compute & Memory** | Real Elasticsearch node (`Netty4Plugin` + `RedisKnnPlugin`), `node.processors=4`, `-Xms4g -Xmx4g`, AVX-512 + `libvec.so` | Docker `redis:8.4.0`, `--cpus=4`, `--memory=4g`, `--io-threads 4`, `--search-workers 4`, `--save "" --appendonly no` |
| **Client & Warmup** | Real HTTP/1.1 keep-alive against ES REST endpoint, pre-built JSON bodies, global JIT + per-scenario warmup | Identical HTTP/1.1 client & warmup |
| **Correctness Gate** | Exact brute-force ground-truth `Recall@10` + `max \|score_es - score_redis\|` + zero `phase_failures` assertion | Exact same verification |

---

## Quick Start

### One-Command Local Run (Recommended)

Requires Docker, JDK 25 (auto-detected from `~/.gradle/jdks` if `JAVA_HOME` is unset), and an Elasticsearch source checkout with this repository linked at `<elasticsearch>/plugins/redis-knn`.

From the `elasticsearch-redis-knn` repository root (set `ES_REPO_ROOT=/path/to/elasticsearch` if cloned outside the Elasticsearch checkout):

```bash
ES_REPO_ROOT=/path/to/elasticsearch ./benchmark/run-benchmark.sh
```

*(If this repository is already checked out at `<elasticsearch>/plugins/redis-knn`, `ES_REPO_ROOT` is auto-detected and can be omitted.)*

This script:
1. Starts a clean 1-node standalone `redis:8.4.0` container on `127.0.0.1:16379` (pinned to 4 CPUs / 4 GiB).
2. Launches a real local Elasticsearch node with `Netty4Plugin` + `RedisKnnPlugin` (4 processors, 4 GiB heap, AVX-512 + `libvec.so` SIMD).
3. Indexes identical datasets into `bench_es_knn`, `bench_redis_knn`, and Redis `redis_bench`.
4. Verifies exact brute-force ground-truth **Recall@10** and **score parity**.
5. Runs all 4 scenarios across concurrency levels (`1` and `8` by default), prints a Markdown table, writes JSON results to `benchmark/results/latest.json`, and stops the Redis container on exit.

### Common Customizations

```bash
# Larger 100k dataset, 768d embeddings, 4 ES shards (exercises Murmur3 shard partitioning), concurrency 1/4/8/16
./benchmark/run-benchmark.sh \
  --docs=100000 \
  --dims=768 \
  --shards=4 \
  --ef-search=100 \
  --concurrency=1,4,8,16 \
  --measure-iters=600

# Quick 10k smoke benchmark
./benchmark/run-benchmark.sh \
  --docs=10000 \
  --warmup-iters=30 \
  --measure-iters=200

# Run against your own already-running Elasticsearch + Redis endpoints
./benchmark/run-benchmark.sh \
  --external-redis \
  --redis-host=127.0.0.1 \
  --redis-port=6379 \
  --es-url=http://127.0.0.1:9200
```

You can also start Redis separately via Docker Compose:

```bash
docker compose -f benchmark/docker-compose.yml up -d
(cd "${ES_REPO_ROOT:-/path/to/elasticsearch}" && ./gradlew :plugins:redis-knn:runLocalBenchmark -PbenchArgs="--docs=50000 --dims=384 --redis-port=16379")
```

- `--es-processors=<N>` (default `4`): sets both Elasticsearch `node.processors` and the standalone Docker Redis CPU/worker budget (`REDIS_BENCH_CPUS`, `--cpus`, `--io-threads`, `--search-workers`) when invoked via `run-benchmark.sh`.
- `--min-recall=<float>` (default `0.70`) and `--max-score-delta=<float>` (default `1e-4`): enforce the correctness gate on Recall@10 and `max |score_es - score_redis|` before timed runs start.

### Benchmark Output

When executed, the runner prints:
- Indexing time, force-merge time, Elasticsearch index disk size, and Redis memory usage (`used_memory` / `RSS`).
- Exact brute-force ground-truth `Recall@10` for both engines and `max |score_es - score_redis|` across overlapping hits.
- A Markdown comparison table of QPS and latency (`avg`, `p50`, `p95`, `p99`, `max`) across all 4 scenarios (`Pure KNN`, `High-K KNN`, `Filtered KNN`, `Hybrid BM25+KNN+Aggs+Rescore`) and configured concurrency levels.
- A machine-readable JSON report at `benchmark/results/latest.json` (or `--output-json=<path>`).

