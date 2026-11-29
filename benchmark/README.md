# Local Apples-to-Apples Benchmark: 3-Node ES Native KNN (3 Shards) vs. 3-Node ES + `redis_knn` (3 Standalone Redis 8 Shards HNSW)

This directory contains a self-contained, CPU-pinned Docker Compose benchmark comparing:

1. **3-Node Elasticsearch 9.2.1 Native KNN (`es_knn`):**
   - 3 Elasticsearch 9.2.1 containers (`es-node-1`, `es-node-2`, `es-node-3`), each pinned to dedicated CPUs via `cpuset`
   - `bench_es_knn` index with **3 primary shards** (`total_shards_per_node = 1`, exact 1 shard per ES node), `dense_vector` (`element_type: float`, `index_options.type: hnsw`, `similarity: cosine`)
   - Queried with Elasticsearch's native `knn` query (`num_candidates = ef_search`), round-robined across all 3 ES nodes
2. **3-Node Elasticsearch 9.2.1 + `redis_knn` Plugin + 3 Standalone Redis 8 Shards HNSW (`redis_knn`):**
   - Same 3 CPU-pinned Elasticsearch 9.2.1 containers with `redis-knn-9.2.1.zip` installed via `bin/elasticsearch-plugin install`
   - `bench_redis_knn` index with **3 primary shards** (`total_shards_per_node = 1`, **no `dense_vector`**, only `ext_id: long` + lexical/filter fields)
   - Paired with **3 independent standalone Redis 8.4.0 shards** (`redis-1`, `redis-2`, `redis-3`, `cluster-enabled no`), each pinned to its own disjoint `cpuset`, running RediSearch HNSW (`TYPE FLOAT32`, `DISTANCE_METRIC COSINE`)
   - Queried through `redis_knn` → parallel async NIO scatter-gather directly to all 3 Redis shards (`redis_knn.cluster.enabled: false`, zero Redis coordinator hop) → global top-`k` merge in `HitGatherer` → Murmur3 ES shard partitioning → `RedisSliceQuery` (Lucene BKD `PointValues.intersect`)

---

## Benchmark Parity, Topology & Resource Disclosure

Every HNSW algorithm parameter, dataset, sharding layout, and per-node resource limit is matched across both engines. Note the cluster-level resource topology modeled by this benchmark: **`es_knn`** runs on 3 Elasticsearch containers (`3 × CPUS_PER_NODE` total CPUs, `12 GiB` container RAM), whereas **`redis_knn`** models an **offloaded dedicated vector tier** using 3 Elasticsearch containers plus 3 standalone Redis shards (`6 × CPUS_PER_NODE` total CPUs, `18 GiB` total RAM; 2× total cluster CPUs / 1.5× total RAM, with per-node sizing matched).

| Dimension | `es_knn` (3-Node ES Native) | `redis_knn` (3-Node ES + 3 Standalone Redis 8 Shards) |
|---|---|---|
| **Dataset** | Deterministic seed, clustered unit-normalized `FLOAT32` embeddings ($\sigma = 0.75/\sqrt{D}$), identical text/category/price fields | Exact same documents & vectors |
| **Sharding Symmetry** | 3 ES nodes × 3 primary shards (`total_shards_per_node: 1`), `number_of_replicas: 0` | 3 ES nodes × 3 primary shards (`total_shards_per_node: 1`) + 3 independent standalone Redis shards (`cluster-enabled no`, CRC16-partitioned) |
| **Vector Precision** | Unquantized `FLOAT32` (`element_type: float`, `index_options.type: hnsw` — disables ES's default quantization) | Unquantized `FLOAT32` (`TYPE FLOAT32`) |
| **Distance Metric** | `cosine` | `COSINE` (converted to exact ES score) |
| **HNSW Construction** | `m = 16`, `ef_construction = 200` | `M 16`, `EF_CONSTRUCTION 200` |
| **HNSW Search Width** | Per-query `num_candidates = ef_search` (default `100`, `max(ef_search, k)` for High-K / Hybrid) | Matching per-query `ef_runtime` (`EF_RUNTIME`) + `hybrid_policy: batches` for 10% filtered KNN (filtered HNSW vs. filtered HNSW) |
| **Candidate ID Lookup** | Internal Lucene docIDs (no `_source` fetch for non-top-10 candidates) | `key_id_prefix: "doc:"` (`RETURN 1 __vec_dist`, parsing `ext_id` directly from Redis keys without per-candidate hash `HGET`s) |
| **Segment / Graph Count** | `forcemerge?max_num_segments=1` (1 clean HNSW graph per shard) | 1 in-memory HNSW graph per Redis shard |
| **Response Payload** | `"_source": ["ext_id", "title", "category", "price"]` (excludes raw vector array from JSON responses) | Exact same `"_source"` projection |
| **Request Cache** | `index.requests.cache.enable: false` | `index.requests.cache.enable: false` |
| **Per-Node & Disjoint CPU Pinning** | 3 ES nodes pinned via [docker-compose.cpuset.yml](docker-compose.cpuset.yml) (`CPUS_PER_NODE` each, `node.processors = CPUS_PER_NODE`, `4g` container RAM / `2g` heap; `6 CPUs / 12 GiB` total at 2 CPU/node) | Same 3 ES nodes + 3 standalone Redis shards pinned to disjoint `cpuset`s (`CPUS_PER_NODE` each, `--io-threads = CPUS_PER_NODE`, `--search-workers = CPUS_PER_NODE`, `2g` container RAM / `1700m` `--maxmemory`, `--save "" --appendonly no`; `12 CPUs / 18 GiB` total at 2 CPU/node) |
| **Load Driver Isolation** | Benchmark JVM pinned to separate CPUs via `taskset`, HTTP/1.1 keep-alive round-robined across all 3 ES nodes | Identical isolated HTTP/1.1 load driver & warmup |
| **Correctness Gate** | Exact brute-force ground-truth `Recall@10` + `max \|score_es - score_redis\|` + zero `X-Redis-Knn-Degraded` headers assertion | Exact same verification |

---

## Quick Start

### One-Command Local Run (Recommended)

Requires Docker (with Compose v2) and JDK 21+ (auto-detected from `~/.jdks` / `~/.gradle/jdks` if `JAVA_HOME` is unset):

```bash
./benchmark/run-benchmark.sh
```

This script:
1. Builds `build/distributions/redis-knn-9.2.1.zip` via `./gradlew bundlePlugin`.
2. Computes disjoint CPUsets for all 6 containers (3 ES + 3 Redis) plus the load generator.
3. Starts the CPU-pinned 3-ES + 3-standalone-Redis-shard stack via [benchmark/docker-compose.yml](docker-compose.yml) (installing `redis-knn-9.2.1.zip` into the official `elasticsearch:9.2.1` image via [benchmark/Dockerfile.elasticsearch](Dockerfile.elasticsearch)).
4. Indexes identical datasets into `bench_es_knn` (3 shards), `bench_redis_knn` (3 shards), and all 3 standalone Redis shards (`redis_bench`).
5. Verifies exact brute-force ground-truth **Recall@10** and **score parity**.
6. Runs all 5 scenarios across concurrency levels (`1` and `8` by default) round-robined across all 3 ES nodes, prints a Markdown table, writes JSON results to `benchmark/results/latest.json`, and tears down the Docker Compose stack on exit.

### Common Customizations

```bash
# Larger 100k dataset, 768d embeddings, concurrency 1/4/8/16, 2 CPUs pinned per node
./benchmark/run-benchmark.sh \
  --cpus-per-node=2 \
  --docs=100000 \
  --dims=768 \
  --ef-search=100 \
  --concurrency=1,4,8,16 \
  --measure-iters=600

# Quick 10k smoke benchmark
./benchmark/run-benchmark.sh \
  --docs=10000 \
  --warmup-iters=30 \
  --measure-iters=200

# Keep the 3-ES + 3-Redis Docker Compose stack running after the benchmark finishes
./benchmark/run-benchmark.sh --keep-cluster

# Run against your own already-running 3-node ES + 3 standalone Redis shards (or Redis Cluster)
./benchmark/run-benchmark.sh \
  --external-cluster \
  --es-urls=http://127.0.0.1:19201,http://127.0.0.1:19202,http://127.0.0.1:19203 \
  --redis-nodes=127.0.0.1:16371,127.0.0.1:16372,127.0.0.1:16373
```

You can also manage the Docker Compose stack manually:

```bash
./gradlew bundlePlugin
docker compose -f benchmark/docker-compose.yml build es-node-1
docker compose -f benchmark/docker-compose.yml up -d --no-build --wait
./gradlew runLocalBenchmark -PbenchArgs="--docs=50000 --dims=384 --shards=3 --es-urls=http://127.0.0.1:19201,http://127.0.0.1:19202,http://127.0.0.1:19203 --redis-nodes=127.0.0.1:16371,127.0.0.1:16372,127.0.0.1:16373"
docker compose -f benchmark/docker-compose.yml down -v
```

- `--cpus-per-node=<N>`: sets `CPUS_PER_NODE` (container CPU limit, `cpuset` width, ES `node.processors`, Redis `--io-threads` and `--search-workers`). Override individual CPUsets via `ES1_CPUSET`..`ES3_CPUSET`, `REDIS1_CPUSET`..`REDIS3_CPUSET`, and `DRIVER_CPUSET`.
- `--min-recall=<float>` (default `0.70`) and `--max-score-delta=<float>` (default `1e-4`): enforce the correctness gate on Recall@10 and `max |score_es - score_redis|` before timed runs start.

### Benchmark Output

When executed, the runner prints:
- Indexing time, force-merge time, total 3-shard Elasticsearch index disk size, and total 3-shard Redis memory usage (`used_memory` / `RSS`).
- Exact brute-force ground-truth `Recall@10` for both engines and `max |score_es - score_redis|` across overlapping hits.
- A Markdown comparison table of QPS and latency (`avg`, `p50`, `p95`, `p99`, `max`) across all 5 scenarios (`Pure KNN`, `High-K KNN`, `Filtered KNN`, `Hybrid 2-Hop BM25+KNN`, `Hybrid Full 2-Hop BM25+KNN+Aggs+Rescore`) and configured concurrency levels. Both engines execute true 2-hop global top-k Hybrid Search (Elasticsearch top-level `"knn" + "query"` vs. `redis_knn` coordinator rewrite + `QueryPhase`).
- A machine-readable JSON report at `benchmark/results/latest.json` (or `--output-json=<path>`).
