# elasticsearch-redis-knn

An Elasticsearch `SearchPlugin` that offloads HNSW vector search to an external **open-source Redis (RediSearch / Redis Search & Query)** deployment—supporting **Redis Cluster**, **Redis Sentinel**, **static multi-master**, and **standalone** topologies—while keeping Elasticsearch's native lexical search (`BM25`), shard-level aggregations, and `rescore` phase intact.

---

## Key Features

- **Zero Third-Party Dependencies:** Implements a lightweight, non-blocking RESP2 client over JDK NIO (`Selector` + `SocketChannel`) running on an Elasticsearch-managed `redis_knn` thread pool. Requires only the `outbound_network` plugin entitlement.
- **Striped Multiplexing & Auto-Pipelining:** Maintains persistent TCP channels per Redis endpoint (`channels_per_node`, default `2`), coalescing concurrent in-flight `FT.SEARCH` commands into single OS `writev` gathering syscalls with per-channel backpressure (`max_in_flight_per_channel`, default `128`).
- **Open-Source Redis Topologies & Replica Reads:**
  - **Redis Cluster:** Auto-discovers all shards (masters + replicas) via `CLUSTER SLOTS`, issues `READONLY` automatically on replica channels, and probes `MODULE LIST` to auto-detect **Redis 8+ built-in cluster search** (dispatching one round-robin `FT.SEARCH` with automatic failover to prevent $N^2$ amplification, while legacy RediSearch 2.x OSS clusters run parallel plugin-side scatter-gather + `HitGatherer` top-`k` merge). For full plugin-side scatter-gather on Redis 8+ without Redis coordinator hops, run independent standalone or Sentinel-managed shards (`cluster-enabled no`).
  - **Redis Sentinel:** Auto-discovers all monitored shards via `SENTINEL MASTERS` (when neither `sentinel.master` nor `sentinel.masters` is configured) or resolves explicit master(s) via `SENTINEL GET-MASTER-ADDR-BY-NAME` and healthy replicas via `SENTINEL REPLICAS`, with separate optional Sentinel keystore auth and automatic failover refresh.
  - **Static Multi-Master & Standalone:** Direct parallel scatter-gather across a fixed list of independent Redis shards or a single Redis host.
- **Dual Execution Modes (`coordinator` & `shard`):**
  - **`coordinator` (default):** Executes once asynchronously on the Elasticsearch coordinator during query rewrite, coordinates Redis scatter-gather (or 1x round-robin on Redis 8+ Cluster), partitions global top-`k` hits by Murmur3 into per-shard `writeVLong` delta slices (`RedisScoreQueryBuilder`), and performs zero Redis I/O on data nodes.
  - **`shard` (1-hop shard-local, no Redis scatter-gather):** Skips coordinator Redis I/O and forwards `redis_knn` directly to Elasticsearch data shards (just like native ES `knn` inside `bool.should`). Each shard lazily executes **one** targeted `FT.SEARCH` in `RedisShardKnnQuery#rewrite` (zero Redis calls during `FetchPhase`), supporting both deterministic shard-to-node/Sentinel routing (`shard_id % N`) and `{shard_id}` index templates (`"index": "vec_shard_{shard_id}"`).
- **Native Lucene BKD Scorer (`RedisSliceQuery`):** On each data shard, only that shard's slice is intersected against the `long` `id_field` BKD tree (`PointValues.intersect`) with binary-search `CELL_OUTSIDE_QUERY` subtree pruning. `Weight.isCacheable` always returns `false` so dynamic per-query vector hits never pollute `IndicesQueryCache`.
- **Exact Elasticsearch KNN Score Equivalence:** Converts RediSearch `__vec_dist` values into the exact same finite, non-negative scores produced by Elasticsearch / Lucene `VectorSimilarityFunction` (`cosine`, `l2_norm`, `max_inner_product`, `dot_product`).
- **Graceful Degradation (`fallback_on_error`):** When Redis is unhealthy or times out, Elasticsearch searches continue executing lexical queries normally and emit RFC 7234 `Warning` and `X-Redis-Knn-Degraded: true` headers on the HTTP `200 OK` response so callers know vector search degraded.

---

## Architecture & Elasticsearch Request Flow

In the default **`coordinator` mode**, the plugin runs in two distinct phases: an **asynchronous coordinator rewrite** (`redis_knn` → `redis_score`) that performs all network I/O to Redis, followed by **purely local shard execution** (`RedisSliceQuery`) with zero outbound network traffic from data nodes. (In optional **`shard` mode**, the coordinator skips Redis I/O and each data shard sends a single targeted `FT.SEARCH` lazily inside Lucene `Query#rewrite`.)

```mermaid
sequenceDiagram
    autonumber
    participant Client as Client Application
    participant Coord as ES Coordinator Node
    participant NioClient as RedisEventLoop NIO
    participant Redis as Redis Cluster / Sentinel / Standalone
    participant Shard0 as ES Data Shard 0
    participant ShardN as ES Data Shard N

    Client->>Coord: POST /catalog/_search (bool.should match + redis_knn, aggs, rescore)

    Note over Coord: Rewrite Pass 1 - RedisKnnQueryBuilder.doRewrite
    Coord->>NioClient: registerAsyncAction non-blocking FT.SEARCH
    Note over NioClient: Striped channels + writev auto-pipelining
    NioClient->>Redis: Parallel scatter-gather per shard (or auto 1x round-robin on Redis 8+ Cluster)
    Redis-->>NioClient: Per-shard or cluster top-k (ext_id, __vec_dist)
    NioClient->>Coord: HitGatherer top-k dedup + ES score conversion

    alt Redis healthy or partial results allowed
        Note over Coord: ShardPartitioner buckets hits by Murmur3 shard routing
        Note over Coord: Sort each shard slice asc by ext_id
        Note over Coord: Rewrite Pass 2 produces RedisScoreQueryBuilder with writeVLong deltas
    else Redis error and fallback_on_error is true
        Note over Coord: Attach Warning and X-Redis-Knn-Degraded HTTP headers
        Note over Coord: Rewrite Pass 2 produces MatchNoneQueryBuilder so lexical search continues
    else Redis error and fallback_on_error is false
        Coord-->>Client: HTTP 500 Search Error (fail fast)
    end

    par Broadcast delta-encoded redis_score to Shard 0
        Coord->>Shard0: Search Request (redis_score + match + aggs + rescore)
        Note over Shard0: Slice shard 0 offset range
        Note over Shard0: RedisSliceQuery BKD PointValues.intersect (isCacheable=false)
        Note over Shard0: Native BM25 match + shard-level aggs + rescore
        Shard0-->>Coord: Top hits + shard aggs
    and Broadcast delta-encoded redis_score to Shard N
        Coord->>ShardN: Search Request (redis_score + match + aggs + rescore)
        Note over ShardN: Slice shard N offset range
        Note over ShardN: Empty slice returns MatchNoDocsQuery with zero Lucene IO
        Note over ShardN: Native BM25 match + shard-level aggs + rescore
        ShardN-->>Coord: Top hits + shard aggs
    end

    Coord-->>Client: HTTP 200 OK (merged hits, aggs, optional X-Redis-Knn-Degraded header)
```

### How Shard Partitioning & Safety Fallback Work

```mermaid
flowchart TD
    A["Redis Global Top-k Hits (ext_id, es_score)"] --> B{"target_index resolves to single standard, non-routing-partitioned ES index?"}
    B -->|Yes| C["Compute shard via IndexRouting.getShard(ext_id)"]
    C --> D["Build shardOffsets prefix array, sort and dedup each slice asc by ext_id"]
    D --> E["Serialize per-slice writeVLong deltas (prev resets to 0 per slice)"]
    B -->|No - omitted, multi-index, or custom routing| F["Sort and dedup globally asc by ext_id (shardOffsets = null)"]
    F --> G["Serialize single writeVLong delta stream"]

    E --> H{"On Data Shard: indexUuid matches local shard?"}
    H -->|Match and slice non-empty| I["Scan only local shard offset slice via RedisSliceQuery"]
    H -->|Match and slice empty| J["Return MatchNoDocsQuery immediately (skip Lucene)"]
    H -->|Mismatch e.g. alias rollover| K["Safety fallback: globally sort/dedup all IDs and scan full set"]
    G --> L["Scan full sorted slice via RedisSliceQuery"]
```

---

## Build & Installation

### Build from Source

Targets **Elasticsearch 9.2.1** (requires **JDK 21+**):

```bash
git clone https://github.com/erayarslan/elasticsearch-redis-knn.git
cd elasticsearch-redis-knn
./gradlew bundlePlugin
```

The plugin ZIP archive is produced at:

```text
build/distributions/redis-knn-9.2.1.zip
```

### Install on Every Elasticsearch Node

Install the plugin on all Elasticsearch 9.2.1 coordinator and data nodes (both node roles must have `redis_score` registered for binary transport deserialization; in default `coordinator` mode only coordinator nodes open outbound Redis connections, whereas `shard` mode requires Redis network egress and keystore credentials on data nodes too):

```bash
bin/elasticsearch-plugin install file:///path/to/build/distributions/redis-knn-9.2.1.zip
```

### Security Entitlements

The plugin ships with `entitlement-policy.yaml` declaring only:

```yaml
ALL-UNNAMED:
  - outbound_network
```

No `manage_threads`, filesystem, or reflection entitlements are required.

### Authentication (Elasticsearch Keystore)

Redis credentials are stored securely in the Elasticsearch keystore and support live reload without restarting nodes (`redis_knn.username` requires `redis_knn.password`, and `redis_knn.sentinel.username` requires `redis_knn.sentinel.password`):

```bash
# Data-node credentials (Cluster, Sentinel data nodes, static, or standalone)
bin/elasticsearch-keystore add redis_knn.username   # optional for Redis 6+ ACLs; omit for legacy requirepass
bin/elasticsearch-keystore add redis_knn.password

# Optional separate credentials for Sentinel nodes (only if Sentinel uses different auth)
bin/elasticsearch-keystore add redis_knn.sentinel.username
bin/elasticsearch-keystore add redis_knn.sentinel.password
```

To rotate credentials with zero downtime after updating the keystore on all nodes:

```bash
curl -X POST "https://localhost:9200/_nodes/reload_secure_settings"
```

---

## Connection Configuration

All topology settings can be placed in `config/elasticsearch.yml` or updated dynamically at runtime via `PUT /_cluster/settings`.

> **Note:** `redis_knn.cluster.enabled` and `redis_knn.sentinel.enabled` are mutually exclusive.

### 1. Sharded Standalone Redis Nodes (Recommended for Redis 8+)

For maximum throughput on Redis 8+, run independent standalone Redis shards (`cluster-enabled no`) so `redis_knn` coordinates parallel scatter-gather and global top-`k` merging directly via `HitGatherer` without RediSearch's internal cluster coordinator hop:

```yaml
# config/elasticsearch.yml (nodes can also be updated dynamically via PUT /_cluster/settings)
redis_knn.cluster.enabled: false
redis_knn.nodes:
  - "10.0.1.11:6379"
  - "10.0.1.12:6379"
  - "10.0.1.13:6379"
redis_knn.cluster.allow_partial_results: true
redis_knn.timeout: 50ms
redis_knn.fallback_on_error: true
redis_knn.channels_per_node: 4
redis_knn.max_in_flight_per_channel: 256
```

### 2. Redis Sentinel (Auto-Discovered HA Shards, Zero Redis Coordinator)

Resolves masters and healthy replicas via Redis Sentinel (automatically excluding replicas flagged `s_down`, `o_down`, `disconnected`, `role-reported != slave`, or with `master-link-status != ok`). On failover or topology-related shard errors, the cached topology is marked dirty (500ms cooldown) and refreshed automatically.

#### Full Auto-Discovery Across All Monitored Shards (`SENTINEL MASTERS`)

Leave both `redis_knn.sentinel.master` and `redis_knn.sentinel.masters` unset to auto-discover every monitored shard master via `SENTINEL MASTERS` (and replicas via `SENTINEL REPLICAS`). Adding or failing over standalone Redis 8+ shards in Sentinel requires zero Elasticsearch configuration changes while keeping 100% plugin-side scatter-gather:

```yaml
# config/elasticsearch.yml
redis_knn.sentinel.enabled: true
redis_knn.sentinel.nodes:
  - "10.0.2.10:26379"
  - "10.0.2.11:26379"
  - "10.0.2.12:26379"
redis_knn.cluster.read_from: replica_preferred   # master | replica_preferred | any | replica_only
redis_knn.cluster.topology_refresh_interval: 30s
redis_knn.timeout: 50ms
redis_knn.fallback_on_error: true
```

#### Explicit Single or Multi-Shard Sentinel Master(s)

You can also target specific Sentinel master name(s) using `redis_knn.sentinel.master` or `redis_knn.sentinel.masters`:

```yaml
# config/elasticsearch.yml
redis_knn.sentinel.enabled: true
redis_knn.sentinel.master: "mymaster"
redis_knn.sentinel.nodes:
  - "10.0.2.10:26379"
  - "10.0.2.11:26379"
  - "10.0.2.12:26379"
redis_knn.cluster.read_from: replica_preferred   # master | replica_preferred | any | replica_only
redis_knn.cluster.topology_refresh_interval: 30s
redis_knn.timeout: 50ms
redis_knn.fallback_on_error: true
```

#### Multi-Shard Sentinel (Explicit Master List)

If you want to target a specific subset of Sentinel-monitored master groups instead of auto-discovering all masters via `SENTINEL MASTERS`, configure `redis_knn.sentinel.masters`:

```yaml
# config/elasticsearch.yml
redis_knn.sentinel.enabled: true
redis_knn.sentinel.masters:
  - "vec-shard-0"
  - "vec-shard-1"
  - "vec-shard-2"
  - "vec-shard-3"
redis_knn.sentinel.nodes:
  - "10.0.2.10:26379"
  - "10.0.2.11:26379"
  - "10.0.2.12:26379"
redis_knn.cluster.read_from: any
redis_knn.cluster.allow_partial_results: true
```

### 3. Open-Source Redis Cluster (`CLUSTER SLOTS` Auto-Discovery)

Set `redis_knn.cluster.enabled: true` to auto-discover all masters and replicas via `CLUSTER SLOTS` (automatically issuing `READONLY` on replica channels):
- **Legacy RediSearch 2.x clusters:** `redis_knn` scatters `FT.SEARCH` to every discovered shard in parallel and merges the global top-`k` in `HitGatherer`.
- **Redis 8+ clusters:** `redis_knn` automatically detects built-in cluster search (`MODULE LIST` `search >= 80000`) during topology discovery and dispatches a single round-robin `FT.SEARCH` with automatic failover across healthy nodes—preventing $N^2$ query amplification with zero manual tuning.

```yaml
# config/elasticsearch.yml
redis_knn.cluster.enabled: true
redis_knn.nodes:
  - "10.0.3.1:6379"
  - "10.0.3.2:6379"
  - "10.0.3.3:6379"
redis_knn.cluster.read_from: replica_preferred   # master | replica_preferred | any | replica_only
redis_knn.cluster.allow_partial_results: true
redis_knn.cluster.topology_refresh_interval: 30s
redis_knn.timeout: 50ms
```

### 4. Standalone Redis

```yaml
# config/elasticsearch.yml
redis_knn.host: "127.0.0.1"
redis_knn.port: 6379
redis_knn.timeout: 50ms
redis_knn.fallback_on_error: true
```

### Updating Connection Settings Dynamically

Dynamic settings can be updated cluster-wide without restarting Elasticsearch:

```http
PUT /_cluster/settings
{
  "persistent": {
    "redis_knn.cluster.read_from": "any",
    "redis_knn.timeout": "100ms",
    "redis_knn.fallback_on_error": true
  }
}
```

### Complete Settings Reference

| Setting | Type | Default | Dynamic / Keystore | Description |
|---|---|---|---|---|
| `redis_knn.host` | String | `127.0.0.1` | Dynamic | Standalone Redis hostname (used when `nodes` is empty). |
| `redis_knn.port` | Integer | `6379` | Dynamic | Standalone Redis port (`1`–`65535`). |
| `redis_knn.nodes` | List (`host:port`) | `[]` | Dynamic | Seed nodes in Cluster mode, or target shards in static multi-node scatter-gather mode. |
| `redis_knn.username` | SecureString | *(none)* | Keystore (reloadable) | Optional Redis 6+ ACL username for data nodes (requires `redis_knn.password`). |
| `redis_knn.password` | SecureString | *(none)* | Keystore (reloadable) | Optional password for data nodes (`AUTH <user> <pass>` or `AUTH <pass>`). |
| `redis_knn.timeout` | TimeValue | `50ms` | Dynamic | End-to-end async timeout (`1ms`–`60s`) for Redis discovery + `FT.SEARCH` scatter-gather. |
| `redis_knn.fallback_on_error` | Boolean | `true` | Dynamic | When `true`, Redis errors degrade `redis_knn` to `match_none` (attaching `Warning` + `X-Redis-Knn-Degraded` HTTP headers in `coordinator` mode) instead of failing the ES search. |
| `redis_knn.execution_mode` | Enum | `coordinator` | Dynamic | Default execution placement: `coordinator` (async coordinator rewrite + global scatter-gather + Murmur3 partitioning) or `shard` (1-hop shard-local execution sending 1 targeted `FT.SEARCH` per ES shard without Redis scatter-gather). Overridable per query via `execution_mode`. |
| `redis_knn.max_connections` | Integer | `16` | Static | Upper bound (`1`–`1024`) on worker pool sizing and channels per node. |
| `redis_knn.channels_per_node` | Integer | `2` | Static | Number of striped persistent multiplexed TCP channels per Redis endpoint (`1`–`32`). |
| `redis_knn.max_in_flight_per_channel` | Integer | `128` | Static | Maximum pipelined in-flight commands per channel before backpressure (`1`–`4096`). |
| `redis_knn.cluster.enabled` | Boolean | `false` | Dynamic | Enable Redis Cluster shard discovery via `CLUSTER SLOTS` (auto-detects Redis 8+ built-in cluster search via `MODULE LIST` to prevent $N^2$ amplification, and scatters across legacy RediSearch 2.x shards). |
| `redis_knn.cluster.read_from` | Enum | `master` | Dynamic | Per-shard node selection: `master`, `replica_preferred`, `any`, or `replica_only`. |
| `redis_knn.cluster.allow_partial_results` | Boolean | `true` | Dynamic | When `true`, return gathered hits from responsive shards if a subset of shards fail (attaching `Warning` + `X-Redis-Knn-Degraded` HTTP headers). |
| `redis_knn.cluster.topology_refresh_interval` | TimeValue | `30s` | Dynamic | Cache TTL (`100ms`–`24h`) for discovered Redis Cluster or Sentinel topology. |
| `redis_knn.sentinel.enabled` | Boolean | `false` | Dynamic | Enable Redis Sentinel discovery (mutually exclusive with `cluster.enabled`). Auto-discovers all monitored shards via `SENTINEL MASTERS` when `master` and `masters` are both empty. |
| `redis_knn.sentinel.master` | String | `""` | Dynamic | Single Sentinel-monitored master name (e.g. `mymaster`). |
| `redis_knn.sentinel.masters` | List (String) | `[]` | Dynamic | List of Sentinel-monitored master names for multi-shard Sentinel scatter-gather (overrides `sentinel.master`). |
| `redis_knn.sentinel.nodes` | List (`host:port`) | `[]` | Dynamic | Sentinel endpoints (falls back to `redis_knn.nodes` or `host:port` if empty). |
| `redis_knn.sentinel.username` | SecureString | *(none)* | Keystore (reloadable) | Optional ACL username for authenticating to Sentinel nodes (requires `redis_knn.sentinel.password`). |
| `redis_knn.sentinel.password` | SecureString | *(none)* | Keystore (reloadable) | Optional password for authenticating to Sentinel nodes. |

---

## Example Usages

### Step 1: Create the RediSearch Vector Index

Store a non-negative `long` `ext_id` field matching Elasticsearch's `_id` string (`Long.toString(ext_id)`), any coarse filter fields (e.g., `category`, `in_stock`), and your HNSW `VECTOR` field:

```redis
FT.CREATE redis_catalog ON HASH PREFIX 1 doc:
  SCHEMA
    ext_id NUMERIC
    category TAG
    in_stock TAG
    embedding VECTOR HNSW 6 TYPE FLOAT32 DIM 768 DISTANCE_METRIC COSINE
```

### Step 2: Create the Elasticsearch Index

Map `ext_id` as a `long` field (indexed in Lucene's BKD tree via `PointValues`) and index documents with `_id = Long.toString(ext_id)`:

```http
PUT /catalog
{
  "settings": {
    "number_of_shards": 6,
    "number_of_replicas": 1
  },
  "mappings": {
    "properties": {
      "ext_id":   { "type": "long" },
      "title":    { "type": "text" },
      "category": { "type": "keyword" },
      "price":    { "type": "double" }
    }
  }
}
```

Index a sample document (`_id` = `"1001"`, `ext_id` = `1001`):

```http
PUT /catalog/_doc/1001
{
  "ext_id": 1001,
  "title": "Lightweight trail running shoes",
  "category": "footwear",
  "price": 129.99
}
```

### Step 3: Pure Vector Search (`redis_knn`)

Specify `target_index` (a concrete index name or a single-target alias) to enable Murmur3 shard partitioning so each Elasticsearch shard only scans its own subset of vector hits (vectors below are abbreviated to 3 dimensions for readability; pass the full `DIM` matching your RediSearch schema, up to `4096` dimensions):

```http
POST /catalog/_search
{
  "size": 10,
  "query": {
    "redis_knn": {
      "index": "redis_catalog",
      "vector_field": "embedding",
      "vector": [0.12, -0.04, 0.88],
      "id_field": "ext_id",
      "k": 1000,
      "target_index": "catalog",
      "distance_metric": "cosine"
    }
  }
}
```

### Step 4: Hybrid Search (Lexical + `redis_knn`) with Pre-Filter, Aggregations, and `rescore`

Because `redis_knn` rewrites into a native Lucene `Query` (`RedisSliceQuery`), it composes seamlessly with `bool` queries, shard-level aggregations, and `rescore`:

```http
POST /catalog/_search
{
  "size": 20,
  "query": {
    "bool": {
      "filter": [
        { "term": { "category": "footwear" } }
      ],
      "should": [
        {
          "match": {
            "title": {
              "query": "trail running shoes",
              "boost": 1.0
            }
          }
        },
        {
          "redis_knn": {
            "index": "redis_catalog",
            "vector_field": "embedding",
            "vector": [0.12, -0.04, 0.88],
            "id_field": "ext_id",
            "k": 500,
            "target_index": "catalog",
            "redis_filter": "@category:{footwear}",
            "distance_metric": "cosine",
            "boost": 2.0,
            "_name": "semantic_knn"
          }
        }
      ],
      "minimum_should_match": 1
    }
  },
  "aggs": {
    "by_category": {
      "terms": { "field": "category" }
    },
    "avg_price": {
      "avg": { "field": "price" }
    }
  },
  "rescore": {
    "window_size": 100,
    "query": {
      "rescore_query": {
        "match_phrase": { "title": "trail running" }
      },
      "query_weight": 0.7,
      "rescore_query_weight": 1.5
    }
  }
}
```

### Step 5: Shard-Local 1-Hop `bool.should` (`execution_mode: "shard"`, No Redis Scatter-Gather)

When Redis shards or indices are aligned **1:1 with Elasticsearch shards** (routing each document's vector to its Elasticsearch primary shard via `ShardPartitioner.computeShardId(indexMetadata, docId)` — i.e., `floorMod(murmur3(id), number_of_routing_shards) / (number_of_routing_shards / number_of_shards)`), you can run `redis_knn` directly inside each Elasticsearch shard without any coordinator pre-fetch or cross-shard Redis scatter-gather:

- **1:1 node / Sentinel routing:** ES shard `i` targets only `redis_knn.nodes[i % N]` (or Sentinel shard slot `i % M`, sorted by configured `sentinel.masters` order or natural master-name order from `SENTINEL MASTERS`, with single-shard replica-to-master fallback under `replica_preferred`). With a single local Redis sidecar (`redis_knn.host: "127.0.0.1"`), every shard queries its local sidecar over loopback.
- **`{shard_id}` index template:** Set `"index": "redis_catalog_shard_{shard_id}"` so ES shard `0` queries `redis_catalog_shard_0`, shard `1` queries `redis_catalog_shard_1`, etc. (combinable with 1:1 node mapping, shared Redis, or local sidecars).
- **Zero duplicate `FetchPhase` calls:** `RedisKnnQueryBuilder#doToQuery` returns a lazy Lucene `RedisShardKnnQuery` that runs the single targeted Redis `FT.SEARCH` inside `Query#rewrite(IndexSearcher)`, matching Lucene's `KnnFloatVectorQuery` lifecycle so `FetchPhase` makes zero Redis calls.

```http
POST /catalog/_search
{
  "size": 20,
  "query": {
    "bool": {
      "should": [
        { "match": { "title": "trail running shoes" } },
        {
          "redis_knn": {
            "index": "redis_catalog_shard_{shard_id}",
            "vector_field": "embedding",
            "vector": [0.12, -0.04, 0.88],
            "id_field": "ext_id",
            "key_id_prefix": "doc:",
            "k": 100,
            "execution_mode": "shard",
            "distance_metric": "cosine",
            "boost": 2.0
          }
        }
      ],
      "minimum_should_match": 1
    }
  }
}
```

> **Mode Trade-offs:** Use **`coordinator` (default)** whenever ES and Redis shard counts differ, when you want 100% non-blocking coordinator I/O and `X-Redis-Knn-Degraded` / `Warning` HTTP response headers, or when using Redis Cluster with CRC16 key distribution. Use **`shard`** when vectors are pre-aligned with ES shards for 1-hop `bool.should` latency and per-shard top-`k` recall; keep `redis_knn.timeout` tight (e.g., `50ms–200ms`) because each shard's Lucene `rewrite` waits synchronously on the ES `search` thread for its single Redis RTT, and note that shard-local `fallback_on_error: true` degrades cleanly to `MatchNoDocsQuery` with a shard warning log (ES does not merge data-shard response headers onto the coordinator HTTP response).

### `redis_knn` Query Parameters

| Parameter | Type | Required | Default | Description |
|---|---|---|---|---|
| `index` | String | Yes | — | RediSearch index name passed to `FT.SEARCH`. Supports the `{shard_id}` placeholder (e.g. `redis_catalog_{shard_id}`) when `execution_mode` is `shard`. |
| `vector_field` | String | Yes | — | Vector field name in the RediSearch schema. |
| `vector` | `float[]` | Yes | — | Query embedding (non-empty array of up to `4096` finite floats, encoded as little-endian IEEE-754 `FLOAT32`). |
| `id_field` | String | Yes | — | Elasticsearch `long` field holding the non-negative document ID (`ext_id >= 0`), also returned from Redis unless `key_id_prefix` is set. |
| `key_id_prefix` | String | No | *(none)* | Optional Redis key prefix (e.g., `"doc:"`). When set, sends `RETURN 1 __vec_dist` instead of `RETURN 2 <id_field> __vec_dist` and parses `ext_id` directly from the Redis key suffix, avoiding per-hit Redis hash lookups under the main-thread GIL. |
| `k` | Integer | No | `1000` | Top-`k` neighbors to retrieve (`1 <= k <= 10000`). Global top-`k` in `coordinator` mode; per-ES-shard top-`k` in `shard` mode. |
| `ef_runtime` | Integer | No | *(index default)* | Optional per-query RediSearch `EF_RUNTIME` HNSW search width (`1 <= ef_runtime <= 100000`), matching Elasticsearch's per-query `num_candidates`. |
| `hybrid_policy` | String | No | *(Redis default)* | Optional RediSearch filtered-KNN execution strategy (`batches` or `adhoc_bf`) emitted as `HYBRID_POLICY <policy>` inside the KNN clause. |
| `execution_mode` | String | No | *(cluster setting)* | Per-query override of `redis_knn.execution_mode`: `coordinator` (default) or `shard` (1-hop shard-local targeted execution without cross-shard Redis scatter-gather). |
| `target_index` | String | No | *(none)* | Concrete standard ES index or single-target alias for Murmur3 shard partitioning in `coordinator` mode (ignored in `shard` mode). Requires documents to be indexed with `_id == Long.toString(ext_id)` and default routing (no custom `?routing=`). Automatically falls back to unpartitioned global broadcast if omitted, multi-index, data stream, non-`standard` index mode (`logsdb`/`time_series`/`lookup`), `join` mapping, or custom routing is configured. |
| `redis_filter` | String | No | `"*"` | Coarse RediSearch pre-filter inserted into `(<redis_filter>)=>[KNN ...]`. |
| `distance_metric` | String | No | `"cosine"` | Distance-to-score conversion mode (`cosine`, `l2` / `l2_norm` / `euclidean`, `ip` / `max_inner_product`, `dot_product`). |
| `fallback_on_error` | Boolean | No | *(cluster setting)* | Per-query override of `redis_knn.fallback_on_error`. |
| `boost` | Float | No | `1.0` | Standard Elasticsearch query boost multiplier. |
| `_name` | String | No | *(none)* | Standard Elasticsearch named query tag (`matched_queries`). |

### Distance Metric & Elasticsearch KNN Score Equivalence

RediSearch returns a vector distance `__vec_dist` (`d`). The plugin converts `d` into the **exact** Lucene / Elasticsearch `VectorSimilarityFunction` score so scores are directly comparable to native Elasticsearch `knn` search:

| `distance_metric` (aliases) | RediSearch `DISTANCE_METRIC` | RediSearch `__vec_dist` (`d`) | Elasticsearch `dense_vector` Similarity | Plugin Score Formula |
|---|---|---|---|---|
| `cosine` | `COSINE` | $1 - \cos(q, v)$ | `cosine` | $\min\left(1,\ \max\left(0,\ 1 - \frac{d}{2}\right)\right)$ |
| `l2` (`l2_norm`, `euclidean`) | `L2` | $\lVert q - v \rVert^2$ | `l2_norm` | $\frac{1}{1 + \max(0,\ d)}$ |
| `ip` (`max_inner_product`) | `IP` | $1 - (q \cdot v)$ | `max_inner_product` | With $\text{dot} = 1 - d$: $\frac{1}{1 - \text{dot}}$ if $\text{dot} < 0$, else $\text{dot} + 1$ |
| `dot_product` | `IP` *(unit-normalized vectors)* | $1 - (q \cdot v)$ | `dot_product` | $\min\left(1,\ \max\left(0,\ 1 - \frac{d}{2}\right)\right)$ |

---

## `fallback_on_error` & Degradation Responses

By default (`redis_knn.fallback_on_error: true`), an unhealthy, timed-out, or misconfigured Redis cluster **never breaks Elasticsearch queries**. Instead:

1. `redis_knn` rewrites to `match_none` (so the lexical `should` clauses, filters, aggregations, and `rescore` continue executing normally).
2. A warning is logged on the coordinator node.
3. Elasticsearch attaches standard RFC 7234 `Warning` and `X-Redis-Knn-Degraded: true` / `X-Redis-Knn-Degraded-Reason` headers to the HTTP `200 OK` response so upstream services, dashboards, or alerts can detect degraded semantic recall immediately.

### Scenario A: Total Redis Outage or Timeout (`fallback_on_error: true`, default)

**Request:** Hybrid `bool.should` query containing `match` + `redis_knn` while Redis is unreachable or exceeds `redis_knn.timeout`.

**Response (`HTTP 200 OK`):**

```http
HTTP/1.1 200 OK
Content-Type: application/json
Warning: 299 Elasticsearch-redis-knn "redis_knn degraded for index [redis_catalog], field [embedding]: redis timeout"
X-Redis-Knn-Degraded: true
X-Redis-Knn-Degraded-Reason: redis_knn degraded for index [redis_catalog], field [embedding]: redis timeout
```

```json
{
  "took": 54,
  "timed_out": false,
  "_shards": {
    "total": 6,
    "successful": 6,
    "skipped": 0,
    "failed": 0
  },
  "hits": {
    "total": {
      "value": 2,
      "relation": "eq"
    },
    "max_score": 1.3862944,
    "hits": [
      {
        "_index": "catalog",
        "_id": "1001",
        "_score": 1.3862944,
        "_source": {
          "ext_id": 1001,
          "title": "Lightweight trail running shoes",
          "category": "footwear",
          "price": 129.99
        }
      }
    ]
  }
}
```

> **Security note:** Client-facing degradation headers and strict error responses expose only a sanitized failure category (`redis timeout`, `redis connection error`, `redis protocol error`, `partial shard failure`, `redis_knn service unavailable`, or `redis_knn execution error`) and never include internal Redis hostnames, IPs, ports, or raw backend exception chains. Full diagnostic details are logged at `WARN` level on the executing node (coordinator node in `coordinator` mode, or data node in `shard` mode).

### Scenario B: Partial Redis Cluster Degradation (`allow_partial_results: true`, default)

When scattering across an 8-shard Redis Cluster and 1 shard fails or times out, the plugin gathers the top-`k` results from the 7 healthy shards, marks the cached topology dirty (subject to a 500ms cooldown) so the next request refreshes `CLUSTER SLOTS`, and attaches sanitized degradation headers to the HTTP `200 OK` response:

```http
HTTP/1.1 200 OK
Content-Type: application/json
Warning: 299 Elasticsearch-redis-knn "redis_knn partial degradation for index [redis_catalog], field [embedding]: partial shard failure"
X-Redis-Knn-Degraded: true
X-Redis-Knn-Degraded-Reason: redis_knn partial degradation for index [redis_catalog], field [embedding]: partial shard failure
```

```json
{
  "took": 52,
  "timed_out": false,
  "_shards": {
    "total": 6,
    "successful": 6,
    "skipped": 0,
    "failed": 0
  },
  "hits": {
    "total": {
      "value": 15,
      "relation": "eq"
    },
    "max_score": 2.914521,
    "hits": [
      "... semantic hits from 7 healthy Redis shards + lexical hits ..."
    ]
  }
}
```

Set `redis_knn.cluster.allow_partial_results: false` if you prefer any single Redis shard failure to fall back completely (or fail fast when `fallback_on_error: false`).

### Scenario C: Strict Fail-Fast Mode (`fallback_on_error: false`)

You can require Redis vector results either globally via cluster settings:

```http
PUT /_cluster/settings
{
  "persistent": {
    "redis_knn.fallback_on_error": false
  }
}
```

Or selectively on an individual query (overrides the cluster setting in either direction):

```http
POST /catalog/_search
{
  "query": {
    "bool": {
      "should": [
        { "match": { "title": "trail running shoes" } },
        {
          "redis_knn": {
            "index": "redis_catalog",
            "vector_field": "embedding",
            "vector": [0.12, -0.04, 0.88],
            "id_field": "ext_id",
            "k": 100,
            "target_index": "catalog",
            "fallback_on_error": false
          }
        }
      ]
    }
  }
}
```

**Response (`HTTP 500 Internal Server Error` when Redis is unavailable):**

```json
{
  "error": {
    "root_cause": [
      {
        "type": "exception",
        "reason": "redis_knn failed for index [redis_catalog], field [embedding]: redis connection error"
      }
    ],
    "type": "exception",
    "reason": "redis_knn failed for index [redis_catalog], field [embedding]: redis connection error"
  },
  "status": 500
}
```

### Checking Degradation in Client Code

Check the `X-Redis-Knn-Degraded` (or RFC 7234 `Warning`) HTTP response header on any `200 OK` search response:

```javascript
const isRedisKnnDegraded =
  response.headers.get("X-Redis-Knn-Degraded") === "true";
if (isRedisKnnDegraded) {
  const reason = response.headers.get("X-Redis-Knn-Degraded-Reason");
  metrics.increment("search.redis_knn.degraded", { reason });
}
```

---

## Operational Notes

- **Under-the-hood RediSearch command:**
  ```text
  FT.SEARCH <index> "(<redis_filter>)=>[KNN <k> @<vector_field> $vec [HYBRID_POLICY <BATCHES|ADHOC_BF>] [EF_RUNTIME <ef>] AS __vec_dist]" PARAMS 2 vec <little_endian_float32_bytes> RETURN 2 <id_field> __vec_dist SORTBY __vec_dist ASC LIMIT 0 <k> DIALECT 2
  ```
  (When `key_id_prefix` is set, the command uses `RETURN 1 __vec_dist` and parses `ext_id` directly from Redis keys without hash-field lookups.)
- **Alias Rollover Safety:** If `target_index` points to an alias that rolls over between coordinator rewrite and shard execution, each shard verifies `indexUuid` before slicing. On a UUID mismatch, the shard automatically falls back to scanning the globally sorted, deduplicated union of all returned hits so semantic results are never silently dropped.
- **Query Cache Protection:** `RedisSliceQuery`'s `Weight#isCacheable` unconditionally returns `false` to prevent ephemeral per-query vector hit sets from evicting reusable filter bitsets in `IndicesQueryCache`.
- **Local Performance Benchmark (3-Node ES Native KNN vs. 3-Node ES + `redis_knn` + 3 Standalone Redis 8 Shards HNSW):** See [benchmark/README.md](benchmark/README.md) for the CPU-pinned Docker Compose benchmark harness and usage instructions:
  ```bash
  ./benchmark/run-benchmark.sh
  ```
- **Verification & Tests:** Run the full unit and single-node integration test suite with:
  ```bash
  ./gradlew check
  ```

---

## License

`elasticsearch-redis-knn` is open-source software licensed under the [Apache License, Version 2.0](LICENSE.txt).
