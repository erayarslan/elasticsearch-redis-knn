/*
 * Copyright 2026 Eray Arslan and contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.elasticsearch.plugin.redisknn;

import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * End-to-end single-node Elasticsearch integration tests exercising dual execution modes
 * ({@code coordinator} and {@code shard}) on a 3-shard index aligned 1:1 with 3 standalone Redis
 * shards:
 * <ul>
 *   <li>1-hop {@code bool.should} shard-local execution with zero cross-shard Redis scatter-gather</li>
 *   <li>1:1 {@code shard_id -> nodes[shard_id]} routing and {@code {shard_id}} index templates</li>
 *   <li>Dynamic switching of {@code redis_knn.execution_mode} and per-query mode overrides</li>
 *   <li>Per-shard clause deduplication and graceful {@code fallback_on_error} vs fail-fast behavior</li>
 * </ul>
 */
public class RedisKnnShardModeSingleNodeTests extends ESSingleNodeTestCase {

    private static final int NUM_SHARDS = 3;
    private static List<MockRedisServer> redisShards;
    private static AtomicInteger[] shardCallCounts;
    private static List<List<String>> shardSeenIndices;
    private static List<List<Long>> shardExtIds;
    private static AtomicBoolean failShard1;

    @BeforeClass
    public static void startRedisShards() throws Exception {
        redisShards = new ArrayList<>(NUM_SHARDS);
        shardCallCounts = new AtomicInteger[NUM_SHARDS];
        shardSeenIndices = new ArrayList<>(NUM_SHARDS);
        shardExtIds = new ArrayList<>(NUM_SHARDS);
        failShard1 = new AtomicBoolean(false);

        for (int s = 0; s < NUM_SHARDS; s++) {
            final int shardIdx = s;
            shardCallCounts[s] = new AtomicInteger();
            shardSeenIndices.add(new CopyOnWriteArrayList<>());
            shardExtIds.add(new CopyOnWriteArrayList<>());
            MockRedisServer server = new MockRedisServer(args -> {
                shardCallCounts[shardIdx].incrementAndGet();
                String idxName = new String(args.get(1), StandardCharsets.UTF_8);
                shardSeenIndices.get(shardIdx).add(idxName);
                if (shardIdx == 1 && failShard1.get()) {
                    return MockRedisServer.errorReply("ERR 10.99.88.77:6379 secret_backend_detail");
                }
                List<Long> ids = shardExtIds.get(shardIdx);
                long[] idArr = new long[ids.size()];
                float[] distArr = new float[ids.size()];
                for (int i = 0; i < ids.size(); i++) {
                    idArr[i] = ids.get(i);
                    // Shard 2 best (dist=0.10 -> score 0.95), shard 1 mid (0.30 -> 0.85), shard 0 lower (0.50 -> 0.75)
                    distArr[i] = 0.50f - 0.20f * shardIdx + 0.01f * i;
                }
                return MockRedisServer.encodeFtSearchReply("ext_id", idArr, distArr);
            });
            redisShards.add(server);
        }
    }

    @AfterClass
    public static void stopRedisShards() throws Exception {
        if (redisShards != null) {
            for (MockRedisServer s : redisShards) {
                s.close();
            }
            redisShards = null;
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(RedisKnnPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        List<String> nodeSpecs = new ArrayList<>(NUM_SHARDS);
        for (MockRedisServer s : redisShards) {
            try {
                nodeSpecs.add("127.0.0.1:" + s.port());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        return Settings.builder()
            .put(super.nodeSettings())
            .put("redis_knn.cluster.enabled", false)
            .putList("redis_knn.nodes", nodeSpecs)
            .put("redis_knn.timeout", "3s")
            .put("redis_knn.max_connections", 4)
            .build();
    }

    public void testDualModeShardLocalAndCoordinatorEndToEnd() throws Exception {
        failShard1.set(false);
        for (int s = 0; s < NUM_SHARDS; s++) {
            shardCallCounts[s].set(0);
            shardSeenIndices.get(s).clear();
            shardExtIds.get(s).clear();
        }

        String mapping = """
            {
              "properties": {
                "ext_id": { "type": "long" },
                "title": { "type": "text" },
                "bucket": { "type": "keyword" }
              }
            }
            """;

        client().admin()
            .indices()
            .prepareCreate("catalog")
            .setSettings(Settings.builder().put("index.number_of_shards", NUM_SHARDS).put("index.number_of_replicas", 0))
            .setMapping(mapping)
            .get();

        IndexMetadata meta = ShardPartitioner.resolvePartitionableIndex(getInstanceFromNode(ClusterService.class).state(), "catalog");
        assertNotNull(meta);
        // Find one deterministic doc per ES shard using ShardPartitioner.computeShardId and index into both ES and aligned Redis shard
        long[] docForShard = new long[NUM_SHARDS];
        int found = 0;
        for (long candidate = 100L; found < NUM_SHARDS && candidate < 10_000L; candidate++) {
            int shard = ShardPartitioner.computeShardId(meta, Long.toString(candidate));
            if (docForShard[shard] == 0L) {
                docForShard[shard] = candidate;
                shardExtIds.get(shard).add(candidate);
                found++;
                String title = (shard == 1) ? "running marathon shoe" : "hiking boot";
                String src = "{\"ext_id\":" + candidate + ",\"title\":\"" + title + "\",\"bucket\":\"s" + shard + "\"}";
                client().prepareIndex("catalog").setId(Long.toString(candidate)).setSource(src, XContentType.JSON).get();
            }
        }
        assertThat(found, equalTo(NUM_SHARDS));
        client().admin().indices().prepareRefresh("catalog").get();

        // 1. Shard-local 1-hop bool.should with {shard_id} index template + boost=2.0
        String shardModeJson = """
            {
              "query": {
                "bool": {
                  "should": [
                    { "match": { "title": "marathon" } },
                    {
                      "redis_knn": {
                        "index": "vec_shard_{shard_id}",
                        "vector_field": "emb",
                        "vector": [0.1, 0.2, 0.3],
                        "id_field": "ext_id",
                        "k": 5,
                        "distance_metric": "cosine",
                        "boost": 2.0,
                        "execution_mode": "shard"
                      }
                    }
                  ],
                  "minimum_should_match": 1
                }
              },
              "aggs": {
                "by_bucket": { "terms": { "field": "bucket" } }
              }
            }
            """;

        assertResponse(client().prepareSearch("catalog").setSource(parseSearchSource(shardModeJson)), resp -> {
            assertThat(resp.getHits().getTotalHits().value(), equalTo(3L));
            // Shard 1 matches BOTH BM25 ("marathon") + boosted KNN (2 * 0.85 = 1.70) -> must rank #1!
            assertThat(resp.getHits().getAt(0).getId(), equalTo(Long.toString(docForShard[1])));
            assertThat((double) resp.getHits().getAt(0).getScore(), greaterThan(1.70));
            // Shard 2 matches KNN only (2 * 0.95 = 1.90) or ranks #1/#2 depending on BM25 weight; verify exact pure-KNN shard scores
            for (var hit : resp.getHits().getHits()) {
                if (hit.getId().equals(Long.toString(docForShard[2]))) {
                    assertThat((double) hit.getScore(), closeTo(1.90, 1e-4));
                } else if (hit.getId().equals(Long.toString(docForShard[0]))) {
                    assertThat((double) hit.getScore(), closeTo(1.50, 1e-4));
                }
            }
            Terms buckets = resp.getAggregations().get("by_bucket");
            assertThat(buckets.getBuckets().size(), equalTo(3));
        });

        // Each ES shard MUST have hit ONLY its paired Redis shard ONCE with its resolved {shard_id} index name!
        for (int s = 0; s < NUM_SHARDS; s++) {
            assertThat("shard " + s + " must send exactly 1 FT.SEARCH (zero scatter-gather)", shardCallCounts[s].get(), equalTo(1));
            assertThat(shardSeenIndices.get(s), equalTo(List.of("vec_shard_" + s)));
        }

        // 2. Per-shard deduplication: two identical redis_knn clauses with different boosts -> still 1 Redis call per shard!
        resetCounters();
        String dedupJson = """
            {
              "query": {
                "bool": {
                  "should": [
                    {
                      "redis_knn": {
                        "index": "vec_shard_{shard_id}",
                        "vector_field": "emb",
                        "vector": [0.1, 0.2, 0.3],
                        "id_field": "ext_id",
                        "k": 5,
                        "distance_metric": "cosine",
                        "boost": 1.0,
                        "execution_mode": "shard"
                      }
                    },
                    {
                      "redis_knn": {
                        "index": "vec_shard_{shard_id}",
                        "vector_field": "emb",
                        "vector": [0.1, 0.2, 0.3],
                        "id_field": "ext_id",
                        "k": 5,
                        "distance_metric": "cosine",
                        "boost": 2.0,
                        "execution_mode": "shard"
                      }
                    }
                  ]
                }
              }
            }
            """;
        assertResponse(client().prepareSearch("catalog").setSource(parseSearchSource(dedupJson)), resp -> {
            assertThat(resp.getHits().getTotalHits().value(), equalTo(3L));
            // Sum of boost 1.0 + boost 2.0 = 3.0 * score (shard 2: 3 * 0.95 = 2.85)
            assertThat(resp.getHits().getAt(0).getId(), equalTo(Long.toString(docForShard[2])));
            assertThat((double) resp.getHits().getAt(0).getScore(), closeTo(2.85, 1e-4));
        });
        for (int s = 0; s < NUM_SHARDS; s++) {
            assertThat("duplicate clauses must deduplicate to 1 Redis call on shard " + s, shardCallCounts[s].get(), equalTo(1));
        }

        // 3. Dynamic cluster setting switch: set redis_knn.execution_mode=shard so omitted per-query mode uses shard mode
        client().admin()
            .cluster()
            .prepareUpdateSettings(TimeValue.timeValueSeconds(30), TimeValue.timeValueSeconds(30))
            .setPersistentSettings(Settings.builder().put("redis_knn.execution_mode", "shard").build())
            .get();
        try {
            resetCounters();
            String inheritedShardJson = """
                {
                  "query": {
                    "redis_knn": {
                      "index": "dyn_shard_{shard_id}",
                      "vector_field": "emb",
                      "vector": [0.1, 0.2, 0.3],
                      "id_field": "ext_id",
                      "k": 5
                    }
                  }
                }
                """;
            assertResponse(client().prepareSearch("catalog").setSource(parseSearchSource(inheritedShardJson)), resp -> {
                assertThat(resp.getHits().getTotalHits().value(), equalTo(3L));
                assertThat(resp.getHits().getAt(0).getId(), equalTo(Long.toString(docForShard[2])));
            });
            for (int s = 0; s < NUM_SHARDS; s++) {
                assertThat(shardCallCounts[s].get(), equalTo(1));
                assertThat(shardSeenIndices.get(s), equalTo(List.of("dyn_shard_" + s)));
            }

            // Per-query override execution_mode=coordinator works even when cluster setting is shard!
            resetCounters();
            String overrideCoordJson = """
                {
                  "query": {
                    "redis_knn": {
                      "index": "global_vec",
                      "vector_field": "emb",
                      "vector": [0.1, 0.2, 0.3],
                      "id_field": "ext_id",
                      "k": 2,
                      "target_index": "catalog",
                      "execution_mode": "coordinator"
                    }
                  }
                }
                """;
            assertResponse(client().prepareSearch("catalog").setSource(parseSearchSource(overrideCoordJson)), resp -> {
                // Global k=2 across all 3 shards -> top 2 are shard 2 (0.95) and shard 1 (0.85)
                assertThat(resp.getHits().getTotalHits().value(), equalTo(2L));
                assertThat(resp.getHits().getAt(0).getId(), equalTo(Long.toString(docForShard[2])));
                assertThat(resp.getHits().getAt(1).getId(), equalTo(Long.toString(docForShard[1])));
            });
            for (int s = 0; s < NUM_SHARDS; s++) {
                assertThat(shardCallCounts[s].get(), equalTo(1));
                assertThat(shardSeenIndices.get(s), equalTo(List.of("global_vec")));
            }
        } finally {
            client().admin()
                .cluster()
                .prepareUpdateSettings(TimeValue.timeValueSeconds(30), TimeValue.timeValueSeconds(30))
                .setPersistentSettings(Settings.builder().putNull("redis_knn.execution_mode").build())
                .get();
        }

        // 4. Shard-mode error handling, duplicate fallback caching, sanitized HTTP 500, and request-cache safety
        failShard1.set(true);
        try {
            // fallback_on_error=true: shards 0 & 2 return vector hits; shard 1 degrades to lexical match seamlessly
            assertResponse(client().prepareSearch("catalog").setSource(parseSearchSource(shardModeJson)), resp -> {
                assertThat(resp.getFailedShards(), equalTo(0));
                assertThat(resp.getHits().getTotalHits().value(), equalTo(3L));
            });

            // Duplicate identical clauses during shard 1 outage must cache fallback EMPTY -> only 1 call on shard 1 (not 2!)
            resetCounters();
            assertResponse(client().prepareSearch("catalog").setSource(parseSearchSource(dedupJson)), resp -> {
                assertThat(resp.getFailedShards(), equalTo(0));
                assertThat(resp.getHits().getTotalHits().value(), equalTo(2L));
            });
            assertThat("duplicate fallback clauses must not amplify Redis timeout/errors", shardCallCounts[1].get(), equalTo(1));

            // size=0 agg query during outage must NOT poison Elasticsearch's IndicesRequestCache!
            String sizeZeroAggJson = """
                {
                  "size": 0,
                  "query": {
                    "redis_knn": {
                      "index": "vec_shard_{shard_id}",
                      "vector_field": "emb",
                      "vector": [0.1, 0.2, 0.3],
                      "id_field": "ext_id",
                      "k": 5,
                      "execution_mode": "shard"
                    }
                  },
                  "aggs": {
                    "by_bucket": { "terms": { "field": "bucket" } }
                  }
                }
                """;
            assertResponse(
                client().prepareSearch("catalog").setRequestCache(true).setSource(parseSearchSource(sizeZeroAggJson)),
                resp -> assertThat(resp.getHits().getTotalHits().value(), equalTo(2L))
            );

            // fallback_on_error=false: returns sanitized HTTP 500 (never HTTP 400 and never leaks internal Redis IP/error!)
            String strictShardJson = """
                {
                  "query": {
                    "redis_knn": {
                      "index": "vec_shard_{shard_id}",
                      "vector_field": "emb",
                      "vector": [0.1, 0.2, 0.3],
                      "id_field": "ext_id",
                      "k": 5,
                      "fallback_on_error": false,
                      "execution_mode": "shard"
                    }
                  }
                }
                """;
            assertResponse(client().prepareSearch("catalog").setSource(parseSearchSource(strictShardJson)), resp -> {
                assertThat(resp.getFailedShards(), equalTo(1));
                assertThat(resp.getSuccessfulShards(), equalTo(2));
                var failure = resp.getShardFailures()[0];
                assertThat(failure.shardId(), equalTo(1));
                assertThat("backend Redis outage must map to HTTP 500, not 400", failure.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
                assertTrue(failure.reason().contains("vec_shard_1"));
                assertTrue(failure.reason().contains("redis protocol error"));
                assertFalse("must not leak internal IP: " + failure.reason(), failure.reason().contains("10.99.88.77"));
                assertFalse("must not leak raw backend error: " + failure.reason(), failure.reason().contains("secret_backend_detail"));
            });
            // Routing directly to the failed shard throws sanitized HTTP 500 SearchPhaseExecutionException
            SearchPhaseExecutionException shardEx = expectThrows(
                SearchPhaseExecutionException.class,
                () -> client()
                    .prepareSearch("catalog")
                    .setRouting(Long.toString(docForShard[1]))
                    .setSource(parseSearchSource(strictShardJson))
                    .get()
            );
            assertThat(shardEx.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
            assertFalse("must not leak internal IP", shardEx.getDetailedMessage().contains("10.99.88.77"));
            assertFalse("must not leak raw backend detail", shardEx.getDetailedMessage().contains("secret_backend_detail"));

            // Now recover shard 1 WITHOUT refreshing ES index -> size=0 agg query must immediately return all 3 hits (no cache poisoning!)
            failShard1.set(false);
            assertResponse(
                client().prepareSearch("catalog").setRequestCache(true).setSource(parseSearchSource(sizeZeroAggJson)),
                resp -> {
                    assertThat("request cache must not serve stale degraded 2-hit response", resp.getHits().getTotalHits().value(), equalTo(3L));
                    Terms buckets = resp.getAggregations().get("by_bucket");
                    assertThat(buckets.getBuckets().size(), equalTo(3));
                }
            );
        } finally {
            failShard1.set(false);
        }
    }

    private static void resetCounters() {
        for (int s = 0; s < NUM_SHARDS; s++) {
            shardCallCounts[s].set(0);
            shardSeenIndices.get(s).clear();
        }
    }

    private SearchSourceBuilder parseSearchSource(String json) throws Exception {
        NamedXContentRegistry registry = getInstanceFromNode(NamedXContentRegistry.class);
        XContentParserConfiguration config = XContentParserConfiguration.EMPTY.withRegistry(registry);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(config, json)) {
            return new SearchSourceBuilder().parseXContent(parser, true, f -> true);
        }
    }
}
