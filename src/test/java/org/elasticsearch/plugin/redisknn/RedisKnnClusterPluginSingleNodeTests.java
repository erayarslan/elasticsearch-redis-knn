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

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.threadpool.ThreadPool;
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
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;

/**
 * End-to-end single-node Elasticsearch integration test exercising an 8-shard (8 masters + 8 replicas)
 * open-source Redis Cluster with {@code redis_knn.cluster.enabled=true} and
 * {@code redis_knn.cluster.read_from=replica_preferred}:
 * {@code CLUSTER SLOTS} discovery -&gt; {@code READONLY} handshake -&gt; parallel NIO scatter to 8 Redis
 * replicas -&gt; global top-k gather -&gt; Murmur3 ES shard partitioning -&gt; Lucene BKD
 * {@link RedisSliceQuery} alongside aggregations.
 */
public class RedisKnnClusterPluginSingleNodeTests extends ESSingleNodeTestCase {

    private static final int NUM_REDIS_SHARDS = 8;
    private static final String REDIS_USER = "es_knn_user";
    private static final String REDIS_PASS = "es_knn_s3cr3t";
    private static List<MockRedisServer> redisMasters;
    private static List<MockRedisServer> redisReplicas;
    private static List<ClusterShard> clusterShards;
    private static AtomicInteger masterFtSearchCount;
    private static AtomicInteger replicaFtSearchCount;

    @BeforeClass
    public static void startRedisCluster() throws Exception {
        redisMasters = new ArrayList<>(NUM_REDIS_SHARDS);
        redisReplicas = new ArrayList<>(NUM_REDIS_SHARDS);
        clusterShards = new ArrayList<>(NUM_REDIS_SHARDS);
        masterFtSearchCount = new AtomicInteger();
        replicaFtSearchCount = new AtomicInteger();

        // 8 OSS Redis shards (1 master + 1 replica each) with strict per-connection ACL AUTH on every node.
        // Distances: shard 0 -> 0.80, ..., shard 7 -> 0.10 (best cosine score 0.95)
        for (int s = 0; s < NUM_REDIS_SHARDS; s++) {
            final long extId = 2000L + s;
            final float dist = (NUM_REDIS_SHARDS - s) * 0.1f;

            MockRedisServer master = new MockRedisServer((ctx, args) -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("AUTH".equals(cmd)) {
                    if (args.size() == 3
                        && REDIS_USER.equals(new String(args.get(1), StandardCharsets.UTF_8))
                        && REDIS_PASS.equals(new String(args.get(2), StandardCharsets.UTF_8))) {
                        ctx.authenticated = true;
                        return MockRedisServer.simpleOk();
                    }
                    return MockRedisServer.errorReply("WRONGPASS invalid credentials");
                }
                if (ctx.authenticated == false) {
                    return MockRedisServer.errorReply("NOAUTH Authentication required.");
                }
                if ("CLUSTER".equals(cmd)) {
                    return MockRedisServer.encodeClusterShardsReply(clusterShards);
                }
                masterFtSearchCount.incrementAndGet();
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { extId }, new float[] { dist });
            });
            MockRedisServer replica = new MockRedisServer(createReplicaHandler(s));

            redisMasters.add(master);
            redisReplicas.add(replica);
            clusterShards.add(
                new ClusterShard(new RedisEndpoint("127.0.0.1", master.port()), List.of(new RedisEndpoint("127.0.0.1", replica.port())))
            );
        }
    }

    private static BiFunction<MockRedisServer.ConnectionContext, List<byte[]>, byte[]> createReplicaHandler(int shardIdx) {
        final long extId = 2000L + shardIdx;
        final float dist = (NUM_REDIS_SHARDS - shardIdx) * 0.1f;
        return (ctx, args) -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            if ("AUTH".equals(cmd)) {
                if (args.size() == 3
                    && REDIS_USER.equals(new String(args.get(1), StandardCharsets.UTF_8))
                    && REDIS_PASS.equals(new String(args.get(2), StandardCharsets.UTF_8))) {
                    ctx.authenticated = true;
                    return MockRedisServer.simpleOk();
                }
                return MockRedisServer.errorReply("WRONGPASS invalid credentials");
            }
            if (ctx.authenticated == false) {
                return MockRedisServer.errorReply("NOAUTH Authentication required.");
            }
            if ("READONLY".equals(cmd)) {
                ctx.readOnly = true;
                return MockRedisServer.simpleOk();
            }
            if (ctx.readOnly == false) {
                return MockRedisServer.errorReply("MOVED 0 127.0.0.1:6379");
            }
            replicaFtSearchCount.incrementAndGet();
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { extId }, new float[] { dist });
        };
    }

    @AfterClass
    public static void stopRedisCluster() throws Exception {
        if (redisReplicas != null) {
            for (MockRedisServer server : redisReplicas) {
                server.close();
            }
            redisReplicas = null;
        }
        if (redisMasters != null) {
            for (MockRedisServer server : redisMasters) {
                server.close();
            }
            redisMasters = null;
        }
        clusterShards = null;
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(RedisKnnPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        MockSecureSettings secureSettings = new MockSecureSettings();
        secureSettings.setString("redis_knn.username", REDIS_USER);
        secureSettings.setString("redis_knn.password", REDIS_PASS);
        return Settings.builder()
            .put(super.nodeSettings())
            .setSecureSettings(secureSettings)
            .put("redis_knn.cluster.enabled", true)
            .put("redis_knn.cluster.read_from", "replica_preferred")
            .putList("redis_knn.nodes", List.of("127.0.0.1:" + clusterShards.get(0).master().port()))
            .put("redis_knn.timeout", "3s")
            .put("redis_knn.max_connections", 4)
            .build();
    }

    public void testEightShardOssClusterReplicaReadEndToEndSearch() throws Exception {
        masterFtSearchCount.set(0);
        replicaFtSearchCount.set(0);

        String mapping = """
            {
              "properties": {
                "ext_id": { "type": "long" },
                "title": { "type": "text" },
                "tier": { "type": "keyword" }
              }
            }
            """;

        client().admin()
            .indices()
            .prepareCreate("items")
            .setSettings(Settings.builder().put("index.number_of_shards", 3).put("index.number_of_replicas", 0))
            .setMapping(mapping)
            .get();

        for (int s = 0; s < NUM_REDIS_SHARDS; s++) {
            long extId = 2000L + s;
            String tier = (s % 2 == 0) ? "even" : "odd";
            String src = "{\"ext_id\":" + extId + ",\"title\":\"item " + s + "\",\"tier\":\"" + tier + "\"}";
            client().prepareIndex("items").setId(Long.toString(extId)).setSource(src, XContentType.JSON).get();
        }
        client().admin().indices().prepareRefresh("items").get();

        // Request global top k=3 across 8 OSS Redis replicas: should return 2007 (0.95), 2006 (0.90), 2005 (0.85)
        String top3Json = """
            {
              "query": {
                "redis_knn": {
                  "index": "redis_items",
                  "vector_field": "emb",
                  "vector": [0.2, 0.4, 0.6],
                  "id_field": "ext_id",
                  "k": 3,
                  "target_index": "items",
                  "distance_metric": "cosine"
                }
              },
              "aggs": {
                "tiers": { "terms": { "field": "tier" } }
              }
            }
            """;

        assertResponse(client().prepareSearch("items").setSource(parseSearchSource(top3Json)), resp -> {
            assertThat(resp.getHits().getTotalHits().value(), equalTo(3L));
            assertThat(resp.getHits().getAt(0).getId(), equalTo("2007"));
            assertThat((double) resp.getHits().getAt(0).getScore(), closeTo(0.95, 1e-5));
            assertThat(resp.getHits().getAt(1).getId(), equalTo("2006"));
            assertThat((double) resp.getHits().getAt(1).getScore(), closeTo(0.90, 1e-5));
            assertThat(resp.getHits().getAt(2).getId(), equalTo("2005"));
            assertThat((double) resp.getHits().getAt(2).getScore(), closeTo(0.85, 1e-5));

            Terms tiers = resp.getAggregations().get("tiers");
            assertThat(tiers.getBucketByKey("odd").getDocCount(), equalTo(2L));  // 2007, 2005
            assertThat(tiers.getBucketByKey("even").getDocCount(), equalTo(1L)); // 2006
        });

        // Verify all 8 FT.SEARCH calls hit replicas and 0 hit masters in default scatter mode
        assertThat(masterFtSearchCount.get(), equalTo(0));
        assertThat(replicaFtSearchCount.get(), equalTo(NUM_REDIS_SHARDS));

        // Dynamically switch to redis_knn.cluster.search_mode=coordinator via ClusterSettings and verify
        // exactly 1 FT.SEARCH is dispatched per query instead of scattering across all 8 replicas.
        TimeValue settingsTimeout = TimeValue.timeValueSeconds(10);
        client().admin()
            .cluster()
            .prepareUpdateSettings(settingsTimeout, settingsTimeout)
            .setPersistentSettings(Settings.builder().put("redis_knn.cluster.search_mode", "coordinator").build())
            .get();
        try {
            masterFtSearchCount.set(0);
            replicaFtSearchCount.set(0);
            assertResponse(client().prepareSearch("items").setSource(parseSearchSource(top3Json)), resp -> {
                assertThat(resp.getHits().getTotalHits().value(), equalTo(1L));
            });
            assertThat("coordinator mode must dispatch 0 master calls with replica_preferred", masterFtSearchCount.get(), equalTo(0));
            assertThat("coordinator mode must dispatch exactly 1 FT.SEARCH per query", replicaFtSearchCount.get(), equalTo(1));
        } finally {
            client().admin()
                .cluster()
                .prepareUpdateSettings(settingsTimeout, settingsTimeout)
                .setPersistentSettings(Settings.builder().putNull("redis_knn.cluster.search_mode").build())
                .get();
        }

        // Partial degradation test: fail replica 7 (which held top doc 2007) ->
        // search still succeeds with top 3 from the 7 healthy replicas AND reports sanitized degradation headers!
        ThreadContext threadContext = getInstanceFromNode(ThreadPool.class).getThreadContext();
        redisReplicas.get(7).setHandler(args -> MockRedisServer.errorReply("ERR 10.99.0.7:6379 replica 7 unhealthy"));
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<Throwable> errRef = new AtomicReference<>();
            Map<String, List<String>> responseHeaders = new ConcurrentHashMap<>();
            client().prepareSearch("items").setSource(parseSearchSource(top3Json)).execute(new ActionListener<>() {
                @Override
                public void onResponse(SearchResponse partialResp) {
                    try {
                        responseHeaders.putAll(threadContext.getResponseHeaders());
                        assertThat(partialResp.getHits().getTotalHits().value(), equalTo(3L));
                        assertThat(partialResp.getHits().getAt(0).getId(), equalTo("2006"));
                    } catch (Throwable t) {
                        errRef.set(t);
                    } finally {
                        latch.countDown();
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    errRef.set(e);
                    latch.countDown();
                }
            });
            assertTrue(latch.await(10, TimeUnit.SECONDS));
            if (errRef.get() != null) {
                throw new AssertionError("Partial degradation search failed", errRef.get());
            }
            assertThat(responseHeaders.get(RedisKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
            String reason = responseHeaders.get(RedisKnnService.DEGRADED_REASON_HEADER).get(0);
            assertTrue("Expected sanitized partial failure notice: " + reason, reason.contains("partial shard failure"));
            assertFalse("Must not leak internal IP in partial degradation header: " + reason, reason.contains("10.99.0.7"));
        } finally {
            redisReplicas.get(7).setConnectionHandler(createReplicaHandler(7));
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
