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

import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;

/**
 * End-to-end single-node Elasticsearch integration test verifying Redis Sentinel mode
 * ({@code redis_knn.sentinel.enabled=true}) with separate Sentinel and Redis data-node keystore
 * credentials and {@code replica_preferred} routing (without sending cluster {@code READONLY}).
 */
public class RedisKnnSentinelPluginSingleNodeTests extends ESSingleNodeTestCase {

    private static final String SENTINEL_PASS = "sentinel_pw_123";
    private static final String DATA_USER = "es_vec";
    private static final String DATA_PASS = "data_pw_456";

    private static MockRedisServer sentinelServer;
    private static MockRedisServer masterServer;
    private static MockRedisServer replicaServer;
    private static AtomicInteger replicaSearchCount;
    private static AtomicInteger masterSearchCount;

    @BeforeClass
    public static void startSentinelTopology() throws Exception {
        replicaSearchCount = new AtomicInteger();
        masterSearchCount = new AtomicInteger();

        masterServer = new MockRedisServer((ctx, args) -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            if ("AUTH".equals(cmd)) {
                ctx.authenticated = true;
                return MockRedisServer.simpleOk();
            }
            masterSearchCount.incrementAndGet();
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 10L, 20L }, new float[] { 0.2f, 0.6f });
        });

        replicaServer = new MockRedisServer((ctx, args) -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            if ("AUTH".equals(cmd)) {
                if (args.size() == 3
                    && DATA_USER.equals(new String(args.get(1), StandardCharsets.UTF_8))
                    && DATA_PASS.equals(new String(args.get(2), StandardCharsets.UTF_8))) {
                    ctx.authenticated = true;
                    return MockRedisServer.simpleOk();
                }
                return MockRedisServer.errorReply("WRONGPASS invalid data credentials");
            }
            if (ctx.authenticated == false) {
                return MockRedisServer.errorReply("NOAUTH Authentication required.");
            }
            if ("READONLY".equals(cmd)) {
                return MockRedisServer.errorReply("ERR This instance has cluster support disabled");
            }
            replicaSearchCount.incrementAndGet();
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 10L, 20L }, new float[] { 0.2f, 0.6f });
        });

        RedisEndpoint masterEp = new RedisEndpoint("127.0.0.1", masterServer.port());
        RedisEndpoint replicaEp = new RedisEndpoint("127.0.0.1", replicaServer.port());

        sentinelServer = new MockRedisServer((ctx, args) -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            if ("AUTH".equals(cmd)) {
                if (args.size() == 2 && SENTINEL_PASS.equals(new String(args.get(1), StandardCharsets.UTF_8))) {
                    ctx.authenticated = true;
                    return MockRedisServer.simpleOk();
                }
                return MockRedisServer.errorReply("WRONGPASS invalid sentinel password");
            }
            if (ctx.authenticated == false) {
                return MockRedisServer.errorReply("NOAUTH Authentication required.");
            }
            String sub = new String(args.get(1), StandardCharsets.US_ASCII);
            if ("GET-MASTER-ADDR-BY-NAME".equals(sub)) {
                return MockRedisServer.encodeSentinelMasterAddrReply(masterEp);
            }
            if ("REPLICAS".equals(sub)) {
                return MockRedisServer.encodeSentinelReplicasReply(
                    List.of(new MockRedisServer.SentinelReplicaInfo(replicaEp, "slave", "ok"))
                );
            }
            return MockRedisServer.errorReply("ERR unknown command");
        });
    }

    @AfterClass
    public static void stopSentinelTopology() throws Exception {
        if (sentinelServer != null) {
            sentinelServer.close();
            sentinelServer = null;
        }
        if (replicaServer != null) {
            replicaServer.close();
            replicaServer = null;
        }
        if (masterServer != null) {
            masterServer.close();
            masterServer = null;
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(RedisKnnPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        try {
            MockSecureSettings secureSettings = new MockSecureSettings();
            secureSettings.setString("redis_knn.username", DATA_USER);
            secureSettings.setString("redis_knn.password", DATA_PASS);
            secureSettings.setString("redis_knn.sentinel.password", SENTINEL_PASS);
            return Settings.builder()
                .put(super.nodeSettings())
                .setSecureSettings(secureSettings)
                .put("redis_knn.sentinel.enabled", true)
                .put("redis_knn.sentinel.master", "mymaster")
                .putList("redis_knn.sentinel.nodes", List.of("127.0.0.1:" + sentinelServer.port()))
                .put("redis_knn.cluster.read_from", "replica_preferred")
                .put("redis_knn.timeout", "3s")
                .build();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public void testSentinelEndToEndSearchViaHealthyReplica() throws Exception {
        replicaSearchCount.set(0);
        masterSearchCount.set(0);

        String mapping = """
            {
              "properties": {
                "ext_id": { "type": "long" },
                "title": { "type": "text" }
              }
            }
            """;
        client().admin()
            .indices()
            .prepareCreate("docs")
            .setSettings(Settings.builder().put("index.number_of_shards", 2).put("index.number_of_replicas", 0))
            .setMapping(mapping)
            .get();

        client().prepareIndex("docs").setId("10").setSource("{\"ext_id\":10,\"title\":\"alpha\"}", XContentType.JSON).get();
        client().prepareIndex("docs").setId("20").setSource("{\"ext_id\":20,\"title\":\"beta\"}", XContentType.JSON).get();
        client().admin().indices().prepareRefresh("docs").get();

        String searchJson = """
            {
              "query": {
                "redis_knn": {
                  "index": "redis_docs",
                  "vector_field": "emb",
                  "vector": [0.5, 0.5],
                  "id_field": "ext_id",
                  "k": 5,
                  "target_index": "docs",
                  "distance_metric": "cosine"
                }
              }
            }
            """;

        assertResponse(client().prepareSearch("docs").setSource(parseSearchSource(searchJson)), resp -> {
            assertThat(resp.getHits().getTotalHits().value(), equalTo(2L));
            assertThat(resp.getHits().getAt(0).getId(), equalTo("10"));
            assertThat((double) resp.getHits().getAt(0).getScore(), closeTo(0.90, 1e-5));
            assertThat(resp.getHits().getAt(1).getId(), equalTo("20"));
            assertThat((double) resp.getHits().getAt(1).getScore(), closeTo(0.70, 1e-5));
        });

        assertThat(masterSearchCount.get(), equalTo(0));
        assertThat(replicaSearchCount.get(), equalTo(1));
    }

    private SearchSourceBuilder parseSearchSource(String json) throws Exception {
        NamedXContentRegistry registry = getInstanceFromNode(NamedXContentRegistry.class);
        XContentParserConfiguration config = XContentParserConfiguration.EMPTY.withRegistry(registry);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(config, json)) {
            return new SearchSourceBuilder().parseXContent(parser, true, f -> true);
        }
    }
}
