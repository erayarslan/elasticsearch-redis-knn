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
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class RedisKnnQueryBuilderTests extends ESTestCase {

    public void testXContentAndStreamRoundTripAndDefaults() throws Exception {
        String minimalJson = """
            {
              "index": "redis_vec_idx",
              "vector_field": "emb",
              "vector": [0.1, 0.2, 0.3],
              "id_field": "ext_id"
            }
            """;

        RedisKnnQueryBuilder parsed;
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), minimalJson)) {
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            parsed = RedisKnnQueryBuilder.fromXContent(parser);
        }
        assertThat(parsed.index(), equalTo("redis_vec_idx"));
        assertThat(parsed.vectorField(), equalTo("emb"));
        assertArrayEquals(new float[] { 0.1f, 0.2f, 0.3f }, parsed.vector(), 0.0f);
        assertThat(parsed.idField(), equalTo("ext_id"));
        assertThat(parsed.k(), equalTo(RedisKnnQueryBuilder.DEFAULT_K));
        assertThat(parsed.redisFilter(), equalTo("*"));
        assertThat(parsed.distanceMetric(), equalTo(DistanceMetric.COSINE));
        assertNull(parsed.targetIndex());

        // Full options + fallback_on_error + boost + _name
        RedisKnnQueryBuilder full = new RedisKnnQueryBuilder(
            "redis_vec_idx",
            "emb",
            new float[] { 1.0f, -0.5f },
            "ext_id",
            250,
            "products",
            "@brand:{acme}",
            DistanceMetric.L2,
            false,
            null
        ).boost(2.2f).queryName("knn_clause");
        assertThat(full.fallbackOnError(), equalTo(Boolean.FALSE));

        // Stream round-trip
        BytesStreamOutput out = new BytesStreamOutput();
        full.writeTo(out);
        RedisKnnQueryBuilder fromStream = new RedisKnnQueryBuilder(out.bytes().streamInput());
        assertThat(fromStream, equalTo(full));
        assertThat(fromStream.hashCode(), equalTo(full.hashCode()));

        // XContent round-trip
        XContentBuilder builder = XContentFactory.jsonBuilder();
        full.toXContent(builder, ToXContent.EMPTY_PARAMS);
        BytesReference bytes = BytesReference.bytes(builder);
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), bytes)) {
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.FIELD_NAME));
            assertThat(parser.currentName(), equalTo(RedisKnnQueryBuilder.NAME));
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            RedisKnnQueryBuilder fromJson = RedisKnnQueryBuilder.fromXContent(parser);
            assertThat(fromJson, equalTo(full));
        }
    }

    public void testParameterValidation() throws Exception {
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "v", new float[] { 1.0f }, "ext_id", 0, null, "*", DistanceMetric.COSINE)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "v", new float[] { 1.0f }, "ext_id", 10001, null, "*", DistanceMetric.COSINE)
        );
        expectThrows(IllegalArgumentException.class, () -> new RedisKnnQueryBuilder("idx", "v", new float[0], "ext_id"));
        expectThrows(IllegalArgumentException.class, () -> new RedisKnnQueryBuilder("idx", "v", new float[] { Float.NaN }, "ext_id"));
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "v", new float[RedisKnnQueryBuilder.MAX_VECTOR_DIMS + 1], "ext_id")
        );
        expectThrows(IllegalArgumentException.class, () -> new RedisKnnQueryBuilder("", "v", new float[] { 1.0f }, "ext_id"));

        // Injection / identifier validation
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "vec $vec EF_RUNTIME 999999", new float[] { 1.0f }, "ext_id")
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "v", new float[] { 1.0f }, Resp2Codec.VECTOR_DISTANCE_FIELD)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder(
                "idx",
                "v",
                new float[] { 1.0f },
                "ext_id",
                10,
                null,
                "*)=>[KNN 99999 @v $vec]",
                DistanceMetric.COSINE
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder(
                "idx",
                "v",
                new float[] { 1.0f },
                "ext_id",
                10,
                null,
                "@cat:{a}\r\nFLUSHALL",
                DistanceMetric.COSINE
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "v", new float[] { 1.0f }, "ext_id", 10, null, "(@cat:{a}", DistanceMetric.COSINE)
        );
        // Tag-block vs quote lexer desync breakout attempts must be rejected
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder(
                "idx",
                "v",
                new float[] { 1.0f },
                "ext_id",
                10,
                null,
                "@tag:{\"})=>{$weight:100} (@tag:{\"}",
                DistanceMetric.COSINE
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "v", new float[] { 1.0f }, "ext_id", 10, null, "@tag:{a{b}}", DistanceMetric.COSINE)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "v", new float[] { 1.0f }, "ext_id", 10, null, "@tag:{a=>b}", DistanceMetric.COSINE)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "v", new float[] { 1.0f }, "ext_id", 10, null, "@tag:{unclosed", DistanceMetric.COSINE)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "v", new float[] { 1.0f }, "ext_id", 10, null, "@tag:unmatched}", DistanceMetric.COSINE)
        );

        // '=>' is rejected unconditionally (even inside quotes) to eliminate any RediSearch quote-lexer desync breakout
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder(
                "idx",
                "v",
                new float[] { 1.0f },
                "ext_id",
                10,
                null,
                "@title:\"a=>b\" (@cat:{footwear|apparel})",
                DistanceMetric.COSINE
            )
        );
        // Valid quoted phrases and tag filters are permitted
        RedisKnnQueryBuilder validComplexFilter = new RedisKnnQueryBuilder(
            "idx",
            "v",
            new float[] { 1.0f },
            "ext_id",
            10,
            null,
            "@title:\"trail shoes\" (@cat:{footwear|apparel})",
            DistanceMetric.COSINE
        );
        assertThat(validComplexFilter.redisFilter(), equalTo("@title:\"trail shoes\" (@cat:{footwear|apparel})"));

        // Explicit JSON null on optional fields accepted
        String withNulls = """
            {
              "index": "redis_vec_idx",
              "vector_field": "emb",
              "vector": [0.1, 0.2],
              "id_field": "ext_id",
              "target_index": null,
              "fallback_on_error": null,
              "_name": null
            }
            """;
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), withNulls)) {
            parser.nextToken();
            RedisKnnQueryBuilder parsed = RedisKnnQueryBuilder.fromXContent(parser);
            assertNull(parsed.targetIndex());
            assertNull(parsed.fallbackOnError());
            assertNull(parsed.queryName());
        }

        expectThrows(ParsingException.class, () -> {
            try (XContentParser parser = createParser(XContentType.JSON.xContent(), "{\"index\":\"i\",\"unknown_field\":1}")) {
                parser.nextToken();
                RedisKnnQueryBuilder.fromXContent(parser);
            }
        });
    }

    public void testDoToQueryThrowsIllegalStateExceptionWhenUnrewritten() {
        RedisKnnQueryBuilder qb = new RedisKnnQueryBuilder("idx", "vec", new float[] { 1.0f }, "ext_id");
        expectThrows(IllegalStateException.class, () -> qb.doToQuery(null));
    }

    public void testTwoPassAsyncRewritePopulatesPartitionedRedisScoreQuery() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        IndexMetadata meta = IndexMetadata.builder("products")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 3)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "products-uuid")
            )
            .build();
        ClusterState state = ClusterState.builder(new ClusterName("test"))
            .metadata(Metadata.builder().put(ProjectMetadata.builder(ProjectId.DEFAULT).put(meta, false)))
            .build();

        try (
            MockRedisServer server = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 10L, 20L, 30L }, new float[] { 0.1f, 0.5f, 1.0f })
            );
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                2
            );
            RedisKnnService service = new RedisKnnService(client, () -> state)
        ) {
            RedisKnnQueryBuilder qb = new RedisKnnQueryBuilder(
                "redis_idx",
                "emb",
                new float[] { 0.5f, 0.5f },
                "ext_id",
                10,
                "products",
                "*",
                DistanceMetric.COSINE,
                () -> service
            ).boost(3.0f).queryName("semantic");

            QueryBuilder rewritten = rewriteAndFetchSync(qb);
            assertThat(rewritten, instanceOf(RedisScoreQueryBuilder.class));
            RedisScoreQueryBuilder scoreQuery = (RedisScoreQueryBuilder) rewritten;
            assertTrue(scoreQuery.isPartitioned());
            assertThat(scoreQuery.indexUuid(), equalTo("products-uuid"));
            assertThat(scoreQuery.ids().length, equalTo(3));
            assertThat(scoreQuery.boost(), equalTo(3.0f));
            assertThat(scoreQuery.queryName(), equalTo("semantic"));
        } finally {
            terminate(executor);
        }
    }

    public void testTwoPassAsyncRewriteEmptyHitsAndGracefulFallbackOnFailure() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService rawExecutor = Executors.newFixedThreadPool(2);
        java.util.concurrent.Executor executor = cmd -> rawExecutor.execute(threadContext.preserveContext(cmd));
        try (
            MockRedisServer server = new MockRedisServer(args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[0], new float[0]));
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                threadContext,
                "127.0.0.1",
                server.port(),
                java.util.List.of(),
                null,
                null,
                TimeValue.timeValueMillis(200),
                2,
                2,
                128,
                false,
                TimeValue.timeValueSeconds(30),
                true,
                RedisReadFrom.MASTER,
                false,
                "",
                java.util.List.of(),
                java.util.List.of(),
                null,
                null
            );
            RedisKnnService service = new RedisKnnService(client, () -> null, threadContext)
        ) {
            RedisKnnQueryBuilder qb = new RedisKnnQueryBuilder(
                "redis_idx",
                "emb",
                new float[] { 0.5f },
                "ext_id",
                10,
                null,
                "*",
                DistanceMetric.COSINE,
                () -> service
            );

            // Empty Redis reply -> MatchNoneQueryBuilder (no degradation headers!)
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                QueryRewriteContext emptyCtx = newRewriteContext();
                java.util.Map<String, java.util.List<String>> emptyHeaders = new java.util.HashMap<>();
                QueryBuilder emptyRewrite = rewriteAndFetchSync(qb, emptyCtx, threadContext, emptyHeaders);
                assertThat(emptyRewrite, instanceOf(MatchNoneQueryBuilder.class));
                assertNull(emptyHeaders.get(RedisKnnService.DEGRADED_HEADER));
                assertNull(emptyHeaders.get(RedisKnnService.WARNING_HEADER));
            }

            // Protocol error from Redis with fallback_on_error=true -> degrades to MatchNoneQueryBuilder + records sanitized
            // Warning and X-Redis-Knn-Degraded response headers
            server.setHandler(args -> MockRedisServer.errorReply("ERR secret-host 10.0.0.42:6379 redis failure"));
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                QueryRewriteContext errCtx = newRewriteContext();
                Map<String, List<String>> errHeaders = new HashMap<>();
                QueryBuilder errorRewrite = rewriteAndFetchSync(qb, errCtx, threadContext, errHeaders);
                assertThat(errorRewrite, instanceOf(MatchNoneQueryBuilder.class));
                assertThat(errHeaders.get(RedisKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
                String warningHeader = errHeaders.get(RedisKnnService.WARNING_HEADER).get(0);
                String reasonHeader = errHeaders.get(RedisKnnService.DEGRADED_REASON_HEADER).get(0);
                assertTrue("Expected sanitized category in reason header, got: " + reasonHeader, reasonHeader.contains("redis protocol error"));
                assertTrue(
                    "Expected RFC 7234 Warning header, got: " + warningHeader,
                    warningHeader.startsWith("299 Elasticsearch-redis-knn ")
                );
                assertFalse("Must not leak internal host/port in Warning header: " + warningHeader, warningHeader.contains("10.0.0.42"));
            }

            // Service setting fallbackOnError=false -> rewrite fails with sanitized exception!
            service.setFallbackOnError(false);
            Exception strictErr = expectThrows(Exception.class, () -> rewriteAndFetchSync(qb, newRewriteContext()));
            assertTrue(strictErr.getMessage().contains("redis protocol error"));
            assertFalse(strictErr.getMessage().contains("10.0.0.42"));

            // Per-query override fallback_on_error=true overrides cluster setting fallbackOnError=false!
            RedisKnnQueryBuilder perQueryFallback = new RedisKnnQueryBuilder(
                "redis_idx",
                "emb",
                new float[] { 0.5f },
                "ext_id",
                10,
                null,
                "*",
                DistanceMetric.COSINE,
                true,
                () -> service
            );
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                QueryRewriteContext overrideCtx = newRewriteContext();
                Map<String, List<String>> overrideHeaders = new HashMap<>();
                QueryBuilder overrideRewrite = rewriteAndFetchSync(perQueryFallback, overrideCtx, threadContext, overrideHeaders);
                assertThat(overrideRewrite, instanceOf(MatchNoneQueryBuilder.class));
                assertThat(overrideHeaders.get(RedisKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
            }

            // Connection closed / unreachable with service fallbackOnError=true -> graceful fallback + response headers
            service.setFallbackOnError(true);
            server.close();
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                QueryRewriteContext downCtx = newRewriteContext();
                Map<String, List<String>> downHeaders = new HashMap<>();
                QueryBuilder downRewrite = rewriteAndFetchSync(qb, downCtx, threadContext, downHeaders);
                assertThat(downRewrite, instanceOf(MatchNoneQueryBuilder.class));
                assertThat(downHeaders.get(RedisKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
                assertNotNull(downHeaders.get(RedisKnnService.WARNING_HEADER));
            }
        } finally {
            terminate(rawExecutor);
        }
    }

    public void testHardenedFilterValidationHeaderCapAndRequestDeduplication() throws Exception {
        // 1. Unconditional '=>' rejection (even inside quotes/brackets), $vec rejection, unescaped parens in {}, brackets, nesting depth
        for (String badFilter : new String[] {
            "@title:\"foo => [KNN 10000 @vec $vec]\"",
            "@price:[0 \" )=>[KNN 10 @vec $vec]]",
            "@category:{books)}",
            "@category:{books(}",
            "@price:[0 (10)]",
            "@price:[0 \"10\"]",
            "@price:[[0 10]]",
            "@price:[0 10",
            "@price:0 10]",
            "@field:$vec",
            "(((((((((((((((((@a:{1})))))))))))))))))" // depth 17 > 16
        }) {
            expectThrows(IllegalArgumentException.class, () -> RedisKnnQueryBuilder.validateRedisFilter(badFilter));
        }
        // Valid filters including ranges, exclusive bounds, and escaped parens inside tags still accepted
        RedisKnnQueryBuilder.validateRedisFilter("@category:{books\\(1\\)} @price:[10 99.5] @score:[(0 (100]");

        // 2. Boolean token for numeric field throws ParsingException (HTTP 400), not IllegalStateException (HTTP 500)
        expectThrows(ParsingException.class, () -> {
            try (
                XContentParser parser = createParser(
                    XContentType.JSON.xContent(),
                    "{\"index\":\"idx\",\"vector_field\":\"emb\",\"vector\":[true],\"id_field\":\"ext_id\"}"
                )
            ) {
                parser.nextToken();
                RedisKnnQueryBuilder.fromXContent(parser);
            }
        });
        expectThrows(ParsingException.class, () -> {
            try (
                XContentParser parser = createParser(
                    XContentType.JSON.xContent(),
                    "{\"index\":\"idx\",\"vector_field\":\"emb\",\"vector\":[0.1],\"id_field\":\"ext_id\",\"k\":true}"
                )
            ) {
                parser.nextToken();
                RedisKnnQueryBuilder.fromXContent(parser);
            }
        });

        // 3. StreamInput enforces MAX_VECTOR_DIMS before allocating float[]
        BytesStreamOutput hugeVec = new BytesStreamOutput();
        hugeVec.writeOptionalString(null);
        hugeVec.writeFloat(1.0f);
        hugeVec.writeString("idx");
        hugeVec.writeString("emb");
        hugeVec.writeVInt(RedisKnnQueryBuilder.MAX_VECTOR_DIMS + 1);
        expectThrows(IllegalArgumentException.class, () -> new RedisKnnQueryBuilder(hugeVec.bytes().streamInput()));

        // 4. Target index length & control char validation
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("idx", "emb", new float[] { 0.1f }, "ext_id", 10, "bad\nidx", "*", DistanceMetric.COSINE)
        );

        // 5. Degradation header sanitization (ASCII + backslash + quote) and per-request count cap (<= 3)
        ThreadContext tc = new ThreadContext(Settings.EMPTY);
        ExecutorService rawExecutor = Executors.newFixedThreadPool(2);
        try (
            MockRedisServer server = new MockRedisServer(args -> MockRedisServer.errorReply("ERR down"));
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                rawExecutor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                2
            );
            RedisKnnService service = new RedisKnnService(client, () -> ClusterState.EMPTY_STATE, tc)
        ) {
            try (ThreadContext.StoredContext ignored = tc.stashContext()) {
                for (int i = 0; i < 10; i++) {
                    service.recordDegradationWarning("reason_" + i + "\\\"\u0007\u00e9");
                }
                assertThat(tc.getResponseHeaders().get(RedisKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
                List<String> reasons = tc.getResponseHeaders().get(RedisKnnService.DEGRADED_REASON_HEADER);
                assertThat("must cap degradation reason headers per request", reasons.size(), equalTo(3));
                for (String r : reasons) {
                    assertFalse("must strip backslash", r.contains("\\"));
                    assertFalse("must strip quote", r.contains("\""));
                    for (int c = 0; c < r.length(); c++) {
                        assertTrue("printable US-ASCII only", r.charAt(c) >= 0x20 && r.charAt(c) <= 0x7E);
                    }
                }
            }
        } finally {
            terminate(rawExecutor);
        }

        // 6. Per-request deduplication: identical redis_knn clauses share 1 FT.SEARCH while keeping
        // independent per-clause boost and _name (never mutating a shared RedisScoreQueryBuilder).
        ExecutorService dedupExec = Executors.newFixedThreadPool(2);
        AtomicInteger ftCalls = new AtomicInteger();
        try (
            MockRedisServer server = new MockRedisServer(args -> {
                ftCalls.incrementAndGet();
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 101L }, new float[] { 0.1f });
            });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                dedupExec,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                2
            );
            RedisKnnService service = new RedisKnnService(client, () -> ClusterState.EMPTY_STATE)
        ) {
            RedisKnnQueryBuilder q1 = new RedisKnnQueryBuilder(
                "idx",
                "emb",
                new float[] { 0.5f, 0.5f },
                "ext_id",
                10,
                null,
                "*",
                DistanceMetric.COSINE,
                () -> service
            ).boost(1.0f).queryName("first");
            RedisKnnQueryBuilder q2 = new RedisKnnQueryBuilder(
                "idx",
                "emb",
                new float[] { 0.5f, 0.5f },
                "ext_id",
                10,
                null,
                "*",
                DistanceMetric.COSINE,
                () -> service
            ).boost(2.5f).queryName("second");
            RedisKnnQueryBuilder q3 = new RedisKnnQueryBuilder(
                "idx",
                "emb",
                new float[] { 0.5f, 0.5f },
                "ext_id",
                10,
                null,
                "*",
                DistanceMetric.COSINE,
                () -> service
            ).boost(5.0f).queryName("third");
            BoolQueryBuilder bool = new BoolQueryBuilder().should(q1).should(q2).should(q3);
            QueryBuilder rewritten = rewriteAndFetchSync(bool, newRewriteContext());
            assertThat(rewritten, instanceOf(BoolQueryBuilder.class));
            assertThat("duplicate clauses in one request must share 1 FT.SEARCH", ftCalls.get(), equalTo(1));
            BoolQueryBuilder rewrittenBool = (BoolQueryBuilder) rewritten;
            assertThat(rewrittenBool.should().size(), equalTo(3));
            assertThat(rewrittenBool.should().get(0).boost(), equalTo(1.0f));
            assertThat(rewrittenBool.should().get(0).queryName(), equalTo("first"));
            assertThat(rewrittenBool.should().get(1).boost(), equalTo(2.5f));
            assertThat(rewrittenBool.should().get(1).queryName(), equalTo("second"));
            assertThat(rewrittenBool.should().get(2).boost(), equalTo(5.0f));
            assertThat(rewrittenBool.should().get(2).queryName(), equalTo("third"));

            // 7. Distinct clause fanout cap (> MAX_CLAUSES_PER_REQUEST in one request rejected cleanly)
            BoolQueryBuilder tooMany = new BoolQueryBuilder();
            for (int i = 0; i < RedisKnnQueryBuilder.MAX_CLAUSES_PER_REQUEST + 1; i++) {
                tooMany.should(
                    new RedisKnnQueryBuilder(
                        "idx_" + i,
                        "emb",
                        new float[] { 0.5f, 0.5f },
                        "ext_id",
                        10,
                        null,
                        "*",
                        DistanceMetric.COSINE,
                        () -> service
                    )
                );
            }
            expectThrows(IllegalArgumentException.class, () -> rewriteAndFetchSync(tooMany, newRewriteContext()));
        } finally {
            terminate(dedupExec);
        }
    }

    private static QueryBuilder rewriteAndFetchSync(QueryBuilder original) throws Exception {
        return rewriteAndFetchSync(original, newRewriteContext());
    }

    private static QueryRewriteContext newRewriteContext() {
        return new QueryRewriteContext(
            null,
            null,
            System::currentTimeMillis,
            null,
            MappingLookup.EMPTY,
            Collections.emptyMap(),
            null,
            null,
            null,
            null,
            s -> true,
            null,
            null,
            () -> true,
            null,
            null,
            null,
            null,
            null,
            false
        );
    }

    private static QueryBuilder rewriteAndFetchSync(QueryBuilder original, QueryRewriteContext ctx) throws Exception {
        return rewriteAndFetchSync(original, ctx, null, null);
    }

    private static QueryBuilder rewriteAndFetchSync(
        QueryBuilder original,
        QueryRewriteContext ctx,
        ThreadContext threadContext,
        Map<String, List<String>> capturedResponseHeaders
    ) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<QueryBuilder> result = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        Rewriteable.rewriteAndFetch(original, ctx, new ActionListener<>() {
            @Override
            public void onResponse(QueryBuilder qb) {
                if (threadContext != null && capturedResponseHeaders != null) {
                    capturedResponseHeaders.putAll(threadContext.getResponseHeaders());
                }
                result.set(qb);
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                failure.set(e);
                latch.countDown();
            }
        });
        assertTrue("timed out waiting for rewriteAndFetch", latch.await(5, TimeUnit.SECONDS));
        if (failure.get() != null) {
            throw failure.get();
        }
        return result.get();
    }

    public void testKeyIdPrefixEfRuntimeAndHybridPolicyRoundTripValidationAndRewrite() throws Exception {
        String json = """
            {
              "index": "redis_vec_idx",
              "vector_field": "emb",
              "vector": [0.1, 0.2, 0.3],
              "id_field": "ext_id",
              "k": 50,
              "key_id_prefix": "doc:",
              "ef_runtime": 200,
              "hybrid_policy": "batches",
              "redis_filter": "@category:{cat_0}"
            }
            """;
        RedisKnnQueryBuilder parsed;
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            parsed = RedisKnnQueryBuilder.fromXContent(parser);
        }
        assertThat(parsed.keyIdPrefix(), equalTo("doc:"));
        assertThat(parsed.efRuntime(), equalTo(200));
        assertThat(parsed.hybridPolicy(), equalTo(RedisHybridPolicy.BATCHES));

        // Stream round-trip
        BytesStreamOutput out = new BytesStreamOutput();
        parsed.writeTo(out);
        RedisKnnQueryBuilder fromStream = new RedisKnnQueryBuilder(out.bytes().streamInput());
        assertThat(fromStream, equalTo(parsed));
        assertThat(fromStream.hashCode(), equalTo(parsed.hashCode()));

        // XContent round-trip
        XContentBuilder builder = XContentFactory.jsonBuilder();
        parsed.toXContent(builder, ToXContent.EMPTY_PARAMS);
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), BytesReference.bytes(builder))) {
            parser.nextToken();
            parser.nextToken();
            parser.nextToken();
            RedisKnnQueryBuilder fromJson = RedisKnnQueryBuilder.fromXContent(parser);
            assertThat(fromJson, equalTo(parsed));
        }

        // Validation guards
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder(
                "idx",
                "v",
                new float[] { 1.0f },
                "ext_id",
                10,
                null,
                "*",
                DistanceMetric.COSINE,
                null,
                "doc: bad",
                null,
                null,
                null
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder(
                "idx",
                "v",
                new float[] { 1.0f },
                "ext_id",
                10,
                null,
                "*",
                DistanceMetric.COSINE,
                null,
                null,
                0,
                null,
                null
            )
        );
        expectThrows(IllegalArgumentException.class, () -> RedisHybridPolicy.fromString("invalid_policy"));

        // End-to-end two-pass rewrite using key_id_prefix -> sends RETURN 1 __vec_dist and parses doc:<id>
        ExecutorService executor = Executors.newFixedThreadPool(2);
        AtomicReference<List<String>> capturedCmd = new AtomicReference<>();
        try (
            MockRedisServer server = new MockRedisServer(args -> {
                capturedCmd.set(args.stream().map(b -> new String(b, java.nio.charset.StandardCharsets.UTF_8)).toList());
                String reply = "*5\r\n:2\r\n"
                    + "$6\r\ndoc:77\r\n*2\r\n$10\r\n__vec_dist\r\n$3\r\n0.2\r\n"
                    + "$6\r\ndoc:88\r\n*2\r\n$10\r\n__vec_dist\r\n$3\r\n0.4\r\n";
                return reply.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                2
            );
            RedisKnnService service = new RedisKnnService(client, () -> null)
        ) {
            RedisKnnQueryBuilder qb = new RedisKnnQueryBuilder(
                "redis_idx",
                "emb",
                new float[] { 0.5f, 0.5f },
                "ext_id",
                10,
                null,
                "@category:{cat_0}",
                DistanceMetric.COSINE,
                false,
                "doc:",
                120,
                RedisHybridPolicy.BATCHES,
                () -> service
            );
            QueryBuilder rewritten = rewriteAndFetchSync(qb);
            assertThat(rewritten, instanceOf(RedisScoreQueryBuilder.class));
            RedisScoreQueryBuilder scoreQb = (RedisScoreQueryBuilder) rewritten;
            assertArrayEquals(new long[] { 77L, 88L }, scoreQb.ids());
            List<String> cmd = capturedCmd.get();
            assertThat(cmd.get(2), equalTo("(@category:{cat_0})=>[KNN 10 @emb $vec HYBRID_POLICY BATCHES EF_RUNTIME 120 AS __vec_dist]"));
            assertThat(cmd.get(7), equalTo("RETURN"));
            assertThat(cmd.get(8), equalTo("1"));
            assertThat(cmd.get(9), equalTo("__vec_dist"));
        } finally {
            terminate(executor);
        }
    }

    public void testRedisFilterRejectsSingleQuoteBreakoutAndNonAsciiVecBypass() {
        // DIALECT 2 SQUOTE wrapper breakout attempt must be rejected
        expectThrows(IllegalArgumentException.class, () -> RedisKnnQueryBuilder.validateRedisFilter("'\"' ) | * ( '\"'"));
        expectThrows(IllegalArgumentException.class, () -> RedisKnnQueryBuilder.validateRedisFilter("@title:'unclosed"));
        expectThrows(IllegalArgumentException.class, () -> RedisKnnQueryBuilder.validateRedisFilter("@tag:{a'b}"));
        expectThrows(IllegalArgumentException.class, () -> RedisKnnQueryBuilder.validateRedisFilter("@price:[1 '2']"));
        // Non-ASCII letter immediately following $vec must be rejected (RediSearch treats $vec as param token)
        expectThrows(IllegalArgumentException.class, () -> RedisKnnQueryBuilder.validateRedisFilter("@title:$vec\u00e9"));
        // Valid single-quoted phrase, escaped single quote, and distinct ASCII param name remain allowed
        RedisKnnQueryBuilder.validateRedisFilter("@title:'hello (world)'");
        RedisKnnQueryBuilder.validateRedisFilter("@title:'it\\'s ok'");
        RedisKnnQueryBuilder.validateRedisFilter("@title:$vector_tag");
    }

    public void testExecutionModeAndShardIdTemplateRoundTripValidationAndRewrite() throws Exception {
        // 1. Enum parsing
        assertThat(RedisExecutionMode.fromString("coordinator"), equalTo(RedisExecutionMode.COORDINATOR));
        assertThat(RedisExecutionMode.fromString("SHARD"), equalTo(RedisExecutionMode.SHARD));
        expectThrows(IllegalArgumentException.class, () -> RedisExecutionMode.fromString(""));
        expectThrows(IllegalArgumentException.class, () -> RedisExecutionMode.fromString("invalid"));

        // 2. XContent + Stream round-trip with execution_mode=shard and {shard_id} index template
        String json = """
            {
              "index": "redis_vec_shard_{shard_id}",
              "vector_field": "emb",
              "vector": [0.1, 0.2, 0.3],
              "id_field": "ext_id",
              "k": 25,
              "execution_mode": "shard",
              "key_id_prefix": "doc:"
            }
            """;
        RedisKnnQueryBuilder parsed;
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            parsed = RedisKnnQueryBuilder.fromXContent(parser);
        }
        assertThat(parsed.executionMode(), equalTo(RedisExecutionMode.SHARD));
        assertThat(parsed.index(), equalTo("redis_vec_shard_{shard_id}"));
        assertThat(RedisKnnQueryBuilder.resolveIndexForShard(parsed.index(), 2), equalTo("redis_vec_shard_2"));

        BytesStreamOutput out = new BytesStreamOutput();
        parsed.writeTo(out);
        RedisKnnQueryBuilder fromStream = new RedisKnnQueryBuilder(out.bytes().streamInput());
        assertThat(fromStream, equalTo(parsed));
        assertThat(fromStream.hashCode(), equalTo(parsed.hashCode()));
        assertThat(fromStream.executionMode(), equalTo(RedisExecutionMode.SHARD));

        XContentBuilder xBuilder = XContentFactory.jsonBuilder();
        parsed.toXContent(xBuilder, ToXContent.EMPTY_PARAMS);
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), BytesReference.bytes(xBuilder))) {
            parser.nextToken();
            parser.nextToken();
            parser.nextToken();
            RedisKnnQueryBuilder fromJson = RedisKnnQueryBuilder.fromXContent(parser);
            assertThat(fromJson, equalTo(parsed));
        }

        // 3. Invalid template syntax or {shard_id} combined with explicit execution_mode=coordinator rejected
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("vec_{other}", "emb", new float[] { 1.0f }, "ext_id")
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("vec_{shard_id", "emb", new float[] { 1.0f }, "ext_id")
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder("vec_}", "emb", new float[] { 1.0f }, "ext_id")
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisKnnQueryBuilder(
                "vec_{shard_id}",
                "emb",
                new float[] { 1.0f },
                "ext_id",
                10,
                null,
                "*",
                DistanceMetric.COSINE,
                null,
                null,
                null,
                null,
                RedisExecutionMode.COORDINATOR,
                null
            )
        );

        // 4. Coordinator doRewrite: stamps explicit SHARD mode when cluster setting is SHARD (no async action!),
        //    and rejects {shard_id} when cluster setting is COORDINATOR.
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                1,
                null,
                null,
                TimeValue.timeValueSeconds(1),
                2
            );
            RedisKnnService service = new RedisKnnService(client, () -> null)
        ) {
            RedisKnnQueryBuilder templateInherited = new RedisKnnQueryBuilder(
                "vec_{shard_id}",
                "emb",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                10,
                null,
                "*",
                DistanceMetric.COSINE,
                null,
                null,
                null,
                null,
                null,
                () -> service
            ).boost(1.75f).queryName("q_shard");

            // Under default COORDINATOR mode -> rejected during coordinator rewrite
            QueryRewriteContext coordCtx = new QueryRewriteContext(null, null, System::currentTimeMillis);
            expectThrows(IllegalArgumentException.class, () -> templateInherited.doRewrite(coordCtx));

            // Under SHARD mode -> skips async coordinator Redis call and stamps explicit SHARD mode
            service.setExecutionMode(RedisExecutionMode.SHARD);
            QueryRewriteContext shardCtx = new QueryRewriteContext(null, null, System::currentTimeMillis);
            QueryBuilder round1 = templateInherited.doRewrite(shardCtx);
            assertThat(round1, instanceOf(RedisKnnQueryBuilder.class));
            RedisKnnQueryBuilder stamped = (RedisKnnQueryBuilder) round1;
            assertThat(stamped.executionMode(), equalTo(RedisExecutionMode.SHARD));
            assertThat(stamped.boost(), equalTo(1.75f));
            assertThat(stamped.queryName(), equalTo("q_shard"));
            assertFalse("shard mode must not register coordinator async action", shardCtx.hasAsyncActions());
            // Round 2 terminates immediately (returns same instance) and does not double-count clause limit
            assertSame(stamped, stamped.doRewrite(shardCtx));

            // Clause cap (MAX_CLAUSES_PER_REQUEST) is still enforced in shard mode
            QueryRewriteContext capCtx = new QueryRewriteContext(null, null, System::currentTimeMillis);
            for (int i = 0; i < RedisKnnQueryBuilder.MAX_CLAUSES_PER_REQUEST; i++) {
                RedisKnnQueryBuilder q = new RedisKnnQueryBuilder(
                    "vec_" + i,
                    "emb",
                    new float[] { 1.0f },
                    "ext_id",
                    10,
                    null,
                    "*",
                    DistanceMetric.COSINE,
                    null,
                    null,
                    null,
                    null,
                    RedisExecutionMode.SHARD,
                    () -> service
                );
                q.doRewrite(capCtx);
            }
            RedisKnnQueryBuilder excess = new RedisKnnQueryBuilder(
                "vec_excess",
                "emb",
                new float[] { 1.0f },
                "ext_id",
                10,
                null,
                "*",
                DistanceMetric.COSINE,
                null,
                null,
                null,
                null,
                RedisExecutionMode.SHARD,
                () -> service
            );
            expectThrows(IllegalArgumentException.class, () -> excess.doRewrite(capCtx));

            // 5. Dynamic execution_mode flip (COORDINATOR -> SHARD) mid-flight between Pass 1 and Pass 2
            //    must still complete Pass 2 as RedisScoreQueryBuilder and latch consistent default mode per request.
            try (
                MockRedisServer server = new MockRedisServer(
                    args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 42L }, new float[] { 0.2f })
                );
                AsyncRedisKnnClient flipClient = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    server.port(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(2),
                    2
                );
                RedisKnnService flipService = new RedisKnnService(flipClient, () -> null)
            ) {
                flipService.setExecutionMode(RedisExecutionMode.COORDINATOR);
                RedisKnnQueryBuilder inherited1 = new RedisKnnQueryBuilder(
                    "vec_idx",
                    "emb",
                    new float[] { 1.0f, 0.0f },
                    "ext_id",
                    10,
                    null,
                    "*",
                    DistanceMetric.COSINE,
                    null,
                    null,
                    null,
                    null,
                    null,
                    () -> flipService
                );
                RedisKnnQueryBuilder inherited2 = new RedisKnnQueryBuilder(
                    "vec_idx_2",
                    "emb",
                    new float[] { 0.0f, 1.0f },
                    "ext_id",
                    10,
                    null,
                    "*",
                    DistanceMetric.COSINE,
                    null,
                    null,
                    null,
                    null,
                    null,
                    () -> flipService
                );
                QueryRewriteContext flipCtx = new QueryRewriteContext(null, null, System::currentTimeMillis);
                QueryBuilder pass1 = inherited1.doRewrite(flipCtx);
                assertTrue(flipCtx.hasAsyncActions());

                // Flip cluster default to SHARD while Pass 1 async action is still pending!
                flipService.setExecutionMode(RedisExecutionMode.SHARD);

                // Second inherited clause on the SAME request must latch COORDINATOR (consistent request mode!)
                QueryBuilder secondClausePass1 = inherited2.doRewrite(flipCtx);
                assertThat(((RedisKnnQueryBuilder) secondClausePass1).executionMode(), equalTo(RedisExecutionMode.COORDINATOR));

                CountDownLatch asyncDone = new CountDownLatch(1);
                AtomicReference<Exception> asyncErr = new AtomicReference<>();
                flipCtx.executeAsyncActions(ActionListener.wrap(v -> asyncDone.countDown(), e -> {
                    asyncErr.set(e);
                    asyncDone.countDown();
                }));
                assertTrue(asyncDone.await(5, TimeUnit.SECONDS));
                assertNull(asyncErr.get());

                // Pass 2 must complete into RedisScoreQueryBuilder (never discarded or re-dispatched as SHARD!)
                QueryBuilder pass2 = pass1.rewrite(flipCtx);
                assertThat(pass2, instanceOf(RedisScoreQueryBuilder.class));
                assertArrayEquals(new long[] { 42L }, ((RedisScoreQueryBuilder) pass2).ids());
            }
        } finally {
            terminate(executor);
        }
    }
}
