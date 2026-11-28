/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.plugin.redisknn;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MappingLookup;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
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

        // Quoted => inside a valid filter string and valid tag filters are permitted
        RedisKnnQueryBuilder quotedArrow = new RedisKnnQueryBuilder(
            "idx",
            "v",
            new float[] { 1.0f },
            "ext_id",
            10,
            null,
            "@title:\"a=>b\" (@cat:{footwear|apparel})",
            DistanceMetric.COSINE
        );
        assertThat(quotedArrow.redisFilter(), equalTo("@title:\"a=>b\" (@cat:{footwear|apparel})"));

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
        ClusterState state = ClusterState.builder(new ClusterName("test")).metadata(Metadata.builder().put(meta, false)).build();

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
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (
            MockRedisServer server = new MockRedisServer(args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[0], new float[0]));
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueMillis(200),
                2
            );
            RedisKnnService service = new RedisKnnService(client, () -> null)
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

            // Empty Redis reply -> MatchNoneQueryBuilder (no phase failure!)
            QueryRewriteContext emptyCtx = newRewriteContext();
            QueryBuilder emptyRewrite = rewriteAndFetchSync(qb, emptyCtx);
            assertThat(emptyRewrite, instanceOf(MatchNoneQueryBuilder.class));
            assertTrue(emptyCtx.phaseFailures().isEmpty());

            // Protocol error from Redis with fallback_on_error=true -> degrades to MatchNoneQueryBuilder + records sanitized
            // SearchPhaseFailure
            server.setHandler(args -> MockRedisServer.errorReply("ERR secret-host 10.0.0.42:6379 redis failure"));
            QueryRewriteContext errCtx = newRewriteContext();
            QueryBuilder errorRewrite = rewriteAndFetchSync(qb, errCtx);
            assertThat(errorRewrite, instanceOf(MatchNoneQueryBuilder.class));
            assertThat(errCtx.phaseFailures().size(), equalTo(1));
            assertThat(errCtx.phaseFailures().get(0).phase(), equalTo(RedisKnnQueryBuilder.NAME));
            String sanitizedMsg = errCtx.phaseFailures().get(0).cause().getMessage();
            assertTrue("Expected sanitized category, got: " + sanitizedMsg, sanitizedMsg.contains("redis protocol error"));
            assertFalse("Must not leak internal host/port in phase_failures: " + sanitizedMsg, sanitizedMsg.contains("10.0.0.42"));
            assertNull("Sanitized phase failure must not attach raw cause chain", errCtx.phaseFailures().get(0).cause().getCause());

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
            QueryRewriteContext overrideCtx = newRewriteContext();
            QueryBuilder overrideRewrite = rewriteAndFetchSync(perQueryFallback, overrideCtx);
            assertThat(overrideRewrite, instanceOf(MatchNoneQueryBuilder.class));
            assertThat(overrideCtx.phaseFailures().size(), equalTo(1));

            // Connection closed / unreachable with service fallbackOnError=true -> graceful fallback + SearchPhaseFailure
            service.setFallbackOnError(true);
            server.close();
            QueryRewriteContext downCtx = newRewriteContext();
            QueryBuilder downRewrite = rewriteAndFetchSync(qb, downCtx);
            assertThat(downRewrite, instanceOf(MatchNoneQueryBuilder.class));
            assertThat(downCtx.phaseFailures().size(), equalTo(1));
            assertThat(downCtx.phaseFailures().get(0).phase(), equalTo(RedisKnnQueryBuilder.NAME));
        } finally {
            terminate(executor);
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
            false,
            false
        );
    }

    private static QueryBuilder rewriteAndFetchSync(QueryBuilder original, QueryRewriteContext ctx) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<QueryBuilder> result = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        Rewriteable.rewriteAndFetch(original, ctx, new ActionListener<>() {
            @Override
            public void onResponse(QueryBuilder qb) {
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
}
