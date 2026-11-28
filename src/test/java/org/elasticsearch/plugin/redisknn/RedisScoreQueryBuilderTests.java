/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.plugin.redisknn;

import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MapperMetrics;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.SearchExecutionContextHelper;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.util.Collections;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;

public class RedisScoreQueryBuilderTests extends ESTestCase {

    public void testDeltaEncodedStreamSerializationPartitioned() throws Exception {
        // Shard 0: [0, 5, 1000]
        // Shard 1: empty
        // Shard 2: [42, Long.MAX_VALUE]
        int[] offsets = new int[] { 0, 3, 3, 5 };
        long[] ids = new long[] { 0L, 5L, 1000L, 42L, Long.MAX_VALUE };
        float[] scores = new float[] { 0.95f, 0.8f, 0.1f, 0.7f, 0.25f };

        RedisScoreQueryBuilder original = new RedisScoreQueryBuilder("ext_id", "test-uuid-123", offsets, ids, scores).boost(2.5f)
            .queryName("semantic");

        BytesStreamOutput out = new BytesStreamOutput();
        original.writeTo(out);
        StreamInput in = out.bytes().streamInput();
        RedisScoreQueryBuilder deserialized = new RedisScoreQueryBuilder(in);

        assertThat(deserialized, equalTo(original));
        assertThat(deserialized.hashCode(), equalTo(original.hashCode()));
        assertThat(deserialized.idField(), equalTo("ext_id"));
        assertThat(deserialized.indexUuid(), equalTo("test-uuid-123"));
        assertArrayEquals(offsets, deserialized.shardOffsets());
        assertArrayEquals(ids, deserialized.ids());
        assertArrayEquals(scores, deserialized.scores(), 0.0f);
        assertThat(deserialized.boost(), equalTo(2.5f));
        assertThat(deserialized.queryName(), equalTo("semantic"));
    }

    public void testDeltaEncodingCompactnessForDenseIds() throws Exception {
        int n = 1000;
        long[] ids = new long[n];
        float[] scores = new float[n];
        for (int i = 0; i < n; i++) {
            ids[i] = 1_000_000L + i * 3L;
            scores[i] = 0.5f;
        }
        RedisScoreQueryBuilder query = new RedisScoreQueryBuilder("ext_id", null, null, ids, scores);
        BytesStreamOutput out = new BytesStreamOutput();
        query.writeTo(out);
        int serializedBytes = out.bytes().length();

        // Raw encoding would need at least 1000 * (8 + 4) = 12,000 bytes; delta vlong needs ~1 byte per ID + 4 bytes per float (~5,050
        // bytes)
        assertThat(serializedBytes, lessThan(6000));

        RedisScoreQueryBuilder roundTripped = new RedisScoreQueryBuilder(out.bytes().streamInput());
        assertThat(roundTripped, equalTo(query));
    }

    public void testDeltaEncodedStreamSerializationEmptyAndUnpartitioned() throws Exception {
        RedisScoreQueryBuilder empty = RedisScoreQueryBuilder.empty("ext_id");
        BytesStreamOutput out = new BytesStreamOutput();
        empty.writeTo(out);
        RedisScoreQueryBuilder deserializedEmpty = new RedisScoreQueryBuilder(out.bytes().streamInput());
        assertThat(deserializedEmpty, equalTo(empty));
        assertTrue(deserializedEmpty.isEmpty());
        assertFalse(deserializedEmpty.isPartitioned());
    }

    public void testXContentRoundTrip() throws Exception {
        RedisScoreQueryBuilder original = new RedisScoreQueryBuilder(
            "ext_id",
            "uuid-abc",
            new int[] { 0, 2, 3 },
            new long[] { 10L, 20L, 5L },
            new float[] { 0.9f, 0.5f, 0.8f }
        ).boost(1.75f).queryName("vec_q");

        XContentBuilder builder = XContentFactory.jsonBuilder();
        original.toXContent(builder, org.elasticsearch.xcontent.ToXContent.EMPTY_PARAMS);
        BytesReference bytes = BytesReference.bytes(builder);

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), bytes)) {
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.FIELD_NAME));
            assertThat(parser.currentName(), equalTo(RedisScoreQueryBuilder.NAME));
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            RedisScoreQueryBuilder parsed = RedisScoreQueryBuilder.fromXContent(parser);
            assertThat(parsed, equalTo(original));
        }
    }

    public void testDoToQueryShardSlicingAndEmptyShard() throws Exception {
        // Shard 0: [10, 50], Shard 1: empty, Shard 2: [5, 25, 100]
        RedisScoreQueryBuilder qb = new RedisScoreQueryBuilder(
            "ext_id",
            "target-uuid",
            new int[] { 0, 2, 2, 5 },
            new long[] { 10L, 50L, 5L, 25L, 100L },
            new float[] { 0.9f, 0.4f, 0.8f, 0.6f, 0.2f }
        );

        // Matching UUID, shard 0 -> slice [0, 2)
        Query q0 = qb.toQuery(mockExecutionContext("target-uuid", 0));
        assertThat(q0, instanceOf(RedisSliceQuery.class));
        RedisSliceQuery slice0 = (RedisSliceQuery) q0;
        assertThat(slice0.start(), equalTo(0));
        assertThat(slice0.end(), equalTo(2));
        assertThat(slice0.sliceSize(), equalTo(2));

        // Matching UUID, shard 1 (empty) -> MatchNoDocsQuery
        Query q1 = qb.toQuery(mockExecutionContext("target-uuid", 1));
        assertThat(q1, instanceOf(MatchNoDocsQuery.class));

        // Matching UUID, shard 2 -> slice [2, 5)
        Query q2 = qb.toQuery(mockExecutionContext("target-uuid", 2));
        assertThat(q2, instanceOf(RedisSliceQuery.class));
        RedisSliceQuery slice2 = (RedisSliceQuery) q2;
        assertThat(slice2.start(), equalTo(2));
        assertThat(slice2.end(), equalTo(5));

        // Boost wrapping via AbstractQueryBuilder (no double boost)
        RedisScoreQueryBuilder boosted = new RedisScoreQueryBuilder(
            "ext_id",
            "target-uuid",
            new int[] { 0, 2, 2, 5 },
            new long[] { 10L, 50L, 5L, 25L, 100L },
            new float[] { 0.9f, 0.4f, 0.8f, 0.6f, 0.2f }
        ).boost(3.0f);
        Query boostedQ = boosted.toQuery(mockExecutionContext("target-uuid", 0));
        assertThat(boostedQ, instanceOf(BoostQuery.class));
        BoostQuery bq = (BoostQuery) boostedQ;
        assertThat(bq.getBoost(), equalTo(3.0f));
        assertThat(((RedisSliceQuery) bq.getQuery()).boost(), equalTo(1.0f));
    }

    public void testDoToQueryUuidMismatchSafetyFallback() throws Exception {
        // Partitioned for uuid-old: shard 0 has [50, 100], shard 1 has [5, 50] (note duplicate 50 with higher score on shard 1)
        RedisScoreQueryBuilder qb = new RedisScoreQueryBuilder(
            "ext_id",
            "uuid-old",
            new int[] { 0, 2, 4 },
            new long[] { 50L, 100L, 5L, 50L },
            new float[] { 0.3f, 0.9f, 0.7f, 0.8f }
        );

        // Execute on a different index UUID (e.g. after alias rollover or multi-index search)
        Query fallback = qb.toQuery(mockExecutionContext("uuid-new", 0));
        assertThat(fallback, instanceOf(RedisSliceQuery.class));
        RedisSliceQuery slice = (RedisSliceQuery) fallback;
        assertThat(slice.start(), equalTo(0));
        assertThat(slice.end(), equalTo(3));
        assertArrayEquals(new long[] { 5L, 50L, 100L }, slice.ids());
        assertArrayEquals(new float[] { 0.7f, 0.8f, 0.9f }, slice.scores(), 1e-6f);
    }

    private static SearchExecutionContext mockExecutionContext(String indexUuid, int shardId) {
        IndexMetadata meta = IndexMetadata.builder("test-index")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 3)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, indexUuid)
            )
            .build();
        IndexSettings indexSettings = new IndexSettings(meta, Settings.EMPTY);
        return new SearchExecutionContext(
            shardId,
            0,
            indexSettings,
            null,
            null,
            null,
            MappingLookup.EMPTY,
            null,
            null,
            null,
            null,
            null,
            null,
            System::currentTimeMillis,
            null,
            s -> true,
            () -> true,
            null,
            Collections.emptyMap(),
            null,
            MapperMetrics.NOOP,
            SearchExecutionContextHelper.SHARD_SEARCH_STATS
        );
    }
}
