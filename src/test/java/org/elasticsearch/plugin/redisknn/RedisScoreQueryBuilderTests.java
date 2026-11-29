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

import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperMetrics;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.EOFException;
import java.util.Collections;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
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

    public void testMalformedConstructorStreamAndXContentRejected() throws Exception {
        // shardOffsets != null with null/blank indexUuid must be rejected
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisScoreQueryBuilder("ext_id", null, new int[] { 0, 1, 2 }, new long[] { 10L, 5L }, new float[] { 0.5f, 0.6f })
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisScoreQueryBuilder("ext_id", "  ", new int[] { 0, 1, 2 }, new long[] { 10L, 5L }, new float[] { 0.5f, 0.6f })
        );

        // Duplicate IDs within a single slice must be rejected (must be strictly ascending)
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisScoreQueryBuilder("ext_id", null, null, new long[] { 10L, 10L }, new float[] { 0.5f, 0.9f })
        );

        // Malformed StreamInput: huge numShards causing overflow or exceeding MAX_SHARDS
        BytesStreamOutput hugeShards = new BytesStreamOutput();
        hugeShards.writeOptionalString(null);
        hugeShards.writeFloat(1.0f);
        hugeShards.writeString("ext_id");
        hugeShards.writeOptionalString("uuid-1");
        hugeShards.writeBoolean(true);
        hugeShards.writeVInt(Integer.MAX_VALUE);
        expectThrows(IllegalArgumentException.class, () -> new RedisScoreQueryBuilder(hugeShards.bytes().streamInput()));

        // Malformed StreamInput: truncated payload failing ensureCanReadBytes before huge allocation
        BytesStreamOutput truncated = new BytesStreamOutput();
        truncated.writeOptionalString(null);
        truncated.writeFloat(1.0f);
        truncated.writeString("ext_id");
        truncated.writeOptionalString(null);
        truncated.writeBoolean(false);
        truncated.writeVInt(5000);
        expectThrows(EOFException.class, () -> new RedisScoreQueryBuilder(truncated.bytes().streamInput()));

        // Malformed StreamInput: duplicate delta == 0 at index > start
        BytesStreamOutput dupDelta = new BytesStreamOutput();
        dupDelta.writeOptionalString(null);
        dupDelta.writeFloat(1.0f);
        dupDelta.writeString("ext_id");
        dupDelta.writeOptionalString(null);
        dupDelta.writeBoolean(false);
        dupDelta.writeVInt(2);
        dupDelta.writeVLong(10L);
        dupDelta.writeFloat(0.5f);
        dupDelta.writeVLong(0L);
        dupDelta.writeFloat(0.6f);
        expectThrows(IllegalArgumentException.class, () -> new RedisScoreQueryBuilder(dupDelta.bytes().streamInput()));

        // Malformed XContent: object inside ids array
        expectThrows(ParsingException.class, () -> {
            try (
                XContentParser parser = createParser(
                    XContentType.JSON.xContent(),
                    "{\"id_field\":\"ext_id\",\"ids\":[{}],\"scores\":[1.0]}"
                )
            ) {
                parser.nextToken();
                RedisScoreQueryBuilder.fromXContent(parser);
            }
        });

        // XContent explicit JSON null on optional fields accepted
        try (
            XContentParser parser = createParser(
                XContentType.JSON.xContent(),
                "{\"id_field\":\"ext_id\",\"index_uuid\":null,\"_name\":null,\"ids\":[1],\"scores\":[0.5]}"
            )
        ) {
            parser.nextToken();
            RedisScoreQueryBuilder parsed = RedisScoreQueryBuilder.fromXContent(parser);
            assertNull(parsed.indexUuid());
            assertNull(parsed.queryName());
        }

        // Boolean inside numeric array throws ParsingException, not IllegalStateException
        expectThrows(ParsingException.class, () -> {
            try (
                XContentParser parser = createParser(
                    XContentType.JSON.xContent(),
                    "{\"id_field\":\"ext_id\",\"ids\":[true],\"scores\":[1.0]}"
                )
            ) {
                parser.nextToken();
                RedisScoreQueryBuilder.fromXContent(parser);
            }
        });

        // Disallowed chars in id_field or oversized index_uuid rejected
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisScoreQueryBuilder("bad field", null, null, new long[] { 1L }, new float[] { 0.5f })
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new RedisScoreQueryBuilder("ext_id", "a".repeat(300), null, new long[] { 1L }, new float[] { 0.5f })
        );

        // Defensive array cloning prevents post-construction mutation from corrupting builder invariants
        long[] mutableIds = new long[] { 10L, 20L };
        float[] mutableScores = new float[] { 0.4f, 0.8f };
        RedisScoreQueryBuilder immutable = new RedisScoreQueryBuilder("ext_id", null, null, mutableIds, mutableScores);
        mutableIds[0] = 999L;
        mutableScores[0] = -1.0f;
        assertArrayEquals(new long[] { 10L, 20L }, immutable.ids());
        assertArrayEquals(new float[] { 0.4f, 0.8f }, immutable.scores(), 1e-6f);
        long[] leaked = immutable.ids();
        leaked[0] = 777L;
        assertArrayEquals(new long[] { 10L, 20L }, immutable.ids());
    }

    public void testDoToQueryFieldTypeValidationAliasResolutionAndReshardFallback() throws Exception {
        RedisScoreQueryBuilder qb = new RedisScoreQueryBuilder(
            "ext_id",
            "target-uuid",
            new int[] { 0, 2, 4 },
            new long[] { 50L, 100L, 5L, 50L },
            new float[] { 0.3f, 0.9f, 0.7f, 0.8f }
        );

        // Unmapped field -> MatchNoDocsQuery
        Query unmapped = qb.toQuery(mockExecutionContext("target-uuid", 0, 2, Map.of()));
        assertThat(unmapped, instanceOf(MatchNoDocsQuery.class));

        // Wrong field types -> QueryShardException (double, integer, unsigned_long, keyword, non-indexed long)
        for (MappedFieldType badType : new MappedFieldType[] {
            new NumberFieldMapper.NumberFieldType("ext_id", NumberFieldMapper.NumberType.DOUBLE),
            new NumberFieldMapper.NumberFieldType("ext_id", NumberFieldMapper.NumberType.INTEGER),
            new NumberFieldMapper.NumberFieldType("ext_id", NumberFieldMapper.NumberType.FLOAT),
            new KeywordFieldMapper.KeywordFieldType("ext_id"),
            new NumberFieldMapper.NumberFieldType("ext_id", NumberFieldMapper.NumberType.LONG, false) }) {
            QueryShardException ex = expectThrows(
                QueryShardException.class,
                () -> qb.toQuery(mockExecutionContext("target-uuid", 0, 2, Map.of("ext_id", badType)))
            );
            assertThat(ex.getMessage(), containsString("ext_id"));
        }

        // Field alias resolving "ext_id" -> target "real_ext_id"
        MappedFieldType aliasedTarget = new NumberFieldMapper.NumberFieldType("real_ext_id", NumberFieldMapper.NumberType.LONG);
        Query aliased = qb.toQuery(mockExecutionContext("target-uuid", 0, 2, Map.of("ext_id", aliasedTarget)));
        assertThat(aliased, instanceOf(RedisSliceQuery.class));
        assertThat(((RedisSliceQuery) aliased).idField(), equalTo("real_ext_id"));

        // Same UUID but different local shard count (in-place split) -> falls back to full sorted scan!
        Query reshardFallback = qb.toQuery(mockExecutionContext("target-uuid", 0, 4, defaultLongFieldMap()));
        assertThat(reshardFallback, instanceOf(RedisSliceQuery.class));
        RedisSliceQuery fullSlice = (RedisSliceQuery) reshardFallback;
        assertThat(fullSlice.start(), equalTo(0));
        assertThat(fullSlice.end(), equalTo(3));
        assertArrayEquals(new long[] { 5L, 50L, 100L }, fullSlice.ids());
    }

    private static Map<String, MappedFieldType> defaultLongFieldMap() {
        return Map.of("ext_id", new NumberFieldMapper.NumberFieldType("ext_id", NumberFieldMapper.NumberType.LONG));
    }

    private static SearchExecutionContext mockExecutionContext(String indexUuid, int shardId) {
        return mockExecutionContext(indexUuid, shardId, 3, defaultLongFieldMap());
    }

    private static SearchExecutionContext mockExecutionContext(
        String indexUuid,
        int shardId,
        int numShards,
        Map<String, MappedFieldType> fieldTypes
    ) {
        IndexMetadata meta = IndexMetadata.builder("test-index")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numShards)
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
            MapperMetrics.NOOP
        ) {
            @Override
            public MappedFieldType getFieldType(String name) {
                return fieldTypes.get(name);
            }
        };
    }
}
