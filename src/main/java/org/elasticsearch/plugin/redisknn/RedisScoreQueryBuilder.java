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

import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Internal rewritten query serialized over Elasticsearch binary transport from coordinator to data shards.
 * <p>
 * Encodes non-negative {@code long} external document IDs using per-slice {@code writeVLong} delta encoding
 * and slices strictly to {@code [shardOffsets[shardId], shardOffsets[shardId + 1])} on matching shards,
 * with a full-scan safety fallback if the target {@code indexUuid} does not match.
 */
public final class RedisScoreQueryBuilder extends AbstractQueryBuilder<RedisScoreQueryBuilder> {

    private static final Logger logger = LogManager.getLogger(RedisScoreQueryBuilder.class);

    public static final String NAME = "redis_score";
    public static final int MAX_SHARDS = 1024;
    public static final int MAX_TOTAL_HITS = RedisKnnQueryBuilder.MAX_K;

    public static final ParseField ID_FIELD_FIELD = new ParseField("id_field");
    public static final ParseField INDEX_UUID_FIELD = new ParseField("index_uuid");
    public static final ParseField SHARD_OFFSETS_FIELD = new ParseField("shard_offsets");
    public static final ParseField IDS_FIELD = new ParseField("ids");
    public static final ParseField SCORES_FIELD = new ParseField("scores");

    private final String idField;
    @Nullable
    private final String indexUuid;
    @Nullable
    private final int[] shardOffsets;
    private final long[] ids;
    private final float[] scores;

    public RedisScoreQueryBuilder(String idField, @Nullable String indexUuid, @Nullable int[] shardOffsets, long[] ids, float[] scores) {
        this(idField, indexUuid, shardOffsets, ids, scores, true);
    }

    private RedisScoreQueryBuilder(
        String idField,
        @Nullable String indexUuid,
        @Nullable int[] shardOffsets,
        long[] ids,
        float[] scores,
        boolean defensiveCopy
    ) {
        RedisKnnQueryBuilder.validateIdentifier("id_field", idField);
        Objects.requireNonNull(ids, "ids must not be null");
        Objects.requireNonNull(scores, "scores must not be null");
        if (ids.length != scores.length) {
            throw new IllegalArgumentException(
                "[" + NAME + "] ids length [" + ids.length + "] must equal scores length [" + scores.length + "]"
            );
        }
        if (ids.length > MAX_TOTAL_HITS) {
            throw new IllegalArgumentException("[" + NAME + "] hit count [" + ids.length + "] exceeds maximum [" + MAX_TOTAL_HITS + "]");
        }
        String normalizedIndexUuid = (indexUuid != null && indexUuid.isBlank()) ? null : indexUuid;
        if (normalizedIndexUuid != null) {
            RedisKnnQueryBuilder.validateOptionalBoundedString("index_uuid", normalizedIndexUuid);
        }
        int[] storedOffsets = (defensiveCopy && shardOffsets != null) ? shardOffsets.clone() : shardOffsets;
        long[] storedIds = defensiveCopy ? ids.clone() : ids;
        float[] storedScores = defensiveCopy ? scores.clone() : scores;
        if (storedOffsets != null) {
            if (normalizedIndexUuid == null) {
                throw new IllegalArgumentException("[" + NAME + "] requires non-blank [index_uuid] when [shard_offsets] is present");
            }
            validateShardOffsets(storedOffsets, storedIds.length);
            for (int s = 0; s < storedOffsets.length - 1; s++) {
                validateSortedSlice(storedIds, storedScores, storedOffsets[s], storedOffsets[s + 1]);
            }
        } else {
            validateSortedSlice(storedIds, storedScores, 0, storedIds.length);
        }
        this.idField = idField;
        this.indexUuid = normalizedIndexUuid;
        this.shardOffsets = storedOffsets;
        this.ids = storedIds;
        this.scores = storedScores;
    }

    public static RedisScoreQueryBuilder empty(String idField) {
        return new RedisScoreQueryBuilder(idField, null, null, new long[0], new float[0], false);
    }

    public static RedisScoreQueryBuilder fromPartitionedHits(String idField, ShardPartitioner.PartitionedHits hits) {
        return new RedisScoreQueryBuilder(idField, hits.indexUuid(), hits.shardOffsets(), hits.ids(), hits.scores(), false);
    }

    /**
     * Returns a fresh {@link RedisScoreQueryBuilder} with default boost ({@code 1.0f}) and no query name,
     * sharing the immutable backing arrays so {@link org.elasticsearch.index.query.AbstractQueryBuilder#rewrite}
     * can safely set independent per-clause boost and {@code _name} across deduplicated clauses.
     */
    RedisScoreQueryBuilder shallowCopy() {
        return new RedisScoreQueryBuilder(idField, indexUuid, shardOffsets, ids, scores, false);
    }

    public RedisScoreQueryBuilder(StreamInput in) throws IOException {
        super(in);
        if (Float.isFinite(this.boost) == false) {
            throw new IllegalArgumentException("[" + NAME + "] boost must be finite, got [" + this.boost + "]");
        }
        this.idField = in.readString();
        RedisKnnQueryBuilder.validateIdentifier("id_field", this.idField);
        String rawIndexUuid = in.readOptionalString();
        this.indexUuid = (rawIndexUuid != null && rawIndexUuid.isBlank()) ? null : rawIndexUuid;
        if (this.indexUuid != null) {
            RedisKnnQueryBuilder.validateOptionalBoundedString("index_uuid", this.indexUuid);
        }
        final boolean partitioned = in.readBoolean();
        if (partitioned) {
            if (this.indexUuid == null) {
                throw new IllegalArgumentException("[" + NAME + "] requires non-blank [index_uuid] when partitioned");
            }
            final int numShards = in.readVInt();
            if (numShards < 1 || numShards > MAX_SHARDS) {
                throw new IllegalArgumentException("[" + NAME + "] invalid numShards [" + numShards + "]");
            }
            this.shardOffsets = new int[numShards + 1];
            for (int i = 0; i <= numShards; i++) {
                this.shardOffsets[i] = in.readVInt();
            }
            final int totalLen = this.shardOffsets[numShards];
            if (totalLen < 0 || totalLen > MAX_TOTAL_HITS) {
                throw new IllegalArgumentException("[" + NAME + "] invalid hit count [" + totalLen + "]");
            }
            validateShardOffsets(this.shardOffsets, totalLen);
            this.ids = new long[totalLen];
            this.scores = new float[totalLen];
            for (int s = 0; s < numShards; s++) {
                readSlice(in, this.shardOffsets[s], this.shardOffsets[s + 1]);
            }
        } else {
            this.shardOffsets = null;
            final int totalLen = in.readVInt();
            if (totalLen < 0 || totalLen > MAX_TOTAL_HITS) {
                throw new IllegalArgumentException("[" + NAME + "] invalid hit count [" + totalLen + "]");
            }
            this.ids = new long[totalLen];
            this.scores = new float[totalLen];
            readSlice(in, 0, totalLen);
        }
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        out.writeString(idField);
        out.writeOptionalString(indexUuid);
        final boolean partitioned = shardOffsets != null;
        out.writeBoolean(partitioned);
        if (partitioned) {
            final int numShards = shardOffsets.length - 1;
            out.writeVInt(numShards);
            for (int offset : shardOffsets) {
                out.writeVInt(offset);
            }
            for (int s = 0; s < numShards; s++) {
                writeSlice(out, shardOffsets[s], shardOffsets[s + 1]);
            }
        } else {
            out.writeVInt(ids.length);
            writeSlice(out, 0, ids.length);
        }
    }

    private void writeSlice(StreamOutput out, int start, int end) throws IOException {
        long prev = 0L;
        for (int i = start; i < end; i++) {
            long id = ids[i];
            assert id >= 0L : "ext_id must be non-negative, got " + id;
            assert id >= prev : "slice ids must be sorted ascending: " + id + " < " + prev;
            out.writeVLong(id - prev);
            out.writeFloat(scores[i]);
            prev = id;
        }
    }

    private void readSlice(StreamInput in, int start, int end) throws IOException {
        long prev = 0L;
        for (int i = start; i < end; i++) {
            long delta = in.readVLong();
            if (delta < 0L || (i > start && delta == 0L)) {
                throw new IllegalArgumentException("[" + NAME + "] invalid vlong delta [" + delta + "] at index [" + i + "]");
            }
            long id = Math.addExact(prev, delta);
            float score = in.readFloat();
            if (Float.isFinite(score) == false || score < 0.0f) {
                throw new IllegalArgumentException("[" + NAME + "] invalid score [" + score + "]");
            }
            this.ids[i] = id;
            this.scores[i] = score;
            prev = id;
        }
    }

    public String idField() {
        return idField;
    }

    @Nullable
    public String indexUuid() {
        return indexUuid;
    }

    @Nullable
    public int[] shardOffsets() {
        return shardOffsets != null ? shardOffsets.clone() : null;
    }

    public long[] ids() {
        return ids.clone();
    }

    public float[] scores() {
        return scores.clone();
    }

    public boolean isEmpty() {
        return ids.length == 0;
    }

    public boolean isPartitioned() {
        return shardOffsets != null && indexUuid != null;
    }

    @Override
    protected void doXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(NAME);
        builder.field(ID_FIELD_FIELD.getPreferredName(), idField);
        if (indexUuid != null) {
            builder.field(INDEX_UUID_FIELD.getPreferredName(), indexUuid);
        }
        if (shardOffsets != null) {
            builder.array(SHARD_OFFSETS_FIELD.getPreferredName(), shardOffsets);
        }
        builder.array(IDS_FIELD.getPreferredName(), ids);
        builder.array(SCORES_FIELD.getPreferredName(), scores);
        boostAndQueryNameToXContent(builder);
        builder.endObject();
    }

    public static RedisScoreQueryBuilder fromXContent(XContentParser parser) throws IOException {
        String idField = null;
        String indexUuid = null;
        int[] shardOffsets = null;
        long[] ids = null;
        float[] scores = null;
        float boost = DEFAULT_BOOST;
        String queryName = null;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.START_ARRAY) {
                if (SHARD_OFFSETS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    List<Integer> list = new ArrayList<>();
                    while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_ARRAY) {
                        if (token != XContentParser.Token.VALUE_NUMBER) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [shard_offsets] elements must be integers, got [" + token + "]"
                            );
                        }
                        if (list.size() > MAX_SHARDS) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [shard_offsets] exceeds maximum shard count [" + MAX_SHARDS + "]"
                            );
                        }
                        list.add(parser.intValue());
                    }
                    shardOffsets = new int[list.size()];
                    for (int i = 0; i < list.size(); i++) {
                        shardOffsets[i] = list.get(i);
                    }
                } else if (IDS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    List<Long> list = new ArrayList<>();
                    while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_ARRAY) {
                        if (token != XContentParser.Token.VALUE_NUMBER) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [ids] elements must be longs, got [" + token + "]"
                            );
                        }
                        if (list.size() >= MAX_TOTAL_HITS) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [ids] exceeds maximum hit count [" + MAX_TOTAL_HITS + "]"
                            );
                        }
                        list.add(parser.longValue());
                    }
                    ids = new long[list.size()];
                    for (int i = 0; i < list.size(); i++) {
                        ids[i] = list.get(i);
                    }
                } else if (SCORES_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    List<Float> list = new ArrayList<>();
                    while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_ARRAY) {
                        if (token != XContentParser.Token.VALUE_NUMBER) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [scores] elements must be floats, got [" + token + "]"
                            );
                        }
                        if (list.size() >= MAX_TOTAL_HITS) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [scores] exceeds maximum hit count [" + MAX_TOTAL_HITS + "]"
                            );
                        }
                        list.add(parser.floatValue());
                    }
                    scores = new float[list.size()];
                    for (int i = 0; i < list.size(); i++) {
                        scores[i] = list.get(i);
                    }
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] query does not support array field [" + currentFieldName + "]"
                    );
                }
            } else if (token == XContentParser.Token.VALUE_NULL) {
                if (INDEX_UUID_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    indexUuid = null;
                } else if (NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queryName = null;
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] field [" + currentFieldName + "] must not be null"
                    );
                }
            } else if (token.isValue()) {
                if (ID_FIELD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_STRING) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] field [" + currentFieldName + "] must be a string, got [" + token + "]"
                        );
                    }
                    idField = parser.text();
                } else if (INDEX_UUID_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_STRING) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] field [" + currentFieldName + "] must be a string, got [" + token + "]"
                        );
                    }
                    indexUuid = parser.text();
                } else if (BOOST_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_NUMBER) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] field [" + currentFieldName + "] must be a number, got [" + token + "]"
                        );
                    }
                    boost = parser.floatValue();
                    if (Float.isFinite(boost) == false) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] [boost] must be finite, got [" + boost + "]"
                        );
                    }
                } else if (NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_STRING) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] field [" + currentFieldName + "] must be a string, got [" + token + "]"
                        );
                    }
                    queryName = parser.text();
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] query does not support [" + currentFieldName + "]"
                    );
                }
            } else {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    "[" + NAME + "] unexpected token [" + token + "] for field [" + currentFieldName + "]"
                );
            }
        }
        if (idField == null) {
            throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] requires [id_field]");
        }
        if (ids == null) {
            ids = new long[0];
        }
        if (scores == null) {
            scores = new float[0];
        }
        return new RedisScoreQueryBuilder(idField, indexUuid, shardOffsets, ids, scores).boost(boost).queryName(queryName);
    }

    /**
     * Validates that {@code idField} is mapped as an indexed, searchable {@code long} field on
     * {@code context}, returning the resolved field name or {@code null} when unmapped.
     */
    @Nullable
    static String resolveLongIdField(SearchExecutionContext context, String idField, String queryName) {
        MappedFieldType fieldType = context.getFieldType(idField);
        if (fieldType == null) {
            return null;
        }
        if (!(fieldType instanceof NumberFieldMapper.NumberFieldType nft)
            || NumberFieldMapper.NumberType.LONG.typeName().equals(nft.typeName()) == false) {
            throw new QueryShardException(
                context,
                "[" + queryName + "] field [" + idField + "] must be a mapped indexed [long] field (runtime or non-numeric fields are not supported), got ["
                    + fieldType.typeName()
                    + "]"
            );
        }
        if (nft.isIndexed() == false || nft.isSearchable() == false) {
            throw new QueryShardException(context, "[" + queryName + "] field [" + idField + "] must be indexed with points and searchable");
        }
        return nft.name();
    }

    @Override
    protected Query doToQuery(SearchExecutionContext context) {
        if (ids.length == 0) {
            return new MatchNoDocsQuery("empty redis_score query");
        }
        String resolvedField = resolveLongIdField(context, idField, NAME);
        if (resolvedField == null) {
            return new MatchNoDocsQuery("unmapped id_field [" + idField + "]");
        }

        if (shardOffsets != null) {
            IndexMetadata localMeta = context.getIndexSettings().getIndexMetadata();
            String localIndexUuid = localMeta.getIndexUUID();
            int localNumShards = context.getIndexSettings().getNumberOfShards();
            int shardId = context.getShardId();
            if (indexUuid != null
                && indexUuid.equals(localIndexUuid)
                && localNumShards == shardOffsets.length - 1
                && localMeta.getReshardingMetadata() == null
                && shardId >= 0
                && shardId < shardOffsets.length - 1) {
                int start = shardOffsets[shardId];
                int end = shardOffsets[shardId + 1];
                if (start == end) {
                    return new MatchNoDocsQuery("no redis_score hits for shard [" + shardId + "]");
                }
                return RedisSliceQuery.createTrusted(resolvedField, ids, scores, start, end, 1.0f);
            }
            logger.debug(
                "redis_score indexUuid/shardCount/resharding mismatch (expected uuid [{}], actual [{}], expected shards [{}], "
                    + "actual shards [{}], shardId [{}]); falling back to full-set scan",
                indexUuid,
                localIndexUuid,
                shardOffsets.length - 1,
                localNumShards,
                shardId
            );
            ShardPartitioner.PartitionedHits fullScan = ShardPartitioner.sortAndDeduplicate(ids, scores);
            return RedisSliceQuery.createTrusted(resolvedField, fullScan.ids(), fullScan.scores(), 0, fullScan.ids().length, 1.0f);
        }
        return RedisSliceQuery.createTrusted(resolvedField, ids, scores, 0, ids.length, 1.0f);
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return TransportVersion.minimumCompatible();
    }

    @Override
    protected boolean doEquals(RedisScoreQueryBuilder other) {
        return Objects.equals(idField, other.idField)
            && Objects.equals(indexUuid, other.indexUuid)
            && Arrays.equals(shardOffsets, other.shardOffsets)
            && Arrays.equals(ids, other.ids)
            && Arrays.equals(scores, other.scores);
    }

    @Override
    protected int doHashCode() {
        int h = Objects.hash(idField, indexUuid);
        h = 31 * h + Arrays.hashCode(shardOffsets);
        h = 31 * h + Arrays.hashCode(ids);
        h = 31 * h + Arrays.hashCode(scores);
        return h;
    }

    private static void validateShardOffsets(int[] shardOffsets, int totalLen) {
        if (shardOffsets.length < 2 || shardOffsets.length > MAX_SHARDS + 1) {
            throw new IllegalArgumentException(
                "[" + NAME + "] shard_offsets length must be between 2 and " + (MAX_SHARDS + 1) + ", got [" + shardOffsets.length + "]"
            );
        }
        if (shardOffsets[0] != 0) {
            throw new IllegalArgumentException("[" + NAME + "] shard_offsets[0] must be 0, got [" + shardOffsets[0] + "]");
        }
        for (int i = 1; i < shardOffsets.length; i++) {
            if (shardOffsets[i] < shardOffsets[i - 1]) {
                throw new IllegalArgumentException("[" + NAME + "] shard_offsets must be non-decreasing");
            }
        }
        if (shardOffsets[shardOffsets.length - 1] != totalLen) {
            throw new IllegalArgumentException(
                "["
                    + NAME
                    + "] shard_offsets last element ["
                    + shardOffsets[shardOffsets.length - 1]
                    + "] must equal ids length ["
                    + totalLen
                    + "]"
            );
        }
    }

    private static void validateSortedSlice(long[] ids, float[] scores, int start, int end) {
        long prev = 0L;
        for (int i = start; i < end; i++) {
            long id = ids[i];
            if (id < 0L) {
                throw new IllegalArgumentException("[" + NAME + "] ext_id must be non-negative, got [" + id + "]");
            }
            if (i > start && id <= prev) {
                throw new IllegalArgumentException("[" + NAME + "] slice ids must be strictly ascending: [" + id + "] <= [" + prev + "]");
            }
            float score = scores[i];
            if (Float.isFinite(score) == false || score < 0.0f) {
                throw new IllegalArgumentException("[" + NAME + "] score must be finite and non-negative, got [" + score + "]");
            }
            prev = id;
        }
    }
}
