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
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * User-facing {@code redis_knn} query builder supporting two execution modes:
 * <ul>
 *   <li>{@link RedisExecutionMode#COORDINATOR} (default): offloads HNSW vector search to Redis
 *       asynchronously on the coordinator node during {@link #doRewrite(QueryRewriteContext)} and
 *       rewrites into {@link RedisScoreQueryBuilder} (or {@link MatchNoneQueryBuilder} on empty
 *       results or Redis failure when {@code fallback_on_error} is enabled), attaching RFC 7234
 *       {@code Warning} and {@code X-Redis-Knn-Degraded: true} headers on degradation.</li>
 *   <li>{@link RedisExecutionMode#SHARD}: skips coordinator Redis I/O and executes 1-hop
 *       shard-locally inside {@link #doToQuery(SearchExecutionContext)}, sending a single targeted
 *       {@code FT.SEARCH} per Elasticsearch shard (no cross-shard Redis scatter-gather) with
 *       support for deterministic shard-to-node/Sentinel routing and {@code {shard_id}} index
 *       templates.</li>
 * </ul>
 */
public final class RedisKnnQueryBuilder extends AbstractQueryBuilder<RedisKnnQueryBuilder> {

    private static final Logger logger = LogManager.getLogger(RedisKnnQueryBuilder.class);

    public static final String NAME = "redis_knn";
    public static final String SHARD_ID_PLACEHOLDER = "{shard_id}";

    public static final int DEFAULT_K = 1000;
    public static final int MIN_K = 1;
    public static final int MAX_K = 10000;
    public static final int MIN_EF_RUNTIME = 1;
    public static final int MAX_EF_RUNTIME = 100_000;
    public static final int MAX_VECTOR_DIMS = 4096;
    public static final int MAX_IDENTIFIER_LENGTH = 256;
    public static final int MAX_REDIS_FILTER_LENGTH = 4096;
    public static final int MAX_REDIS_FILTER_PAREN_DEPTH = 16;
    public static final int MAX_CLAUSES_PER_REQUEST = 32;
    public static final String DEFAULT_REDIS_FILTER = "*";
    public static final DistanceMetric DEFAULT_DISTANCE_METRIC = DistanceMetric.COSINE;

    private static final int REWRITE_STATE_STRIPES = 64;

    private static final class RewriteStripe extends WeakHashMap<QueryRewriteContext, RequestRewriteState> {}

    private static final class ShardExecStripe extends WeakHashMap<SearchExecutionContext, ShardExecutionState> {}

    /**
     * Striped per-request rewrite deduplication and fanout guard keyed weakly by {@link QueryRewriteContext}
     * (reclaimed automatically as soon as the search request completes, avoiding single-lock contention).
     */
    private static final RewriteStripe[] REQUEST_REWRITE_STRIPES = new RewriteStripe[REWRITE_STATE_STRIPES];

    /**
     * Striped per-shard-search deduplication and fanout guard keyed weakly by {@link SearchExecutionContext}
     * for {@link RedisExecutionMode#SHARD} execution.
     */
    private static final ShardExecStripe[] SHARD_EXEC_STRIPES = new ShardExecStripe[REWRITE_STATE_STRIPES];

    static {
        for (int i = 0; i < REWRITE_STATE_STRIPES; i++) {
            REQUEST_REWRITE_STRIPES[i] = new RewriteStripe();
            SHARD_EXEC_STRIPES[i] = new ShardExecStripe();
        }
    }

    private static RequestRewriteState getOrCreateRewriteState(QueryRewriteContext context) {
        RewriteStripe stripe = REQUEST_REWRITE_STRIPES[System.identityHashCode(context) & (REWRITE_STATE_STRIPES - 1)];
        synchronized (stripe) {
            RequestRewriteState existing = stripe.get(context);
            if (existing == null) {
                existing = new RequestRewriteState();
                stripe.put(context, existing);
            }
            return existing;
        }
    }

    private static ShardExecutionState getOrCreateShardExecutionState(SearchExecutionContext context) {
        ShardExecStripe stripe = SHARD_EXEC_STRIPES[System.identityHashCode(context) & (REWRITE_STATE_STRIPES - 1)];
        synchronized (stripe) {
            ShardExecutionState existing = stripe.get(context);
            if (existing == null) {
                existing = new ShardExecutionState();
                stripe.put(context, existing);
            }
            return existing;
        }
    }

    private static final class RequestRewriteState {
        private final Map<QueryDedupKey, SetOnce<RewrittenResult>> holders = new HashMap<>();
        private final Set<QueryDedupKey> shardClauses = new HashSet<>();
        @Nullable
        private RedisExecutionMode latchedDefaultMode;

        synchronized RedisExecutionMode resolveDefaultExecutionMode(@Nullable RedisKnnService service) {
            if (latchedDefaultMode == null) {
                latchedDefaultMode = service != null ? service.executionMode() : RedisExecutionMode.COORDINATOR;
            }
            return latchedDefaultMode;
        }

        synchronized DedupLookup getOrCreate(QueryDedupKey key) {
            SetOnce<RewrittenResult> existing = holders.get(key);
            if (existing != null) {
                return new DedupLookup(existing, false);
            }
            if (holders.size() + shardClauses.size() >= MAX_CLAUSES_PER_REQUEST) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] exceeded maximum distinct clauses per search request [" + MAX_CLAUSES_PER_REQUEST + "]"
                );
            }
            SetOnce<RewrittenResult> created = new SetOnce<>();
            holders.put(key, created);
            return new DedupLookup(created, true);
        }

        synchronized void registerShardClause(QueryDedupKey key) {
            if (shardClauses.contains(key)) {
                return;
            }
            if (holders.size() + shardClauses.size() >= MAX_CLAUSES_PER_REQUEST) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] exceeded maximum distinct clauses per search request [" + MAX_CLAUSES_PER_REQUEST + "]"
                );
            }
            shardClauses.add(key);
        }
    }

    private static final class ShardExecutionState {
        private final Map<QueryDedupKey, ShardPartitioner.PartitionedHits> cachedResults = new HashMap<>();
        private final Set<QueryDedupKey> seenClauses = new HashSet<>();

        @Nullable
        synchronized ShardPartitioner.PartitionedHits lookupOrReserve(QueryDedupKey key) {
            ShardPartitioner.PartitionedHits existing = cachedResults.get(key);
            if (existing != null) {
                return existing;
            }
            if (seenClauses.contains(key) == false) {
                if (seenClauses.size() >= MAX_CLAUSES_PER_REQUEST) {
                    throw new IllegalArgumentException(
                        "[" + NAME + "] exceeded maximum distinct clauses per search request [" + MAX_CLAUSES_PER_REQUEST + "]"
                    );
                }
                seenClauses.add(key);
            }
            return null;
        }

        synchronized void put(QueryDedupKey key, ShardPartitioner.PartitionedHits hits) {
            cachedResults.put(key, hits);
        }
    }

    private record DedupLookup(SetOnce<RewrittenResult> holder, boolean isNew) {}

    private static final class QueryDedupKey {
        private final String index;
        private final String vectorField;
        private final float[] vector;
        private final String idField;
        private final int k;
        @Nullable
        private final String targetIndex;
        private final String redisFilter;
        private final DistanceMetric distanceMetric;
        @Nullable
        private final Boolean fallbackOnError;
        @Nullable
        private final String keyIdPrefix;
        @Nullable
        private final Integer efRuntime;
        @Nullable
        private final RedisHybridPolicy hybridPolicy;
        private final RedisExecutionMode effectiveExecutionMode;
        private final int hash;

        QueryDedupKey(RedisKnnQueryBuilder qb, RedisExecutionMode effectiveExecutionMode) {
            this.index = qb.index;
            this.vectorField = qb.vectorField;
            this.vector = qb.vector;
            this.idField = qb.idField;
            this.k = qb.k;
            this.targetIndex = qb.targetIndex;
            this.redisFilter = qb.redisFilter;
            this.distanceMetric = qb.distanceMetric;
            this.fallbackOnError = qb.fallbackOnError;
            this.keyIdPrefix = qb.keyIdPrefix;
            this.efRuntime = qb.efRuntime;
            this.hybridPolicy = qb.hybridPolicy;
            this.effectiveExecutionMode = effectiveExecutionMode;
            int h = Objects.hash(
                index,
                vectorField,
                idField,
                k,
                targetIndex,
                redisFilter,
                distanceMetric,
                fallbackOnError,
                keyIdPrefix,
                efRuntime,
                hybridPolicy,
                effectiveExecutionMode
            );
            this.hash = 31 * h + Arrays.hashCode(vector);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof QueryDedupKey other)) {
                return false;
            }
            return k == other.k
                && distanceMetric == other.distanceMetric
                && hybridPolicy == other.hybridPolicy
                && effectiveExecutionMode == other.effectiveExecutionMode
                && Objects.equals(index, other.index)
                && Objects.equals(vectorField, other.vectorField)
                && Objects.equals(idField, other.idField)
                && Objects.equals(targetIndex, other.targetIndex)
                && Objects.equals(redisFilter, other.redisFilter)
                && Objects.equals(fallbackOnError, other.fallbackOnError)
                && Objects.equals(keyIdPrefix, other.keyIdPrefix)
                && Objects.equals(efRuntime, other.efRuntime)
                && Arrays.equals(vector, other.vector);
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }

    public static final ParseField INDEX_FIELD = new ParseField("index");
    public static final ParseField VECTOR_FIELD_FIELD = new ParseField("vector_field");
    public static final ParseField VECTOR_FIELD = new ParseField("vector");
    public static final ParseField ID_FIELD_FIELD = new ParseField("id_field");
    public static final ParseField K_FIELD = new ParseField("k");
    public static final ParseField TARGET_INDEX_FIELD = new ParseField("target_index");
    public static final ParseField REDIS_FILTER_FIELD = new ParseField("redis_filter");
    public static final ParseField DISTANCE_METRIC_FIELD = new ParseField("distance_metric");
    public static final ParseField FALLBACK_ON_ERROR_FIELD = new ParseField("fallback_on_error");
    public static final ParseField KEY_ID_PREFIX_FIELD = new ParseField("key_id_prefix");
    public static final ParseField EF_RUNTIME_FIELD = new ParseField("ef_runtime");
    public static final ParseField HYBRID_POLICY_FIELD = new ParseField("hybrid_policy");
    public static final ParseField EXECUTION_MODE_FIELD = new ParseField("execution_mode");

    private final String index;
    private final String vectorField;
    private final float[] vector;
    private final String idField;
    private final int k;
    @Nullable
    private final String targetIndex;
    private final String redisFilter;
    private final DistanceMetric distanceMetric;
    @Nullable
    private final Boolean fallbackOnError;
    @Nullable
    private final String keyIdPrefix;
    @Nullable
    private final Integer efRuntime;
    @Nullable
    private final RedisHybridPolicy hybridPolicy;
    @Nullable
    private final RedisExecutionMode executionMode;

    @Nullable
    private final Supplier<RedisKnnService> serviceSupplier;
    @Nullable
    private final SetOnce<RewrittenResult> rewrittenHolder;

    private record RewrittenResult(RedisScoreQueryBuilder scoreQuery, @Nullable String degradationWarning) {}

    public RedisKnnQueryBuilder(String index, String vectorField, float[] vector, String idField) {
        this(
            index,
            vectorField,
            vector,
            idField,
            DEFAULT_K,
            null,
            DEFAULT_REDIS_FILTER,
            DEFAULT_DISTANCE_METRIC,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            true
        );
    }

    public RedisKnnQueryBuilder(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String targetIndex,
        String redisFilter,
        DistanceMetric distanceMetric
    ) {
        this(index, vectorField, vector, idField, k, targetIndex, redisFilter, distanceMetric, null, null, null, null, null, null, null, true);
    }

    public RedisKnnQueryBuilder(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String targetIndex,
        String redisFilter,
        DistanceMetric distanceMetric,
        @Nullable Supplier<RedisKnnService> serviceSupplier
    ) {
        this(
            index,
            vectorField,
            vector,
            idField,
            k,
            targetIndex,
            redisFilter,
            distanceMetric,
            null,
            null,
            null,
            null,
            null,
            serviceSupplier,
            null,
            true
        );
    }

    public RedisKnnQueryBuilder(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String targetIndex,
        String redisFilter,
        DistanceMetric distanceMetric,
        @Nullable Boolean fallbackOnError,
        @Nullable Supplier<RedisKnnService> serviceSupplier
    ) {
        this(
            index,
            vectorField,
            vector,
            idField,
            k,
            targetIndex,
            redisFilter,
            distanceMetric,
            fallbackOnError,
            null,
            null,
            null,
            null,
            serviceSupplier,
            null,
            true
        );
    }

    public RedisKnnQueryBuilder(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String targetIndex,
        String redisFilter,
        DistanceMetric distanceMetric,
        @Nullable Boolean fallbackOnError,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        @Nullable Supplier<RedisKnnService> serviceSupplier
    ) {
        this(
            index,
            vectorField,
            vector,
            idField,
            k,
            targetIndex,
            redisFilter,
            distanceMetric,
            fallbackOnError,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            null,
            serviceSupplier,
            null,
            true
        );
    }

    public RedisKnnQueryBuilder(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String targetIndex,
        String redisFilter,
        DistanceMetric distanceMetric,
        @Nullable Boolean fallbackOnError,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        @Nullable RedisExecutionMode executionMode,
        @Nullable Supplier<RedisKnnService> serviceSupplier
    ) {
        this(
            index,
            vectorField,
            vector,
            idField,
            k,
            targetIndex,
            redisFilter,
            distanceMetric,
            fallbackOnError,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            executionMode,
            serviceSupplier,
            null,
            true
        );
    }

    private RedisKnnQueryBuilder(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String targetIndex,
        String redisFilter,
        DistanceMetric distanceMetric,
        @Nullable Boolean fallbackOnError,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        @Nullable RedisExecutionMode executionMode,
        @Nullable Supplier<RedisKnnService> serviceSupplier,
        @Nullable SetOnce<RewrittenResult> rewrittenHolder,
        boolean cloneVector
    ) {
        validateIndexTemplate(index);
        if (executionMode == RedisExecutionMode.COORDINATOR && hasShardIdPlaceholder(index)) {
            throw new IllegalArgumentException(
                "[" + NAME + "] index placeholder [" + SHARD_ID_PLACEHOLDER + "] requires [execution_mode=shard]"
            );
        }
        validateIdentifier("vector_field", vectorField);
        validateIdentifier("id_field", idField);
        if (Resp2Codec.VECTOR_DISTANCE_FIELD.equals(idField)) {
            throw new IllegalArgumentException(
                "[" + NAME + "] parameter [id_field] must not be reserved field [" + Resp2Codec.VECTOR_DISTANCE_FIELD + "]"
            );
        }
        validateVector(vector);
        if (k < MIN_K || k > MAX_K) {
            throw new IllegalArgumentException(
                "[" + NAME + "] parameter [k] must be between [" + MIN_K + "] and [" + MAX_K + "], got [" + k + "]"
            );
        }
        validateRedisFilter(redisFilter);
        Objects.requireNonNull(distanceMetric, "[" + NAME + "] distance_metric must not be null");
        String normalizedKeyIdPrefix = (keyIdPrefix != null && keyIdPrefix.isBlank()) ? null : keyIdPrefix;
        if (normalizedKeyIdPrefix != null) {
            validateOptionalBoundedString("key_id_prefix", normalizedKeyIdPrefix);
        }
        if (efRuntime != null && (efRuntime < MIN_EF_RUNTIME || efRuntime > MAX_EF_RUNTIME)) {
            throw new IllegalArgumentException(
                "[" + NAME + "] parameter [ef_runtime] must be between [" + MIN_EF_RUNTIME + "] and [" + MAX_EF_RUNTIME + "], got [" + efRuntime + "]"
            );
        }

        this.index = index;
        this.vectorField = vectorField;
        this.vector = cloneVector ? vector.clone() : vector;
        this.idField = idField;
        this.k = k;
        String normalizedTarget = (targetIndex != null && targetIndex.isBlank()) ? null : targetIndex;
        if (normalizedTarget != null) {
            validateOptionalBoundedString("target_index", normalizedTarget);
        }
        this.targetIndex = normalizedTarget;
        this.redisFilter = redisFilter;
        this.distanceMetric = distanceMetric;
        this.fallbackOnError = fallbackOnError;
        this.keyIdPrefix = normalizedKeyIdPrefix;
        this.efRuntime = efRuntime;
        this.hybridPolicy = hybridPolicy;
        this.executionMode = executionMode;
        this.serviceSupplier = serviceSupplier;
        this.rewrittenHolder = rewrittenHolder;
    }

    public RedisKnnQueryBuilder(StreamInput in) throws IOException {
        this(in, null);
    }

    public RedisKnnQueryBuilder(StreamInput in, @Nullable Supplier<RedisKnnService> serviceSupplier) throws IOException {
        super(in);
        if (Float.isFinite(this.boost) == false) {
            throw new IllegalArgumentException("[" + NAME + "] boost must be finite, got [" + this.boost + "]");
        }
        this.index = in.readString();
        this.vectorField = in.readString();
        // Wire-compatible with StreamOutput#writeFloatArray, enforcing MAX_VECTOR_DIMS before allocating.
        int vecLen = in.readVInt();
        if (vecLen < 1 || vecLen > MAX_VECTOR_DIMS) {
            throw new IllegalArgumentException("[" + NAME + "] [vector] length [" + vecLen + "] must be in [1, " + MAX_VECTOR_DIMS + "]");
        }
        float[] parsedVector = new float[vecLen];
        for (int i = 0; i < vecLen; i++) {
            parsedVector[i] = in.readFloat();
        }
        this.vector = parsedVector;
        this.idField = in.readString();
        this.k = in.readVInt();
        String rawTargetIndex = in.readOptionalString();
        this.targetIndex = (rawTargetIndex != null && rawTargetIndex.isBlank()) ? null : rawTargetIndex;
        this.redisFilter = in.readString();
        this.distanceMetric = DistanceMetric.readFrom(in);
        this.fallbackOnError = in.readOptionalBoolean();
        String rawKeyIdPrefix = in.readOptionalString();
        this.keyIdPrefix = (rawKeyIdPrefix != null && rawKeyIdPrefix.isBlank()) ? null : rawKeyIdPrefix;
        this.efRuntime = in.readOptionalVInt();
        this.hybridPolicy = in.readOptionalWriteable(RedisHybridPolicy::readFrom);
        this.executionMode = in.readOptionalWriteable(RedisExecutionMode::readFrom);
        this.serviceSupplier = serviceSupplier;
        this.rewrittenHolder = null;
        validateAfterRead();
    }

    private void validateAfterRead() {
        validateIndexTemplate(index);
        if (executionMode == RedisExecutionMode.COORDINATOR && hasShardIdPlaceholder(index)) {
            throw new IllegalArgumentException(
                "[" + NAME + "] index placeholder [" + SHARD_ID_PLACEHOLDER + "] requires [execution_mode=shard]"
            );
        }
        validateIdentifier("vector_field", vectorField);
        validateIdentifier("id_field", idField);
        if (Resp2Codec.VECTOR_DISTANCE_FIELD.equals(idField)) {
            throw new IllegalArgumentException(
                "[" + NAME + "] parameter [id_field] must not be reserved field [" + Resp2Codec.VECTOR_DISTANCE_FIELD + "]"
            );
        }
        validateVector(vector);
        if (k < MIN_K || k > MAX_K) {
            throw new IllegalArgumentException("[" + NAME + "] deserialized invalid k [" + k + "]");
        }
        if (targetIndex != null) {
            validateOptionalBoundedString("target_index", targetIndex);
        }
        if (keyIdPrefix != null) {
            validateOptionalBoundedString("key_id_prefix", keyIdPrefix);
        }
        if (efRuntime != null && (efRuntime < MIN_EF_RUNTIME || efRuntime > MAX_EF_RUNTIME)) {
            throw new IllegalArgumentException("[" + NAME + "] deserialized invalid ef_runtime [" + efRuntime + "]");
        }
        validateRedisFilter(redisFilter);
    }

    static void validateOptionalBoundedString(String paramName, String value) {
        if (value.length() > MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException(
                "[" + NAME + "] parameter [" + paramName + "] exceeds max length [" + MAX_IDENTIFIER_LENGTH + "]"
            );
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c <= 0x20 || c == 0x7f) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] parameter [" + paramName + "] must not contain whitespace or control characters"
                );
            }
        }
    }

    private static void validateVector(float[] vector) {
        if (vector == null || vector.length == 0) {
            throw new IllegalArgumentException("[" + NAME + "] requires a non-empty [vector]");
        }
        if (vector.length > MAX_VECTOR_DIMS) {
            throw new IllegalArgumentException(
                "[" + NAME + "] [vector] length [" + vector.length + "] exceeds maximum [" + MAX_VECTOR_DIMS + "]"
            );
        }
        for (int i = 0; i < vector.length; i++) {
            if (Float.isFinite(vector[i]) == false) {
                throw new IllegalArgumentException("[" + NAME + "] vector element at index [" + i + "] must be finite");
            }
        }
    }

    static void validateIndexTemplate(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("[" + NAME + "] requires a non-blank [index]");
        }
        if (value.length() > MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException(
                "[" + NAME + "] parameter [index] exceeds max length [" + MAX_IDENTIFIER_LENGTH + "]"
            );
        }
        int len = value.length();
        int i = 0;
        while (i < len) {
            char c = value.charAt(i);
            if (c == '{') {
                if (value.startsWith(SHARD_ID_PLACEHOLDER, i) == false) {
                    throw new IllegalArgumentException(
                        "[" + NAME + "] parameter [index] only supports [" + SHARD_ID_PLACEHOLDER + "] template placeholder"
                    );
                }
                i += SHARD_ID_PLACEHOLDER.length();
                continue;
            }
            if (isAllowedIdentifierChar(c) == false) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] parameter [index] contains disallowed character at index [" + i + "]"
                );
            }
            i++;
        }
    }

    static boolean hasShardIdPlaceholder(String index) {
        return index.indexOf('{') >= 0;
    }

    static String resolveIndexForShard(String indexTemplate, int shardId) {
        if (shardId < 0) {
            throw new IllegalArgumentException("[" + NAME + "] shardId must be >= 0, got [" + shardId + "]");
        }
        if (hasShardIdPlaceholder(indexTemplate) == false) {
            return indexTemplate;
        }
        String resolved = indexTemplate.replace(SHARD_ID_PLACEHOLDER, Integer.toString(shardId));
        validateIdentifier("index", resolved);
        return resolved;
    }

    static void validateIdentifier(String paramName, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("[" + NAME + "] requires a non-blank [" + paramName + "]");
        }
        if (value.length() > MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException(
                "[" + NAME + "] parameter [" + paramName + "] exceeds max length [" + MAX_IDENTIFIER_LENGTH + "]"
            );
        }
        for (int i = 0; i < value.length(); i++) {
            if (isAllowedIdentifierChar(value.charAt(i)) == false) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] parameter [" + paramName + "] contains disallowed character at index [" + i + "]"
                );
            }
        }
    }

    private static boolean isAllowedIdentifierChar(char c) {
        return (c >= 'a' && c <= 'z')
            || (c >= 'A' && c <= 'Z')
            || (c >= '0' && c <= '9')
            || c == '_'
            || c == '-'
            || c == '.'
            || c == ':';
    }

    /**
     * Validates {@code redis_filter} against control characters, unbalanced parentheses/braces/ranges,
     * excessive nesting depth, {@code $vec} parameter references, and any {@code =>} RediSearch KNN
     * clause breakout attempts (rejected unconditionally to prevent lexer desync).
     */
    static void validateRedisFilter(String filter) {
        if (filter == null || filter.isBlank()) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not be blank");
        }
        if (filter.length() > MAX_REDIS_FILTER_LENGTH) {
            throw new IllegalArgumentException(
                "[" + NAME + "] parameter [redis_filter] exceeds max length [" + MAX_REDIS_FILTER_LENGTH + "]"
            );
        }
        int parenDepth = 0;
        boolean inDoubleQuotes = false;
        boolean inSingleQuotes = false;
        boolean inBraces = false;
        boolean inBrackets = false;
        boolean escaped = false;
        int len = filter.length();
        for (int i = 0; i < len; i++) {
            char c = filter.charAt(i);
            if (c < 0x20 || c == 0x7f) {
                throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not contain control characters");
            }
            // Reject '=>' unconditionally (even inside quotes/braces/brackets) to eliminate any
            // RediSearch DIALECT 2 flex-lexer desync breakout from (<filter>)=>[KNN ...].
            if (c == '=' && i + 1 < len && filter.charAt(i + 1) == '>') {
                throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not contain '=>'");
            }
            if (escaped) {
                escaped = false;
                continue;
            }
            if (c == '\\') {
                escaped = true;
                continue;
            }
            if (c == '$' && i + 3 < len && filter.substring(i, i + 4).toLowerCase(Locale.ROOT).equals("$vec")) {
                // RediSearch C lexer scans parameter identifiers strictly over ASCII [A-Za-z0-9_].
                boolean boundary = (i + 4 == len) || isAsciiWordChar(filter.charAt(i + 4)) == false;
                if (boundary) {
                    throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not reference reserved [$vec]");
                }
            }
            if (inBraces) {
                if (c == '}') {
                    inBraces = false;
                } else if (c == '{') {
                    throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not contain nested unescaped '{'");
                } else if (c == '"' || c == '\'') {
                    throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must escape quotes inside '{...}'");
                } else if (c == '(' || c == ')') {
                    throw new IllegalArgumentException(
                        "[" + NAME + "] parameter [redis_filter] must escape parentheses inside '{...}'"
                    );
                }
                continue;
            }
            if (inBrackets) {
                if (c == ']') {
                    inBrackets = false;
                } else if (c == '[') {
                    throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not contain nested unescaped '['");
                } else if (c == '"' || c == '\'' || c == '{' || c == '}' || c == ')') {
                    throw new IllegalArgumentException(
                        "[" + NAME + "] parameter [redis_filter] contains disallowed unescaped character inside '[...]'"
                    );
                }
                continue;
            }
            if (inDoubleQuotes) {
                if (c == '"') {
                    inDoubleQuotes = false;
                }
                continue;
            }
            if (inSingleQuotes) {
                if (c == '\'') {
                    inSingleQuotes = false;
                }
                continue;
            }
            if (c == '"') {
                inDoubleQuotes = true;
                continue;
            }
            if (c == '\'') {
                inSingleQuotes = true;
                continue;
            }
            if (c == '{') {
                inBraces = true;
            } else if (c == '}') {
                throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unbalanced closing brace");
            } else if (c == '[') {
                inBrackets = true;
            } else if (c == ']') {
                throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unbalanced closing bracket");
            } else if (c == '(') {
                parenDepth++;
                if (parenDepth > MAX_REDIS_FILTER_PAREN_DEPTH) {
                    throw new IllegalArgumentException(
                        "[" + NAME + "] parameter [redis_filter] exceeds max parenthesis nesting depth ["
                            + MAX_REDIS_FILTER_PAREN_DEPTH
                            + "]"
                    );
                }
            } else if (c == ')') {
                parenDepth--;
                if (parenDepth < 0) {
                    throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unbalanced closing parenthesis");
                }
            }
        }
        if (escaped) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] ends with dangling escape");
        }
        if (inDoubleQuotes || inSingleQuotes) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unterminated quote");
        }
        if (inBraces) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unterminated brace");
        }
        if (inBrackets) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unterminated bracket");
        }
        if (parenDepth != 0) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unbalanced parentheses");
        }
    }

    private static boolean isAsciiWordChar(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        out.writeString(index);
        out.writeString(vectorField);
        out.writeFloatArray(vector);
        out.writeString(idField);
        out.writeVInt(k);
        out.writeOptionalString(targetIndex);
        out.writeString(redisFilter);
        distanceMetric.writeTo(out);
        out.writeOptionalBoolean(fallbackOnError);
        out.writeOptionalString(keyIdPrefix);
        out.writeOptionalVInt(efRuntime);
        out.writeOptionalWriteable(hybridPolicy);
        out.writeOptionalWriteable(executionMode);
    }

    public String index() {
        return index;
    }

    public String vectorField() {
        return vectorField;
    }

    public float[] vector() {
        return vector.clone();
    }

    public String idField() {
        return idField;
    }

    public int k() {
        return k;
    }

    @Nullable
    public String targetIndex() {
        return targetIndex;
    }

    public String redisFilter() {
        return redisFilter;
    }

    public DistanceMetric distanceMetric() {
        return distanceMetric;
    }

    @Nullable
    public Boolean fallbackOnError() {
        return fallbackOnError;
    }

    @Nullable
    public String keyIdPrefix() {
        return keyIdPrefix;
    }

    @Nullable
    public Integer efRuntime() {
        return efRuntime;
    }

    @Nullable
    public RedisHybridPolicy hybridPolicy() {
        return hybridPolicy;
    }

    @Nullable
    public RedisExecutionMode executionMode() {
        return executionMode;
    }

    @Override
    protected void doXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(NAME);
        builder.field(INDEX_FIELD.getPreferredName(), index);
        builder.field(VECTOR_FIELD_FIELD.getPreferredName(), vectorField);
        builder.array(VECTOR_FIELD.getPreferredName(), vector);
        builder.field(ID_FIELD_FIELD.getPreferredName(), idField);
        builder.field(K_FIELD.getPreferredName(), k);
        if (targetIndex != null) {
            builder.field(TARGET_INDEX_FIELD.getPreferredName(), targetIndex);
        }
        builder.field(REDIS_FILTER_FIELD.getPreferredName(), redisFilter);
        builder.field(DISTANCE_METRIC_FIELD.getPreferredName(), distanceMetric.getValue());
        if (fallbackOnError != null) {
            builder.field(FALLBACK_ON_ERROR_FIELD.getPreferredName(), fallbackOnError);
        }
        if (keyIdPrefix != null) {
            builder.field(KEY_ID_PREFIX_FIELD.getPreferredName(), keyIdPrefix);
        }
        if (efRuntime != null) {
            builder.field(EF_RUNTIME_FIELD.getPreferredName(), efRuntime);
        }
        if (hybridPolicy != null) {
            builder.field(HYBRID_POLICY_FIELD.getPreferredName(), hybridPolicy.getValue());
        }
        if (executionMode != null) {
            builder.field(EXECUTION_MODE_FIELD.getPreferredName(), executionMode.getValue());
        }
        boostAndQueryNameToXContent(builder);
        builder.endObject();
    }

    public static RedisKnnQueryBuilder fromXContent(XContentParser parser) throws IOException {
        return fromXContent(parser, null);
    }

    public static RedisKnnQueryBuilder fromXContent(XContentParser parser, @Nullable Supplier<RedisKnnService> serviceSupplier)
        throws IOException {
        String index = null;
        String vectorField = null;
        float[] vector = null;
        String idField = null;
        int k = DEFAULT_K;
        String targetIndex = null;
        String redisFilter = DEFAULT_REDIS_FILTER;
        DistanceMetric distanceMetric = DEFAULT_DISTANCE_METRIC;
        Boolean fallbackOnError = null;
        String keyIdPrefix = null;
        Integer efRuntime = null;
        RedisHybridPolicy hybridPolicy = null;
        RedisExecutionMode executionMode = null;
        float boost = DEFAULT_BOOST;
        String queryName = null;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.START_ARRAY) {
                if (VECTOR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    float[] buf = new float[384];
                    int len = 0;
                    while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_ARRAY) {
                        if (token != XContentParser.Token.VALUE_NUMBER) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [vector] elements must be numbers, got [" + token + "]"
                            );
                        }
                        if (len >= MAX_VECTOR_DIMS) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [vector] length exceeds maximum [" + MAX_VECTOR_DIMS + "]"
                            );
                        }
                        if (len == buf.length) {
                            buf = Arrays.copyOf(buf, Math.min(MAX_VECTOR_DIMS, buf.length * 2));
                        }
                        buf[len++] = parser.floatValue();
                    }
                    vector = (len == buf.length) ? buf : Arrays.copyOf(buf, len);
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] query does not support array field [" + currentFieldName + "]"
                    );
                }
            } else if (token == XContentParser.Token.VALUE_NULL) {
                if (TARGET_INDEX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    targetIndex = null;
                } else if (FALLBACK_ON_ERROR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    fallbackOnError = null;
                } else if (KEY_ID_PREFIX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    keyIdPrefix = null;
                } else if (EF_RUNTIME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    efRuntime = null;
                } else if (HYBRID_POLICY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    hybridPolicy = null;
                } else if (EXECUTION_MODE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    executionMode = null;
                } else if (NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queryName = null;
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] field [" + currentFieldName + "] must not be null"
                    );
                }
            } else if (token.isValue()) {
                if (INDEX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    index = requireStringToken(parser, token, currentFieldName);
                } else if (VECTOR_FIELD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    vectorField = requireStringToken(parser, token, currentFieldName);
                } else if (ID_FIELD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idField = requireStringToken(parser, token, currentFieldName);
                } else if (K_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    requireNumberToken(parser, token, currentFieldName);
                    k = parser.intValue();
                } else if (TARGET_INDEX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    targetIndex = requireStringToken(parser, token, currentFieldName);
                } else if (REDIS_FILTER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    redisFilter = requireStringToken(parser, token, currentFieldName);
                } else if (DISTANCE_METRIC_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    distanceMetric = DistanceMetric.fromString(requireStringToken(parser, token, currentFieldName));
                } else if (FALLBACK_ON_ERROR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_BOOLEAN) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] field [" + currentFieldName + "] must be boolean, got [" + token + "]"
                        );
                    }
                    fallbackOnError = parser.booleanValue();
                } else if (KEY_ID_PREFIX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    keyIdPrefix = requireStringToken(parser, token, currentFieldName);
                } else if (EF_RUNTIME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    requireNumberToken(parser, token, currentFieldName);
                    efRuntime = parser.intValue();
                } else if (HYBRID_POLICY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    hybridPolicy = RedisHybridPolicy.fromString(requireStringToken(parser, token, currentFieldName));
                } else if (EXECUTION_MODE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    executionMode = RedisExecutionMode.fromString(requireStringToken(parser, token, currentFieldName));
                } else if (BOOST_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    requireNumberToken(parser, token, currentFieldName);
                    boost = parser.floatValue();
                    if (Float.isFinite(boost) == false) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] [boost] must be finite, got [" + boost + "]"
                        );
                    }
                } else if (NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queryName = requireStringToken(parser, token, currentFieldName);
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

        if (index == null) {
            throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] requires [index]");
        }
        if (vectorField == null) {
            throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] requires [vector_field]");
        }
        if (vector == null) {
            throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] requires [vector]");
        }
        if (idField == null) {
            throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] requires [id_field]");
        }

        return new RedisKnnQueryBuilder(
            index,
            vectorField,
            vector,
            idField,
            k,
            targetIndex,
            redisFilter,
            distanceMetric,
            fallbackOnError,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            executionMode,
            serviceSupplier,
            null,
            false
        ).boost(boost).queryName(queryName);
    }

    @Override
    protected QueryBuilder doRewrite(QueryRewriteContext context) {
        // Never trigger outbound Redis connections on data shards, inner-hits, or sync-only rewrite contexts.
        if (context == null
            || context.convertToSearchExecutionContext() != null
            || context.convertToInnerHitsRewriteContext() != null
            || context.convertToDataRewriteContext() != null
            || context.convertToCoordinatorRewriteContext() != null
            || context.convertToIndexMetadataContext() != null) {
            return this;
        }

        RedisKnnService resolvedService = serviceSupplier != null ? serviceSupplier.get() : null;

        // Pass 2: async coordinator Redis search was already registered in Pass 1; always finish
        // rewriting even if redis_knn.execution_mode was dynamically flipped to SHARD in flight.
        if (rewrittenHolder != null) {
            RewrittenResult rewritten = rewrittenHolder.get();
            if (rewritten == null) {
                return this;
            }
            if (rewritten.degradationWarning() != null) {
                if (resolvedService != null) {
                    resolvedService.recordDegradationWarning(rewritten.degradationWarning());
                }
            }
            RedisScoreQueryBuilder scoreQuery = rewritten.scoreQuery();
            if (scoreQuery.isEmpty()) {
                return new MatchNoneQueryBuilder();
            }
            return scoreQuery.shallowCopy();
        }

        RequestRewriteState rewriteState = getOrCreateRewriteState(context);
        RedisExecutionMode effectiveMode = this.executionMode != null
            ? this.executionMode
            : rewriteState.resolveDefaultExecutionMode(resolvedService);
        if (effectiveMode == RedisExecutionMode.SHARD) {
            // Enforce per-request distinct clause cap before forwarding to shards.
            rewriteState.registerShardClause(new QueryDedupKey(this, RedisExecutionMode.SHARD));
            if (this.executionMode == RedisExecutionMode.SHARD) {
                return this;
            }
            // Stamp explicit SHARD mode so data nodes never disagree if cluster settings are in flux.
            return new RedisKnnQueryBuilder(
                index,
                vectorField,
                vector,
                idField,
                k,
                targetIndex,
                redisFilter,
                distanceMetric,
                fallbackOnError,
                keyIdPrefix,
                efRuntime,
                hybridPolicy,
                RedisExecutionMode.SHARD,
                serviceSupplier,
                null,
                false
            ).boost(boost).queryName(queryName);
        }

        if (hasShardIdPlaceholder(index)) {
            throw new IllegalArgumentException(
                "[" + NAME + "] index placeholder [" + SHARD_ID_PLACEHOLDER + "] requires [execution_mode=shard]"
            );
        }

        // Pass 1: deduplicate identical clauses within the same QueryRewriteContext and cap total
        // distinct Redis KNN clauses per request before registering the async Redis KNN query.
        DedupLookup lookup = rewriteState.getOrCreate(new QueryDedupKey(this, RedisExecutionMode.COORDINATOR));
        final SetOnce<RewrittenResult> holder = lookup.holder();
        if (lookup.isNew()) {
            context.registerAsyncAction((client, listener) -> {
                RedisKnnService service = serviceSupplier != null ? serviceSupplier.get() : null;
                boolean allowFallback = resolveFallbackOnError(service);
                AtomicBoolean completed = new AtomicBoolean(false);
                if (service == null) {
                    if (completed.compareAndSet(false, true)) {
                        Exception unavailable = new ElasticsearchException("RedisKnnService unavailable for index [{}]", index);
                        handleError(holder, listener, allowFallback, unavailable);
                    }
                    return;
                }
                try {
                    service.searchAndPartitionWithDiagnostics(
                        index,
                        vectorField,
                        vector,
                        idField,
                        k,
                        targetIndex,
                        redisFilter,
                        distanceMetric,
                        keyIdPrefix,
                        efRuntime,
                        hybridPolicy,
                        new ActionListener<>() {
                            @Override
                            public void onResponse(RedisKnnService.PartitionResult result) {
                                if (completed.compareAndSet(false, true) == false) {
                                    return;
                                }
                                try {
                                    String partialWarning = null;
                                    if (result != null && result.partialFailureMessage() != null) {
                                        logger.warn(
                                            "Redis KNN partial degradation for index [{}], field [{}]: {}",
                                            index,
                                            vectorField,
                                            result.partialFailureMessage()
                                        );
                                        partialWarning = "redis_knn partial degradation for index ["
                                            + index
                                            + "], field ["
                                            + vectorField
                                            + "]: partial shard failure";
                                    }
                                    RedisScoreQueryBuilder scoreQuery = result != null && result.scoreQuery() != null
                                        ? result.scoreQuery()
                                        : RedisScoreQueryBuilder.empty(idField);
                                    holder.set(new RewrittenResult(scoreQuery, partialWarning));
                                } catch (Exception ex) {
                                    handleError(holder, listener, allowFallback, ex);
                                    return;
                                }
                                listener.onResponse(null);
                            }

                            @Override
                            public void onFailure(Exception ex) {
                                if (completed.compareAndSet(false, true)) {
                                    handleError(holder, listener, allowFallback, ex);
                                }
                            }
                        }
                    );
                } catch (Exception ex) {
                    if (completed.compareAndSet(false, true)) {
                        handleError(holder, listener, allowFallback, ex);
                    }
                }
            });
        }

        return new RedisKnnQueryBuilder(
            index,
            vectorField,
            vector,
            idField,
            k,
            targetIndex,
            redisFilter,
            distanceMetric,
            fallbackOnError,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            RedisExecutionMode.COORDINATOR,
            serviceSupplier,
            holder,
            false
        ).boost(boost).queryName(queryName);
    }

    private static void requireNumberToken(XContentParser parser, XContentParser.Token token, String fieldName) throws ParsingException {
        if (token != XContentParser.Token.VALUE_NUMBER) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[" + NAME + "] field [" + fieldName + "] must be a number, got [" + token + "]"
            );
        }
    }

    private static String requireStringToken(XContentParser parser, XContentParser.Token token, String fieldName) throws IOException {
        if (token != XContentParser.Token.VALUE_STRING) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[" + NAME + "] field [" + fieldName + "] must be a string, got [" + token + "]"
            );
        }
        return parser.text();
    }

    private boolean resolveFallbackOnError(@Nullable RedisKnnService service) {
        if (this.fallbackOnError != null) {
            return this.fallbackOnError;
        }
        return service != null ? service.fallbackOnError() : true;
    }

    private RedisExecutionMode resolveExecutionMode(@Nullable RedisKnnService service) {
        if (this.executionMode != null) {
            return this.executionMode;
        }
        return service != null ? service.executionMode() : RedisExecutionMode.COORDINATOR;
    }

    private void handleError(SetOnce<RewrittenResult> holder, ActionListener<?> listener, boolean allowFallback, Exception cause) {
        String detail = cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
        String sanitizedCategory = classifySanitizedError(cause);
        if (allowFallback) {
            logger.warn(
                "Redis KNN search failed for index [{}], field [{}]; degrading to match_none and recording response warning header: {}",
                index,
                vectorField,
                detail
            );
            String warning = "redis_knn degraded for index [" + index + "], field [" + vectorField + "]: " + sanitizedCategory;
            holder.set(new RewrittenResult(RedisScoreQueryBuilder.empty(idField), warning));
            listener.onResponse(null);
        } else {
            logger.warn("Redis KNN search failed (fallback_on_error=false) for index [{}], field [{}]: {}", index, vectorField, detail);
            ElasticsearchException wrapped = new ElasticsearchException(
                "redis_knn failed for index [{}], field [{}]: {}",
                index,
                vectorField,
                sanitizedCategory
            );
            listener.onFailure(wrapped);
        }
    }

    private static String classifySanitizedError(Exception cause) {
        if (cause instanceof TimeoutException) {
            return "redis timeout";
        }
        if (cause instanceof Resp2Codec.RedisProtocolException) {
            return "redis protocol error";
        }
        if (cause instanceof IOException) {
            return "redis connection error";
        }
        if (cause instanceof ElasticsearchException) {
            return "redis_knn service unavailable";
        }
        return "redis_knn execution error";
    }

    @Override
    protected Query doToQuery(SearchExecutionContext context) {
        if (context == null) {
            throw new IllegalStateException("[" + NAME + "] SearchExecutionContext must not be null");
        }
        RedisKnnService service = serviceSupplier != null ? serviceSupplier.get() : null;
        RedisExecutionMode effectiveMode = resolveExecutionMode(service);
        if (effectiveMode != RedisExecutionMode.SHARD) {
            throw new QueryShardException(context, "[" + NAME + "] query must be rewritten on the coordinator node before shard execution");
        }
        // Shard-mode results depend on external mutable Redis state and transient fallback behavior;
        // disable Elasticsearch's shard request cache (size=0 / request_cache=true) so stale vector
        // results or transient fallback degradations are never cached until the next ES shard refresh.
        context.disableCache();

        String resolvedField = RedisScoreQueryBuilder.resolveLongIdField(context, idField, NAME);
        if (resolvedField == null) {
            return new MatchNoDocsQuery("unmapped id_field [" + idField + "]");
        }

        int shardId = context.getShardId();
        if (shardId < 0) {
            throw new QueryShardException(context, "[" + NAME + "] invalid shard id [" + shardId + "] for execution_mode=shard");
        }
        String resolvedIndex = resolveIndexForShard(index, shardId);
        boolean allowFallback = resolveFallbackOnError(service);

        // Defer the Redis network call into RedisShardKnnQuery#rewrite(IndexSearcher) so Elasticsearch's
        // FetchPhase (which calls doToQuery when parsing _source requests without rewriting) triggers
        // zero Redis I/O, matching Lucene's KnnFloatVectorQuery lifecycle.
        return new RedisShardKnnQuery(
            resolvedField,
            shardId,
            resolvedIndex,
            vectorField,
            vector,
            idField,
            k,
            redisFilter,
            distanceMetric,
            allowFallback,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            () -> executeShardQuery(context, resolvedField, shardId, resolvedIndex)
        );
    }

    private Query executeShardQuery(SearchExecutionContext context, String resolvedField, int shardId, String resolvedIndex) {
        ShardExecutionState execState = getOrCreateShardExecutionState(context);
        QueryDedupKey dedupKey = new QueryDedupKey(this, RedisExecutionMode.SHARD);
        ShardPartitioner.PartitionedHits hits = execState.lookupOrReserve(dedupKey);
        if (hits == null) {
            RedisKnnService service = serviceSupplier != null ? serviceSupplier.get() : null;
            boolean allowFallback = resolveFallbackOnError(service);
            if (service == null) {
                Exception unavailable = new ElasticsearchException("RedisKnnService unavailable for index [{}]", resolvedIndex);
                return handleShardError(execState, dedupKey, resolvedIndex, shardId, allowFallback, unavailable);
            }
            try {
                hits = service.searchShardBlocking(
                    shardId,
                    resolvedIndex,
                    vectorField,
                    vector,
                    idField,
                    k,
                    redisFilter,
                    distanceMetric,
                    keyIdPrefix,
                    efRuntime,
                    hybridPolicy
                );
                execState.put(dedupKey, hits);
            } catch (Exception ex) {
                return handleShardError(execState, dedupKey, resolvedIndex, shardId, allowFallback, ex);
            }
        }

        if (hits == null || hits.isEmpty()) {
            return new MatchNoDocsQuery("empty redis_knn shard [" + shardId + "] result");
        }
        return RedisSliceQuery.createTrusted(resolvedField, hits.ids(), hits.scores(), 0, hits.ids().length, 1.0f);
    }

    private Query handleShardError(
        ShardExecutionState execState,
        QueryDedupKey dedupKey,
        String resolvedIndex,
        int shardId,
        boolean allowFallback,
        Exception cause
    ) {
        String detail = cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
        String sanitizedCategory = classifySanitizedError(cause);
        if (allowFallback) {
            logger.warn(
                "Redis KNN shard-local search failed for index [{}], shard [{}], field [{}]; degrading to match_no_docs: {}",
                resolvedIndex,
                shardId,
                vectorField,
                detail
            );
            // Cache fallback EMPTY for identical clauses in the same SearchExecutionContext so
            // duplicate clauses never cause N-fold blocking timeout amplification on ES search threads.
            execState.put(dedupKey, ShardPartitioner.PartitionedHits.EMPTY);
            return new MatchNoDocsQuery("redis_knn shard fallback on error: " + sanitizedCategory);
        }
        logger.warn(
            "Redis KNN shard-local search failed (fallback_on_error=false) for index [{}], shard [{}], field [{}]: {}",
            resolvedIndex,
            shardId,
            vectorField,
            detail
        );
        // Throw sanitized ElasticsearchException (HTTP 500) without raw backend cause to prevent
        // leaking internal Redis hosts/IPs/ports or misclassifying outages as HTTP 400.
        throw new ElasticsearchException(
            "redis_knn failed for index [{}], shard [{}], field [{}]: {}",
            resolvedIndex,
            shardId,
            vectorField,
            sanitizedCategory
        );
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
    protected boolean doEquals(RedisKnnQueryBuilder other) {
        return Objects.equals(index, other.index)
            && Objects.equals(vectorField, other.vectorField)
            && Arrays.equals(vector, other.vector)
            && Objects.equals(idField, other.idField)
            && k == other.k
            && Objects.equals(targetIndex, other.targetIndex)
            && Objects.equals(redisFilter, other.redisFilter)
            && distanceMetric == other.distanceMetric
            && Objects.equals(fallbackOnError, other.fallbackOnError)
            && Objects.equals(keyIdPrefix, other.keyIdPrefix)
            && Objects.equals(efRuntime, other.efRuntime)
            && hybridPolicy == other.hybridPolicy
            && executionMode == other.executionMode;
    }

    @Override
    protected int doHashCode() {
        int h = Objects.hash(
            index,
            vectorField,
            idField,
            k,
            targetIndex,
            redisFilter,
            distanceMetric,
            fallbackOnError,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            executionMode
        );
        h = 31 * h + Arrays.hashCode(vector);
        return h;
    }
}
