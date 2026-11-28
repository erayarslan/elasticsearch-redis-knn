/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.plugin.redisknn;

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
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * User-facing {@code redis_knn} query builder that offloads HNSW vector search to Redis
 * asynchronously on the coordinator node during {@link #doRewrite(QueryRewriteContext)}
 * and rewrites into {@link RedisScoreQueryBuilder} (or {@link MatchNoneQueryBuilder} on empty
 * results or Redis failure when {@code fallback_on_error} is enabled).
 * <p>
 * When fallback occurs (or partial Redis shard degradation happens), RFC 7234 {@code Warning} and
 * {@code X-Redis-Knn-Degraded: true} response headers are attached to the active request's
 * {@code ThreadContext} so the HTTP 200 search response notifies callers that vector search degraded.
 */
public final class RedisKnnQueryBuilder extends AbstractQueryBuilder<RedisKnnQueryBuilder> {

    private static final Logger logger = LogManager.getLogger(RedisKnnQueryBuilder.class);

    public static final String NAME = "redis_knn";

    public static final int DEFAULT_K = 1000;
    public static final int MIN_K = 1;
    public static final int MAX_K = 10000;
    public static final int MAX_VECTOR_DIMS = 4096;
    public static final int MAX_IDENTIFIER_LENGTH = 256;
    public static final int MAX_REDIS_FILTER_LENGTH = 4096;
    public static final String DEFAULT_REDIS_FILTER = "*";
    public static final DistanceMetric DEFAULT_DISTANCE_METRIC = DistanceMetric.COSINE;

    public static final ParseField INDEX_FIELD = new ParseField("index");
    public static final ParseField VECTOR_FIELD_FIELD = new ParseField("vector_field");
    public static final ParseField VECTOR_FIELD = new ParseField("vector");
    public static final ParseField ID_FIELD_FIELD = new ParseField("id_field");
    public static final ParseField K_FIELD = new ParseField("k");
    public static final ParseField TARGET_INDEX_FIELD = new ParseField("target_index");
    public static final ParseField REDIS_FILTER_FIELD = new ParseField("redis_filter");
    public static final ParseField DISTANCE_METRIC_FIELD = new ParseField("distance_metric");
    public static final ParseField FALLBACK_ON_ERROR_FIELD = new ParseField("fallback_on_error");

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
    private final Supplier<RedisKnnService> serviceSupplier;
    @Nullable
    private final SetOnce<RewrittenResult> rewrittenHolder;

    private record RewrittenResult(RedisScoreQueryBuilder scoreQuery, @Nullable String degradationWarning) {}

    public RedisKnnQueryBuilder(String index, String vectorField, float[] vector, String idField) {
        this(index, vectorField, vector, idField, DEFAULT_K, null, DEFAULT_REDIS_FILTER, DEFAULT_DISTANCE_METRIC, null, null, null);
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
        this(index, vectorField, vector, idField, k, targetIndex, redisFilter, distanceMetric, null, null, null);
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
        this(index, vectorField, vector, idField, k, targetIndex, redisFilter, distanceMetric, null, serviceSupplier, null);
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
        this(index, vectorField, vector, idField, k, targetIndex, redisFilter, distanceMetric, fallbackOnError, serviceSupplier, null);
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
        @Nullable Supplier<RedisKnnService> serviceSupplier,
        @Nullable SetOnce<RewrittenResult> rewrittenHolder
    ) {
        validateIdentifier("index", index);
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

        this.index = index;
        this.vectorField = vectorField;
        this.vector = vector.clone();
        this.idField = idField;
        this.k = k;
        this.targetIndex = (targetIndex != null && targetIndex.isBlank()) ? null : targetIndex;
        this.redisFilter = redisFilter;
        this.distanceMetric = distanceMetric;
        this.fallbackOnError = fallbackOnError;
        this.serviceSupplier = serviceSupplier;
        this.rewrittenHolder = rewrittenHolder;
    }

    public RedisKnnQueryBuilder(StreamInput in) throws IOException {
        this(in, null);
    }

    public RedisKnnQueryBuilder(StreamInput in, @Nullable Supplier<RedisKnnService> serviceSupplier) throws IOException {
        super(in);
        this.index = in.readString();
        this.vectorField = in.readString();
        this.vector = in.readFloatArray();
        this.idField = in.readString();
        this.k = in.readVInt();
        String rawTargetIndex = in.readOptionalString();
        this.targetIndex = (rawTargetIndex != null && rawTargetIndex.isBlank()) ? null : rawTargetIndex;
        this.redisFilter = in.readString();
        this.distanceMetric = DistanceMetric.readFrom(in);
        this.fallbackOnError = in.readOptionalBoolean();
        this.serviceSupplier = serviceSupplier;
        this.rewrittenHolder = null;
        validateAfterRead();
    }

    private void validateAfterRead() {
        validateIdentifier("index", index);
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
        validateRedisFilter(redisFilter);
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
            char c = value.charAt(i);
            boolean allowed = (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || c == '_'
                || c == '-'
                || c == '.'
                || c == ':';
            if (allowed == false) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] parameter [" + paramName + "] contains disallowed character at index [" + i + "]"
                );
            }
        }
    }

    /**
     * Validates {@code redis_filter} against control characters, unbalanced parentheses,
     * and unquoted {@code =>} RediSearch KNN clause breakout attempts.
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
        boolean inQuotes = false;
        boolean inBraces = false;
        boolean escaped = false;
        for (int i = 0; i < filter.length(); i++) {
            char c = filter.charAt(i);
            if (c < 0x20 || c == 0x7f) {
                throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not contain control characters");
            }
            if (escaped) {
                escaped = false;
                continue;
            }
            if (c == '\\') {
                escaped = true;
                continue;
            }
            if (inBraces) {
                if (c == '}') {
                    inBraces = false;
                } else if (c == '{') {
                    throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not contain nested unescaped '{'");
                } else if (c == '"') {
                    throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must escape quotes inside '{...}'");
                } else if (c == '=' && i + 1 < filter.length() && filter.charAt(i + 1) == '>') {
                    throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not contain unescaped '=>'");
                }
                continue;
            }
            if (c == '"') {
                inQuotes = !inQuotes;
                continue;
            }
            if (inQuotes == false) {
                if (c == '{') {
                    inBraces = true;
                } else if (c == '}') {
                    throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unbalanced closing brace");
                } else if (c == '(') {
                    parenDepth++;
                } else if (c == ')') {
                    parenDepth--;
                    if (parenDepth < 0) {
                        throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unbalanced closing parenthesis");
                    }
                } else if (c == '=' && i + 1 < filter.length() && filter.charAt(i + 1) == '>') {
                    throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not contain unquoted '=>'");
                }
            }
        }
        if (escaped) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] ends with dangling escape");
        }
        if (inQuotes) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unterminated quote");
        }
        if (inBraces) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unterminated brace");
        }
        if (parenDepth != 0) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] has unbalanced parentheses");
        }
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
        float boost = DEFAULT_BOOST;
        String queryName = null;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.START_ARRAY) {
                if (VECTOR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    List<Float> values = new ArrayList<>();
                    while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
                        if (token.isValue() == false || token == XContentParser.Token.VALUE_NULL) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [vector] elements must be numbers, got [" + token + "]"
                            );
                        }
                        if (values.size() >= MAX_VECTOR_DIMS) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [vector] length exceeds maximum [" + MAX_VECTOR_DIMS + "]"
                            );
                        }
                        values.add(parser.floatValue());
                    }
                    vector = new float[values.size()];
                    for (int i = 0; i < values.size(); i++) {
                        vector[i] = values.get(i);
                    }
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
                    index = parser.text();
                } else if (VECTOR_FIELD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    vectorField = parser.text();
                } else if (ID_FIELD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idField = parser.text();
                } else if (K_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    k = parser.intValue();
                } else if (TARGET_INDEX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    targetIndex = parser.text();
                } else if (REDIS_FILTER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    redisFilter = parser.text();
                } else if (DISTANCE_METRIC_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    distanceMetric = DistanceMetric.fromString(parser.text());
                } else if (FALLBACK_ON_ERROR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    fallbackOnError = parser.booleanValue();
                } else if (BOOST_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    boost = parser.floatValue();
                } else if (NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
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
            serviceSupplier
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

        // Pass 2: async Redis search has been registered; return rewritten query once populated.
        if (rewrittenHolder != null) {
            RewrittenResult rewritten = rewrittenHolder.get();
            if (rewritten == null) {
                return this;
            }
            if (rewritten.degradationWarning() != null) {
                RedisKnnService service = serviceSupplier != null ? serviceSupplier.get() : null;
                if (service != null) {
                    service.recordDegradationWarning(rewritten.degradationWarning());
                }
            }
            RedisScoreQueryBuilder scoreQuery = rewritten.scoreQuery();
            if (scoreQuery.isEmpty()) {
                return new MatchNoneQueryBuilder();
            }
            return scoreQuery;
        }

        // Pass 1: register async Redis KNN query and return a new builder instance carrying the SetOnce holder
        // so Rewriteable#rewriteAndFetch advances to executeAsyncActions and invokes Pass 2.
        final SetOnce<RewrittenResult> holder = new SetOnce<>();
        context.registerAsyncAction((client, listener) -> {
            RedisKnnService service = serviceSupplier != null ? serviceSupplier.get() : null;
            boolean allowFallback = resolveFallbackOnError(service);
            if (service == null) {
                Exception unavailable = new ElasticsearchException("RedisKnnService unavailable for index [{}]", index);
                handleError(holder, listener, allowFallback, unavailable);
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
                    new ActionListener<>() {
                        @Override
                        public void onResponse(RedisKnnService.PartitionResult result) {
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
                            handleError(holder, listener, allowFallback, ex);
                        }
                    }
                );
            } catch (Exception ex) {
                handleError(holder, listener, allowFallback, ex);
            }
        });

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
            serviceSupplier,
            holder
        ).boost(boost).queryName(queryName);
    }

    private boolean resolveFallbackOnError(@Nullable RedisKnnService service) {
        if (this.fallbackOnError != null) {
            return this.fallbackOnError;
        }
        return service != null ? service.fallbackOnError() : true;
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
        throw new IllegalStateException("[" + NAME + "] query must be rewritten on the coordinator node before shard execution");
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
            && Objects.equals(fallbackOnError, other.fallbackOnError);
    }

    @Override
    protected int doHashCode() {
        int h = Objects.hash(index, vectorField, idField, k, targetIndex, redisFilter, distanceMetric, fallbackOnError);
        h = 31 * h + Arrays.hashCode(vector);
        return h;
    }
}
