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
import org.elasticsearch.action.search.SearchPhaseFailure;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.LeafQueryBuilder;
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
import java.util.function.Supplier;

/**
 * User-facing {@code redis_knn} query builder that offloads HNSW vector search to Redis
 * asynchronously on the coordinator node during {@link #doRewrite(QueryRewriteContext)}
 * and rewrites into {@link RedisScoreQueryBuilder} (or {@link MatchNoneQueryBuilder} on empty
 * results or Redis failure when {@code fallback_on_error} is enabled).
 * <p>
 * When fallback occurs (or partial Redis shard degradation happens), a {@link SearchPhaseFailure}
 * with {@code phase="redis_knn"} is attached to the {@link QueryRewriteContext} so the HTTP 200
 * {@code SearchResponse} includes a {@code phase_failures} entry notifying callers that vector
 * search degraded.
 */
public final class RedisKnnQueryBuilder extends LeafQueryBuilder<RedisKnnQueryBuilder> {

    private static final Logger logger = LogManager.getLogger(RedisKnnQueryBuilder.class);

    public static final String NAME = "redis_knn";

    public static final int DEFAULT_K = 1000;
    public static final int MIN_K = 1;
    public static final int MAX_K = 10000;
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
    private final SetOnce<RedisScoreQueryBuilder> rewrittenHolder;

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
        @Nullable SetOnce<RedisScoreQueryBuilder> rewrittenHolder
    ) {
        if (index == null || index.isBlank()) {
            throw new IllegalArgumentException("[" + NAME + "] requires a non-blank [index]");
        }
        if (vectorField == null || vectorField.isBlank()) {
            throw new IllegalArgumentException("[" + NAME + "] requires a non-blank [vector_field]");
        }
        if (vector == null || vector.length == 0) {
            throw new IllegalArgumentException("[" + NAME + "] requires a non-empty [vector]");
        }
        for (int i = 0; i < vector.length; i++) {
            if (Float.isFinite(vector[i]) == false) {
                throw new IllegalArgumentException("[" + NAME + "] vector element at index [" + i + "] must be finite");
            }
        }
        if (idField == null || idField.isBlank()) {
            throw new IllegalArgumentException("[" + NAME + "] requires a non-blank [id_field]");
        }
        if (k < MIN_K || k > MAX_K) {
            throw new IllegalArgumentException(
                "[" + NAME + "] parameter [k] must be between [" + MIN_K + "] and [" + MAX_K + "], got [" + k + "]"
            );
        }
        if (redisFilter == null || redisFilter.isBlank()) {
            throw new IllegalArgumentException("[" + NAME + "] parameter [redis_filter] must not be blank");
        }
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
        this.targetIndex = in.readOptionalString();
        this.redisFilter = in.readString();
        this.distanceMetric = DistanceMetric.readFrom(in);
        this.fallbackOnError = in.readOptionalBoolean();
        this.serviceSupplier = serviceSupplier;
        this.rewrittenHolder = null;
        validateAfterRead();
    }

    private void validateAfterRead() {
        if (index.isBlank() || vectorField.isBlank() || idField.isBlank() || vector.length == 0) {
            throw new IllegalArgumentException("[" + NAME + "] deserialized invalid required fields");
        }
        if (k < MIN_K || k > MAX_K) {
            throw new IllegalArgumentException("[" + NAME + "] deserialized invalid k [" + k + "]");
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
                        if (token.isValue() == false) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [vector] elements must be numbers, got [" + token + "]"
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
        // Never trigger outbound Redis connections on data shards or inner-hits rewrites.
        if (context == null || context.convertToSearchExecutionContext() != null || context.convertToInnerHitsRewriteContext() != null) {
            return this;
        }

        // Pass 2: async Redis search has been registered; return rewritten query once populated.
        if (rewrittenHolder != null) {
            RedisScoreQueryBuilder scoreQuery = rewrittenHolder.get();
            if (scoreQuery == null) {
                return this;
            }
            if (scoreQuery.isEmpty()) {
                return new MatchNoneQueryBuilder();
            }
            return scoreQuery;
        }

        // Pass 1: register async Redis KNN query and return a new builder instance carrying the SetOnce holder
        // so Rewriteable#rewriteAndFetch advances to executeAsyncActions and invokes Pass 2.
        final SetOnce<RedisScoreQueryBuilder> holder = new SetOnce<>();
        context.registerAsyncAction((client, listener) -> {
            RedisKnnService service = serviceSupplier != null ? serviceSupplier.get() : null;
            boolean allowFallback = resolveFallbackOnError(service);
            if (service == null) {
                Exception unavailable = new ElasticsearchException("RedisKnnService unavailable for index [{}]", index);
                handleError(context, holder, listener, allowFallback, unavailable);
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
                    ActionListener.wrap(result -> {
                        if (result != null && result.partialFailureMessage() != null) {
                            ElasticsearchException partialEx = new ElasticsearchException(
                                "redis_knn partial degradation for index [{}], field [{}]: {}",
                                index,
                                vectorField,
                                result.partialFailureMessage()
                            );
                            context.addPhaseFailures(List.of(new SearchPhaseFailure(NAME, partialEx)));
                        }
                        RedisScoreQueryBuilder scoreQuery = result != null && result.scoreQuery() != null
                            ? result.scoreQuery()
                            : RedisScoreQueryBuilder.empty(idField);
                        holder.set(scoreQuery);
                        listener.onResponse(null);
                    }, ex -> handleError(context, holder, listener, allowFallback, ex))
                );
            } catch (Exception ex) {
                handleError(context, holder, listener, allowFallback, ex);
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

    private void handleError(
        QueryRewriteContext context,
        SetOnce<RedisScoreQueryBuilder> holder,
        ActionListener<?> listener,
        boolean allowFallback,
        Exception cause
    ) {
        String detail = cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
        ElasticsearchException wrapped = new ElasticsearchException(
            "redis_knn failed for index [{}], field [{}]: {}",
            cause,
            index,
            vectorField,
            detail
        );
        if (allowFallback) {
            logger.warn(
                "Redis KNN search failed for index [{}], field [{}]; degrading to match_none and recording phase_failure: {}",
                index,
                vectorField,
                detail
            );
            context.addPhaseFailures(List.of(new SearchPhaseFailure(NAME, wrapped)));
            holder.set(RedisScoreQueryBuilder.empty(idField));
            listener.onResponse(null);
        } else {
            listener.onFailure(wrapped);
        }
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
