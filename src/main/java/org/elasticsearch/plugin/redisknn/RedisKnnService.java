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
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.InterruptedIOException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Node-level lifecycle component coordinating async Redis KNN scatter-gather queries
 * (Redis Cluster, Redis Sentinel, static multi-node, or standalone) and Murmur3
 * shard partitioning using {@link ClusterService}.
 */
public class RedisKnnService extends AbstractLifecycleComponent {

    /** Standard RFC 7234 HTTP Warning response header emitted on graceful degradation. */
    public static final String WARNING_HEADER = "Warning";
    /** Machine-readable response header flag ({@code "true"}) emitted when {@code redis_knn} degrades. */
    public static final String DEGRADED_HEADER = "X-Redis-Knn-Degraded";
    /** Sanitized degradation reason header emitted alongside {@link #DEGRADED_HEADER}. */
    public static final String DEGRADED_REASON_HEADER = "X-Redis-Knn-Degraded-Reason";
    private static final int MAX_DEGRADED_REASON_HEADERS = 3;
    private static final int MAX_DEGRADED_REASON_LENGTH = 512;

    private final AsyncRedisKnnClient client;
    private final Supplier<ClusterState> clusterStateSupplier;
    @Nullable
    private final ThreadContext threadContext;
    private final AtomicBoolean fallbackOnError;
    private final AtomicReference<RedisExecutionMode> executionMode;
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    /**
     * Result of searching Redis and partitioning into {@link RedisScoreQueryBuilder}, including
     * an optional partial-failure message when some Redis shards failed while partial results were allowed.
     */
    public record PartitionResult(RedisScoreQueryBuilder scoreQuery, @Nullable String partialFailureMessage) {}

    public RedisKnnService(Settings settings, ClusterService clusterService, ThreadPool threadPool) {
        Objects.requireNonNull(settings, "settings must not be null");
        Objects.requireNonNull(clusterService, "clusterService must not be null");
        Objects.requireNonNull(threadPool, "threadPool must not be null");

        this.fallbackOnError = new AtomicBoolean(RedisKnnSettings.FALLBACK_ON_ERROR.get(settings));
        this.executionMode = new AtomicReference<>(RedisKnnSettings.EXECUTION_MODE.get(settings));

        try (
            SecureString username = RedisKnnSettings.REDIS_USERNAME.get(settings);
            SecureString password = RedisKnnSettings.REDIS_PASSWORD.get(settings);
            SecureString sentinelUsername = RedisKnnSettings.SENTINEL_USERNAME.get(settings);
            SecureString sentinelPassword = RedisKnnSettings.SENTINEL_PASSWORD.get(settings)
        ) {
            this.client = new AsyncRedisKnnClient(
                threadPool.executor(RedisKnnPlugin.EXECUTOR_NAME),
                threadPool.getThreadContext(),
                RedisKnnSettings.REDIS_HOST.get(settings),
                RedisKnnSettings.REDIS_PORT.get(settings),
                RedisKnnSettings.REDIS_NODES.get(settings),
                username,
                password,
                RedisKnnSettings.REDIS_TIMEOUT.get(settings),
                RedisKnnSettings.REDIS_MAX_CONNECTIONS.get(settings),
                RedisKnnSettings.CHANNELS_PER_NODE.get(settings),
                RedisKnnSettings.MAX_IN_FLIGHT_PER_CHANNEL.get(settings),
                RedisKnnSettings.CLUSTER_ENABLED.get(settings),
                RedisKnnSettings.CLUSTER_TOPOLOGY_REFRESH_INTERVAL.get(settings),
                RedisKnnSettings.CLUSTER_ALLOW_PARTIAL_RESULTS.get(settings),
                RedisKnnSettings.CLUSTER_READ_FROM.get(settings),
                RedisKnnSettings.SENTINEL_ENABLED.get(settings),
                RedisKnnSettings.SENTINEL_MASTER.get(settings),
                RedisKnnSettings.SENTINEL_MASTERS.get(settings),
                RedisKnnSettings.SENTINEL_NODES.get(settings),
                sentinelUsername,
                sentinelPassword
            );
        }
        this.clusterStateSupplier = clusterService::state;
        this.threadContext = threadPool.getThreadContext();

        ClusterSettings clusterSettings = clusterService.getClusterSettings();
        clusterSettings.addSettingsUpdateConsumer(RedisKnnSettings.REDIS_TIMEOUT, client::updateTimeout);
        clusterSettings.addSettingsUpdateConsumer(RedisKnnSettings.FALLBACK_ON_ERROR, fallbackOnError::set);
        clusterSettings.addSettingsUpdateConsumer(RedisKnnSettings.EXECUTION_MODE, executionMode::set);
        // Apply all endpoint and topology settings atomically in a single callback so multi-setting
        // PUT /_cluster/settings updates never expose torn host:port, mode, or Sentinel master states.
        clusterSettings.addSettingsUpdateConsumer(
            updatedSettings -> client.updateTopologySettings(
                RedisKnnSettings.REDIS_HOST.get(updatedSettings),
                RedisKnnSettings.REDIS_PORT.get(updatedSettings),
                RedisKnnSettings.REDIS_NODES.get(updatedSettings),
                RedisKnnSettings.CLUSTER_ENABLED.get(updatedSettings),
                RedisKnnSettings.CLUSTER_TOPOLOGY_REFRESH_INTERVAL.get(updatedSettings),
                RedisKnnSettings.CLUSTER_ALLOW_PARTIAL_RESULTS.get(updatedSettings),
                RedisKnnSettings.CLUSTER_READ_FROM.get(updatedSettings),
                RedisKnnSettings.SENTINEL_ENABLED.get(updatedSettings),
                RedisKnnSettings.SENTINEL_MASTER.get(updatedSettings),
                RedisKnnSettings.SENTINEL_MASTERS.get(updatedSettings),
                RedisKnnSettings.SENTINEL_NODES.get(updatedSettings)
            ),
            List.of(
                RedisKnnSettings.REDIS_HOST,
                RedisKnnSettings.REDIS_PORT,
                RedisKnnSettings.REDIS_NODES,
                RedisKnnSettings.CLUSTER_ENABLED,
                RedisKnnSettings.CLUSTER_TOPOLOGY_REFRESH_INTERVAL,
                RedisKnnSettings.CLUSTER_ALLOW_PARTIAL_RESULTS,
                RedisKnnSettings.CLUSTER_READ_FROM,
                RedisKnnSettings.SENTINEL_ENABLED,
                RedisKnnSettings.SENTINEL_MASTER,
                RedisKnnSettings.SENTINEL_MASTERS,
                RedisKnnSettings.SENTINEL_NODES
            ),
            updatedSettings -> {
                if (RedisKnnSettings.CLUSTER_ENABLED.get(updatedSettings) && RedisKnnSettings.SENTINEL_ENABLED.get(updatedSettings)) {
                    throw new IllegalArgumentException("redis_knn.cluster.enabled and redis_knn.sentinel.enabled cannot both be true");
                }
            }
        );
    }

    /**
     * Package-private constructor for unit tests with custom client and cluster state supplier.
     */
    RedisKnnService(AsyncRedisKnnClient client, Supplier<ClusterState> clusterStateSupplier) {
        this(client, clusterStateSupplier, null);
    }

    /**
     * Package-private constructor for unit tests verifying response-header degradation signals.
     */
    RedisKnnService(AsyncRedisKnnClient client, Supplier<ClusterState> clusterStateSupplier, @Nullable ThreadContext threadContext) {
        this.client = Objects.requireNonNull(client, "client must not be null");
        this.clusterStateSupplier = Objects.requireNonNull(clusterStateSupplier, "clusterStateSupplier must not be null");
        this.threadContext = threadContext;
        this.fallbackOnError = new AtomicBoolean(true);
        this.executionMode = new AtomicReference<>(RedisExecutionMode.COORDINATOR);
    }

    /**
     * Attaches RFC 7234 {@code Warning} and {@code X-Redis-Knn-Degraded} headers to the active
     * request's {@link ThreadContext} so callers receive an explicit degradation indicator on HTTP 200 OK.
     * Sanitizes all non-printable-ASCII characters, quotes, and backslashes, and bounds the number of
     * reason headers emitted per request to protect reverse proxies from header amplification.
     */
    void recordDegradationWarning(String sanitizedReason) {
        if (threadContext == null || sanitizedReason == null || sanitizedReason.isBlank()) {
            return;
        }
        String safe = sanitizeHeaderValue(sanitizedReason);
        if (safe.isBlank()) {
            return;
        }
        threadContext.addResponseHeader(DEGRADED_HEADER, "true");
        var existingReasons = threadContext.getResponseHeaders().get(DEGRADED_REASON_HEADER);
        if (existingReasons != null && existingReasons.size() >= MAX_DEGRADED_REASON_HEADERS) {
            return;
        }
        threadContext.addResponseHeader(WARNING_HEADER, "299 Elasticsearch-redis-knn \"" + safe + "\"");
        threadContext.addResponseHeader(DEGRADED_REASON_HEADER, safe);
    }

    static String sanitizeHeaderValue(String raw) {
        int len = Math.min(raw.length(), MAX_DEGRADED_REASON_LENGTH);
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            char c = raw.charAt(i);
            if (c < 0x20 || c > 0x7E || c == '"' || c == '\\') {
                sb.append(' ');
            } else {
                sb.append(c);
            }
        }
        return sb.toString().trim();
    }

    public boolean fallbackOnError() {
        return fallbackOnError.get();
    }

    public void setFallbackOnError(boolean fallbackOnError) {
        this.fallbackOnError.set(fallbackOnError);
    }

    public RedisExecutionMode executionMode() {
        return executionMode.get();
    }

    public void setExecutionMode(RedisExecutionMode mode) {
        this.executionMode.set(Objects.requireNonNull(mode, "executionMode must not be null"));
    }

    /**
     * Executes a targeted single-shard Redis KNN search for Elasticsearch shard {@code shardId}
     * (without cross-shard Redis scatter-gather) and returns sorted, deduplicated hits ready for
     * {@link RedisSliceQuery}. Used when {@code execution_mode=shard}.
     */
    public ShardPartitioner.PartitionedHits searchShardBlocking(
        int shardId,
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter,
        DistanceMetric metric,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy
    ) throws Exception {
        if (stopped.get()) {
            throw new RedisEventLoop.ClientClosedException("RedisKnnService is stopped");
        }
        CompletableFuture<RedisHitList> future = new CompletableFuture<>();
        client.searchKnnForShardLocal(
            shardId,
            index,
            vectorField,
            vector,
            idField,
            k,
            redisFilter,
            metric,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            new ActionListener<>() {
                @Override
                public void onResponse(RedisHitList hits) {
                    future.complete(hits);
                }

                @Override
                public void onFailure(Exception e) {
                    future.completeExceptionally(e);
                }
            }
        );
        // RedisEventLoop enforces client.timeoutNanos() precisely; the outer wait is a defensive upper bound.
        long outerWaitNanos = Math.max(TimeUnit.SECONDS.toNanos(1), client.timeoutNanos() + TimeUnit.SECONDS.toNanos(2));
        final RedisHitList hits;
        try {
            hits = future.get(outerWaitNanos, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted waiting for Redis KNN shard [" + shardId + "] search");
        } catch (TimeoutException e) {
            throw new TimeoutException("Timed out waiting for Redis KNN shard [" + shardId + "] search");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception ex) {
                throw ex;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new IllegalStateException("Unexpected Redis KNN shard search failure", cause);
        }
        if (hits == null || hits.isEmpty()) {
            return ShardPartitioner.PartitionedHits.EMPTY;
        }
        return ShardPartitioner.sortAndDeduplicate(hits.ids(), hits.scores(), hits.size());
    }

    /**
     * Asynchronously queries Redis (or scatters across all discovered Redis Cluster / Sentinel
     * shards and gathers the global top-k) and partitions results into a {@link RedisScoreQueryBuilder}
     * using Murmur3 shard offsets when applicable.
     */
    public void searchAndPartition(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String targetIndex,
        String redisFilter,
        DistanceMetric metric,
        ActionListener<RedisScoreQueryBuilder> listener
    ) {
        searchAndPartitionWithDiagnostics(
            index,
            vectorField,
            vector,
            idField,
            k,
            targetIndex,
            redisFilter,
            metric,
            listener.map(PartitionResult::scoreQuery)
        );
    }

    /**
     * Variant of {@link #searchAndPartition} that also surfaces any partial shard failure message
     * so the coordinator can attach RFC 7234 {@code Warning} and {@code X-Redis-Knn-Degraded}
     * HTTP response headers.
     */
    public void searchAndPartitionWithDiagnostics(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String targetIndex,
        String redisFilter,
        DistanceMetric metric,
        ActionListener<PartitionResult> listener
    ) {
        searchAndPartitionWithDiagnostics(index, vectorField, vector, idField, k, targetIndex, redisFilter, metric, null, null, null, listener);
    }

    /**
     * Variant of {@link #searchAndPartitionWithDiagnostics} supporting optional {@code keyIdPrefix}
     * ({@code RETURN 1 __vec_dist}), per-query {@code efRuntime}, and {@code hybridPolicy}.
     */
    public void searchAndPartitionWithDiagnostics(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String targetIndex,
        String redisFilter,
        DistanceMetric metric,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        ActionListener<PartitionResult> listener
    ) {
        if (stopped.get()) {
            listener.onFailure(new RedisEventLoop.ClientClosedException("RedisKnnService is stopped"));
            return;
        }
        client.searchKnnForPartitioning(
            index,
            vectorField,
            vector,
            idField,
            k,
            redisFilter,
            metric,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            listener.delegateFailure((l, hits) -> {
                String partialMsg = hits != null ? hits.partialFailureMessage() : null;
                PartitionResult result;
                if (hits == null || hits.isEmpty()) {
                    result = new PartitionResult(RedisScoreQueryBuilder.empty(idField), partialMsg);
                } else {
                    ClusterState state = clusterStateSupplier.get();
                    ShardPartitioner.PartitionedHits partitioned = ShardPartitioner.partition(hits, state, targetIndex);
                    result = new PartitionResult(RedisScoreQueryBuilder.fromPartitionedHits(idField, partitioned), partialMsg);
                }
                l.onResponse(result);
            })
        );
    }

    /**
     * Reloads secure Redis data-node and Sentinel credentials from the updated node keystore
     * settings and invalidates existing pooled connections.
     */
    public void reloadCredentials(Settings settingsToLoad) {
        Objects.requireNonNull(settingsToLoad, "settingsToLoad must not be null");
        try (
            SecureString username = RedisKnnSettings.REDIS_USERNAME.get(settingsToLoad);
            SecureString password = RedisKnnSettings.REDIS_PASSWORD.get(settingsToLoad);
            SecureString sentinelUsername = RedisKnnSettings.SENTINEL_USERNAME.get(settingsToLoad);
            SecureString sentinelPassword = RedisKnnSettings.SENTINEL_PASSWORD.get(settingsToLoad)
        ) {
            client.reloadCredentials(username, password, sentinelUsername, sentinelPassword);
        }
    }

    AsyncRedisKnnClient client() {
        return client;
    }

    @Override
    protected void doStart() {
        stopped.set(false);
    }

    @Override
    protected void doStop() {
        stopped.set(true);
    }

    @Override
    protected void doClose() {
        stopped.set(true);
        client.close();
    }
}
