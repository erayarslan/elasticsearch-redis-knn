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
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.redisknn.RedisEventLoop.AuthCredentials;
import org.elasticsearch.plugin.redisknn.RedisEventLoop.ConnectionRole;
import org.elasticsearch.plugin.redisknn.RedisEventLoop.PoolKey;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Fully non-blocking, zero-dependency async RESP2 client backed by {@link RedisEventLoop}
 * with striped connection multiplexing and automatic {@code writev} pipelining.
 * <p>
 * Supports four deployment topologies:
 * <ul>
 *   <li>Open-source Redis Cluster ({@code redis_knn.cluster.enabled=true}): singleflight
 *       {@code CLUSTER SLOTS} discovery, per-shard {@link RedisReadFrom} selection, one-time
 *       {@code READONLY} handshake on replica channels, parallel multiplexed scatter-gather,
 *       and global top-k merge via {@link HitGatherer}.</li>
 *   <li>Redis Sentinel ({@code redis_knn.sentinel.enabled=true}): singleflight
 *       {@code SENTINEL GET-MASTER-ADDR-BY-NAME} / {@code SENTINEL REPLICAS} discovery with
 *       separate optional Sentinel credentials, healthy replica filtering, and automatic
 *       failover refresh.</li>
 *   <li>Static multi-node scatter-gather ({@code redis_knn.nodes}).</li>
 *   <li>Single-node Redis ({@code redis_knn.host} / {@code redis_knn.port}).</li>
 * </ul>
 */
public class AsyncRedisKnnClient implements Closeable {

    private static final Logger logger = LogManager.getLogger(AsyncRedisKnnClient.class);

    private final RedisEventLoop eventLoop;
    private final int maxConnectionsPerNode;
    private final int channelsPerNode;
    private final int maxInFlightPerChannel;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicBoolean topologyRefreshRequested = new AtomicBoolean(false);
    private final AtomicInteger roundRobinCounter = new AtomicInteger(0);

    private final Object discoveryLock = new Object();
    private boolean discoveryInFlight = false;
    private final List<ActionListener<List<ClusterShard>>> discoveryWaiters = new ArrayList<>();

    private volatile AuthCredentials dataCredentials;
    private volatile AuthCredentials sentinelCredentials;

    private volatile String singleHost;
    private volatile int singlePort;
    private volatile List<String> configuredNodeSpecs;
    private volatile List<RedisEndpoint> seedEndpoints;
    private volatile long timeoutNanos;
    private volatile boolean clusterEnabled;
    private volatile long topologyRefreshIntervalNanos;
    private volatile boolean allowPartialResults;
    private volatile RedisReadFrom readFrom;

    private volatile boolean sentinelEnabled;
    private volatile String sentinelMaster;
    private volatile List<String> sentinelMasters;
    private volatile List<String> sentinelNodeSpecs;
    private volatile List<String> resolvedSentinelMasterNames;
    private volatile List<RedisEndpoint> sentinelEndpoints;

    @Nullable
    private volatile TopologySnapshot cachedTopology;

    /**
     * Single-node convenience constructor.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        String host,
        int port,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnections
    ) {
        this(
            executor,
            host,
            port,
            List.of(),
            username,
            password,
            timeout,
            maxConnections,
            Math.min(2, maxConnections),
            128,
            false,
            TimeValue.timeValueSeconds(30),
            true,
            RedisReadFrom.MASTER,
            false,
            "",
            List.of(),
            List.of(),
            null,
            null
        );
    }

    /**
     * Cluster-capable constructor defaulting {@code readFrom} to {@link RedisReadFrom#MASTER}.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults
    ) {
        this(
            executor,
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            Math.min(2, maxConnectionsPerNode),
            128,
            clusterEnabled,
            topologyRefreshInterval,
            allowPartialResults,
            RedisReadFrom.MASTER,
            false,
            "",
            List.of(),
            List.of(),
            null,
            null
        );
    }

    /**
     * Cluster-capable constructor with explicit {@link RedisReadFrom}.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults,
        RedisReadFrom readFrom
    ) {
        this(
            executor,
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            Math.min(2, maxConnectionsPerNode),
            128,
            clusterEnabled,
            topologyRefreshInterval,
            allowPartialResults,
            readFrom,
            false,
            "",
            List.of(),
            List.of(),
            null,
            null
        );
    }

    /**
     * Sentinel + Cluster constructor using default multiplexing stripe parameters.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults,
        RedisReadFrom readFrom,
        boolean sentinelEnabled,
        @Nullable String sentinelMaster,
        List<String> sentinelMasters,
        List<String> sentinelNodeSpecs,
        @Nullable SecureString sentinelUsername,
        @Nullable SecureString sentinelPassword
    ) {
        this(
            executor,
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            Math.min(2, maxConnectionsPerNode),
            128,
            clusterEnabled,
            topologyRefreshInterval,
            allowPartialResults,
            readFrom,
            sentinelEnabled,
            sentinelMaster,
            sentinelMasters,
            sentinelNodeSpecs,
            sentinelUsername,
            sentinelPassword
        );
    }

    /**
     * Full constructor supporting Redis Cluster, Redis Sentinel, static multi-node, and single-node
     * deployments with explicit multiplexing stripe and pipeline backpressure configuration.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        int channelsPerNode,
        int maxInFlightPerChannel,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults,
        RedisReadFrom readFrom,
        boolean sentinelEnabled,
        @Nullable String sentinelMaster,
        List<String> sentinelMasters,
        List<String> sentinelNodeSpecs,
        @Nullable SecureString sentinelUsername,
        @Nullable SecureString sentinelPassword
    ) {
        Objects.requireNonNull(executor, "executor must not be null");
        if (maxConnectionsPerNode < 1) {
            throw new IllegalArgumentException("maxConnections must be >= 1, got [" + maxConnectionsPerNode + "]");
        }
        if (channelsPerNode < 1) {
            throw new IllegalArgumentException("channelsPerNode must be >= 1, got [" + channelsPerNode + "]");
        }
        if (maxInFlightPerChannel < 1) {
            throw new IllegalArgumentException("maxInFlightPerChannel must be >= 1, got [" + maxInFlightPerChannel + "]");
        }
        if (clusterEnabled && sentinelEnabled) {
            throw new IllegalArgumentException("redis_knn.cluster.enabled and redis_knn.sentinel.enabled cannot both be true");
        }
        this.maxConnectionsPerNode = maxConnectionsPerNode;
        this.channelsPerNode = Math.min(channelsPerNode, maxConnectionsPerNode);
        this.maxInFlightPerChannel = maxInFlightPerChannel;
        this.singleHost = Objects.requireNonNull(host, "host must not be null");
        this.singlePort = port;
        this.configuredNodeSpecs = nodeSpecs == null ? List.of() : List.copyOf(nodeSpecs);
        this.seedEndpoints = RedisKnnSettings.resolveConfiguredEndpoints(this.configuredNodeSpecs, this.singleHost, this.singlePort);
        this.timeoutNanos = Math.max(1L, Objects.requireNonNull(timeout, "timeout must not be null").nanos());
        this.clusterEnabled = clusterEnabled;
        this.topologyRefreshIntervalNanos = Math.max(
            1L,
            Objects.requireNonNull(topologyRefreshInterval, "topologyRefreshInterval must not be null").nanos()
        );
        this.allowPartialResults = allowPartialResults;
        this.readFrom = Objects.requireNonNull(readFrom, "readFrom must not be null");

        this.sentinelEnabled = sentinelEnabled;
        this.sentinelMaster = sentinelMaster == null ? "" : sentinelMaster;
        this.sentinelMasters = sentinelMasters == null ? List.of() : List.copyOf(sentinelMasters);
        this.sentinelNodeSpecs = sentinelNodeSpecs == null ? List.of() : List.copyOf(sentinelNodeSpecs);
        this.resolvedSentinelMasterNames = RedisKnnSettings.resolveSentinelMasterNames(this.sentinelMaster, this.sentinelMasters);
        this.sentinelEndpoints = RedisKnnSettings.resolveSentinelEndpoints(
            this.sentinelNodeSpecs,
            this.configuredNodeSpecs,
            this.singleHost,
            this.singlePort
        );

        this.dataCredentials = buildCredentials(
            username,
            password,
            RedisKnnSettings.REDIS_USERNAME.getKey(),
            RedisKnnSettings.REDIS_PASSWORD.getKey()
        );
        this.sentinelCredentials = buildCredentials(
            sentinelUsername,
            sentinelPassword,
            RedisKnnSettings.SENTINEL_USERNAME.getKey(),
            RedisKnnSettings.SENTINEL_PASSWORD.getKey()
        );

        this.eventLoop = new RedisEventLoop(executor, this.channelsPerNode, this.maxInFlightPerChannel, this::credentialsFor);
    }

    /**
     * Atomically updates Redis data-node credentials (e.g. on keystore reload) and resets pooled data connections.
     */
    public void updateCredentials(@Nullable SecureString username, @Nullable SecureString password) {
        AuthCredentials next = buildCredentials(
            username,
            password,
            RedisKnnSettings.REDIS_USERNAME.getKey(),
            RedisKnnSettings.REDIS_PASSWORD.getKey()
        );
        if (next.equals(this.dataCredentials) == false) {
            this.dataCredentials = next;
            eventLoop.resetAllConnections("Redis credentials rotated");
            invalidateTopology();
        }
    }

    /**
     * Atomically updates Redis Sentinel credentials (e.g. on keystore reload) and resets pooled Sentinel connections.
     */
    public void updateSentinelCredentials(@Nullable SecureString sentinelUsername, @Nullable SecureString sentinelPassword) {
        AuthCredentials next = buildCredentials(
            sentinelUsername,
            sentinelPassword,
            RedisKnnSettings.SENTINEL_USERNAME.getKey(),
            RedisKnnSettings.SENTINEL_PASSWORD.getKey()
        );
        if (next.equals(this.sentinelCredentials) == false) {
            this.sentinelCredentials = next;
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel credentials rotated");
            invalidateTopology();
        }
    }

    public void updateHost(String newHost) {
        Objects.requireNonNull(newHost, "host must not be null");
        if (newHost.equals(this.singleHost) == false) {
            this.singleHost = newHost;
            refreshSeedEndpoints();
        }
    }

    public void updatePort(int newPort) {
        if (newPort != this.singlePort) {
            this.singlePort = newPort;
            refreshSeedEndpoints();
        }
    }

    public void updateNodes(List<String> newNodes) {
        List<String> copy = newNodes == null ? List.of() : List.copyOf(newNodes);
        if (copy.equals(this.configuredNodeSpecs) == false) {
            this.configuredNodeSpecs = copy;
            refreshSeedEndpoints();
        }
    }

    public void updateTimeout(TimeValue newTimeout) {
        this.timeoutNanos = Math.max(1L, Objects.requireNonNull(newTimeout, "timeout must not be null").nanos());
    }

    public void updateClusterEnabled(boolean enabled) {
        if (enabled && this.sentinelEnabled) {
            throw new IllegalArgumentException("redis_knn.cluster.enabled and redis_knn.sentinel.enabled cannot both be true");
        }
        if (this.clusterEnabled != enabled) {
            this.clusterEnabled = enabled;
            invalidateTopology();
        }
    }

    public void updateSentinelEnabled(boolean enabled) {
        if (enabled && this.clusterEnabled) {
            throw new IllegalArgumentException("redis_knn.cluster.enabled and redis_knn.sentinel.enabled cannot both be true");
        }
        if (this.sentinelEnabled != enabled) {
            this.sentinelEnabled = enabled;
            invalidateTopology();
        }
    }

    public void updateSentinelMaster(String master) {
        String normalized = master == null ? "" : master;
        if (normalized.equals(this.sentinelMaster) == false) {
            this.sentinelMaster = normalized;
            this.resolvedSentinelMasterNames = RedisKnnSettings.resolveSentinelMasterNames(this.sentinelMaster, this.sentinelMasters);
            invalidateTopology();
        }
    }

    public void updateSentinelMasters(List<String> masters) {
        List<String> copy = masters == null ? List.of() : List.copyOf(masters);
        if (copy.equals(this.sentinelMasters) == false) {
            this.sentinelMasters = copy;
            this.resolvedSentinelMasterNames = RedisKnnSettings.resolveSentinelMasterNames(this.sentinelMaster, this.sentinelMasters);
            invalidateTopology();
        }
    }

    public void updateSentinelNodes(List<String> nodes) {
        List<String> copy = nodes == null ? List.of() : List.copyOf(nodes);
        if (copy.equals(this.sentinelNodeSpecs) == false) {
            this.sentinelNodeSpecs = copy;
            this.sentinelEndpoints = RedisKnnSettings.resolveSentinelEndpoints(
                this.sentinelNodeSpecs,
                this.configuredNodeSpecs,
                this.singleHost,
                this.singlePort
            );
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel endpoints updated");
            invalidateTopology();
        }
    }

    public void updateTopologyRefreshInterval(TimeValue newInterval) {
        this.topologyRefreshIntervalNanos = Math.max(1L, Objects.requireNonNull(newInterval, "interval must not be null").nanos());
    }

    public void updateAllowPartialResults(boolean allow) {
        this.allowPartialResults = allow;
    }

    public void updateReadFrom(RedisReadFrom newReadFrom) {
        Objects.requireNonNull(newReadFrom, "readFrom must not be null");
        RedisReadFrom prev = this.readFrom;
        this.readFrom = newReadFrom;
        if (this.sentinelEnabled && prev == RedisReadFrom.MASTER && newReadFrom != RedisReadFrom.MASTER) {
            invalidateTopology();
        }
    }

    private void refreshSeedEndpoints() {
        this.seedEndpoints = RedisKnnSettings.resolveConfiguredEndpoints(this.configuredNodeSpecs, this.singleHost, this.singlePort);
        this.sentinelEndpoints = RedisKnnSettings.resolveSentinelEndpoints(
            this.sentinelNodeSpecs,
            this.configuredNodeSpecs,
            this.singleHost,
            this.singlePort
        );
        invalidateTopology();
        evictUnusedConnections(Set.of());
    }

    void invalidateTopology() {
        this.cachedTopology = null;
        this.topologyRefreshRequested.set(true);
    }

    public String host() {
        return singleHost;
    }

    public int port() {
        return singlePort;
    }

    public int maxConnections() {
        return maxConnectionsPerNode;
    }

    public int channelsPerNode() {
        return channelsPerNode;
    }

    public int maxInFlightPerChannel() {
        return maxInFlightPerChannel;
    }

    public List<RedisEndpoint> seedEndpoints() {
        return seedEndpoints;
    }

    public RedisReadFrom readFrom() {
        return readFrom;
    }

    /**
     * Executes an asynchronous, auto-pipelined RediSearch KNN {@code FT.SEARCH} across the
     * configured Redis endpoint or all discovered Redis Cluster / Sentinel shards, gathering
     * the global top-{@code k} results before completing {@code listener}.
     */
    public void searchKnn(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter,
        DistanceMetric metric,
        ActionListener<RedisHitList> listener
    ) {
        if (closed.get()) {
            listener.onFailure(new IOException("Redis KNN client is closed"));
            return;
        }
        final ByteBuffer commandBuffer = Resp2Codec.encodeFtSearchCommand(index, vectorField, vector, idField, k, redisFilter);
        final long deadlineNanos = System.nanoTime() + timeoutNanos;

        if (clusterEnabled == false && sentinelEnabled == false) {
            List<RedisEndpoint> staticNodes = this.seedEndpoints;
            List<PoolKey> targets = new ArrayList<>(staticNodes.size());
            for (RedisEndpoint ep : staticNodes) {
                targets.add(new PoolKey(ep, ConnectionRole.DATA_MASTER));
            }
            scatterAndGather(new TargetSelection(targets, 0, null), commandBuffer, idField, k, metric, deadlineNanos, listener);
            return;
        }

        final boolean isClusterMode = this.clusterEnabled;
        resolveShardsAsync(isClusterMode, deadlineNanos, ActionListener.wrap(shards -> {
            ConnectionRole replicaRole = isClusterMode ? ConnectionRole.DATA_REPLICA : ConnectionRole.SENTINEL_REPLICA;
            TargetSelection selection = selectShardTargets(shards, this.readFrom, replicaRole);
            scatterAndGather(selection, commandBuffer, idField, k, metric, deadlineNanos, listener);
        }, listener::onFailure));
    }

    /**
     * Non-blocking singleflight topology resolution: when cache is warm, completes synchronously
     * on the caller thread with zero thread hops; when cold/dirty, coalesces concurrent callers
     * onto a single async discovery flight.
     */
    private void resolveShardsAsync(boolean isClusterMode, long deadlineNanos, ActionListener<List<ClusterShard>> listener) {
        long now = System.nanoTime();
        TopologySnapshot snapshot = cachedTopology;
        if (snapshot != null && now < snapshot.expiresAtNanos() && topologyRefreshRequested.get() == false) {
            listener.onResponse(snapshot.shards());
            return;
        }

        boolean startDiscovery = false;
        synchronized (discoveryLock) {
            now = System.nanoTime();
            snapshot = cachedTopology;
            if (snapshot != null && now < snapshot.expiresAtNanos() && topologyRefreshRequested.get() == false) {
                listener.onResponse(snapshot.shards());
                return;
            }
            discoveryWaiters.add(listener);
            if (discoveryInFlight == false) {
                discoveryInFlight = true;
                startDiscovery = true;
            }
        }

        if (startDiscovery) {
            final TopologySnapshot previous = snapshot;
            ActionListener<List<ClusterShard>> completion = ActionListener.wrap(discovered -> {
                long expiresAt = System.nanoTime() + topologyRefreshIntervalNanos;
                cachedTopology = new TopologySnapshot(discovered, expiresAt);
                topologyRefreshRequested.set(false);
                ConnectionRole replicaRole = isClusterMode ? ConnectionRole.DATA_REPLICA : ConnectionRole.SENTINEL_REPLICA;
                evictUnusedConnections(collectActivePoolKeys(discovered, replicaRole));
                completeDiscoveryWaiters(discovered, null);
            }, err -> {
                if (previous != null && previous.shards().isEmpty() == false) {
                    logger.warn(
                        "Failed to refresh Redis topology ({}); retaining previous [{}] shard(s)",
                        err.getMessage(),
                        previous.shards().size()
                    );
                    completeDiscoveryWaiters(previous.shards(), null);
                } else {
                    completeDiscoveryWaiters(null, err);
                }
            });

            if (isClusterMode) {
                discoverClusterShardsAsync(previous, deadlineNanos, completion);
            } else {
                discoverSentinelShardsAsync(deadlineNanos, completion);
            }
        }
    }

    private void completeDiscoveryWaiters(@Nullable List<ClusterShard> shards, @Nullable Exception error) {
        List<ActionListener<List<ClusterShard>>> waiters;
        synchronized (discoveryLock) {
            discoveryInFlight = false;
            waiters = new ArrayList<>(discoveryWaiters);
            discoveryWaiters.clear();
        }
        for (ActionListener<List<ClusterShard>> waiter : waiters) {
            if (error != null) {
                waiter.onFailure(error);
            } else {
                waiter.onResponse(shards);
            }
        }
    }

    private void discoverClusterShardsAsync(
        @Nullable TopologySnapshot previous,
        long deadlineNanos,
        ActionListener<List<ClusterShard>> listener
    ) {
        LinkedHashSet<RedisEndpoint> candidateSet = new LinkedHashSet<>(seedEndpoints);
        if (previous != null) {
            for (ClusterShard shard : previous.shards()) {
                candidateSet.add(shard.master());
                candidateSet.addAll(shard.replicas());
            }
        }
        List<RedisEndpoint> candidates = new ArrayList<>(candidateSet);
        if (candidates.isEmpty()) {
            listener.onFailure(new IOException("No Redis Cluster seed endpoints configured"));
            return;
        }
        tryClusterSeed(candidates, 0, Resp2Codec.encodeClusterSlotsCommand(), deadlineNanos, null, listener);
    }

    private void tryClusterSeed(
        List<RedisEndpoint> candidates,
        int index,
        ByteBuffer clusterSlotsCmd,
        long deadlineNanos,
        @Nullable Exception lastError,
        ActionListener<List<ClusterShard>> listener
    ) {
        if (index >= candidates.size()) {
            listener.onFailure(lastError != null ? lastError : new IOException("Failed to discover Redis Cluster shards"));
            return;
        }
        if (System.nanoTime() >= deadlineNanos) {
            listener.onFailure(lastError != null ? lastError : new TimeoutException("Timed out discovering Redis Cluster topology"));
            return;
        }
        RedisEndpoint candidate = candidates.get(index);
        eventLoop.send(
            new PoolKey(candidate, ConnectionRole.DATA_MASTER),
            clusterSlotsCmd.duplicate(),
            deadlineNanos,
            ActionListener.wrap(reply -> {
                try {
                    List<ClusterShard> shards = Resp2Codec.parseClusterSlotsResponse(reply, candidate.host());
                    logger.debug("Discovered [{}] Redis Cluster shard(s) via seed [{}]: {}", shards.size(), candidate, shards);
                    listener.onResponse(shards);
                } catch (Resp2Codec.RedisProtocolException e) {
                    tryClusterSeed(candidates, index + 1, clusterSlotsCmd, deadlineNanos, e, listener);
                }
            }, err -> tryClusterSeed(candidates, index + 1, clusterSlotsCmd, deadlineNanos, err, listener))
        );
    }

    private void discoverSentinelShardsAsync(long deadlineNanos, ActionListener<List<ClusterShard>> listener) {
        List<String> masterNames = this.resolvedSentinelMasterNames;
        if (masterNames.isEmpty()) {
            listener.onFailure(
                new IOException(
                    "redis_knn.sentinel.enabled is true but neither redis_knn.sentinel.master nor redis_knn.sentinel.masters is configured"
                )
            );
            return;
        }
        List<RedisEndpoint> sentinels = this.sentinelEndpoints;
        if (sentinels.isEmpty()) {
            listener.onFailure(new IOException("No Redis Sentinel endpoints configured"));
            return;
        }

        boolean fetchReplicas = this.readFrom != RedisReadFrom.MASTER;
        int totalMasters = masterNames.size();
        ClusterShard[] resolvedSlots = new ClusterShard[totalMasters];
        AtomicReference<Exception> firstError = new AtomicReference<>();
        AtomicInteger remaining = new AtomicInteger(totalMasters);

        for (int i = 0; i < totalMasters; i++) {
            final int slotIdx = i;
            String masterName = masterNames.get(i);
            resolveSingleSentinelMaster(masterName, sentinels, 0, fetchReplicas, deadlineNanos, null, ActionListener.wrap(shard -> {
                resolvedSlots[slotIdx] = shard;
                finishSentinelSlot(resolvedSlots, firstError, remaining, listener);
            }, err -> {
                firstError.compareAndSet(null, err);
                finishSentinelSlot(resolvedSlots, firstError, remaining, listener);
            }));
        }
    }

    private void finishSentinelSlot(
        ClusterShard[] resolvedSlots,
        AtomicReference<Exception> firstError,
        AtomicInteger remaining,
        ActionListener<List<ClusterShard>> listener
    ) {
        if (remaining.decrementAndGet() != 0) {
            return;
        }
        List<ClusterShard> resolved = new ArrayList<>(resolvedSlots.length);
        for (ClusterShard shard : resolvedSlots) {
            if (shard != null) {
                resolved.add(shard);
            }
        }
        if (resolved.isEmpty() == false && (resolved.size() == resolvedSlots.length || allowPartialResults)) {
            listener.onResponse(List.copyOf(resolved));
        } else {
            Exception err = firstError.get();
            listener.onFailure(err != null ? err : new IOException("Failed to resolve Redis master(s) via Sentinel"));
        }
    }

    private void resolveSingleSentinelMaster(
        String masterName,
        List<RedisEndpoint> sentinels,
        int sentinelIndex,
        boolean fetchReplicas,
        long deadlineNanos,
        @Nullable Exception lastError,
        ActionListener<ClusterShard> listener
    ) {
        if (sentinelIndex >= sentinels.size()) {
            listener.onFailure(lastError != null ? lastError : new IOException("Failed to resolve Sentinel master [" + masterName + "]"));
            return;
        }
        if (System.nanoTime() >= deadlineNanos) {
            listener.onFailure(
                lastError != null ? lastError : new TimeoutException("Timed out resolving Sentinel master [" + masterName + "]")
            );
            return;
        }
        RedisEndpoint sentinel = sentinels.get(sentinelIndex);
        PoolKey sentinelKey = new PoolKey(sentinel, ConnectionRole.SENTINEL);
        ByteBuffer masterCmd = Resp2Codec.encodeSentinelGetMasterAddrByNameCommand(masterName);

        eventLoop.send(sentinelKey, masterCmd, deadlineNanos, ActionListener.wrap(reply -> {
            final RedisEndpoint masterEp;
            try {
                masterEp = Resp2Codec.parseSentinelMasterAddrResponse(reply, sentinel.host());
            } catch (Resp2Codec.RedisProtocolException e) {
                resolveSingleSentinelMaster(masterName, sentinels, sentinelIndex + 1, fetchReplicas, deadlineNanos, e, listener);
                return;
            }
            if (fetchReplicas == false || System.nanoTime() >= deadlineNanos) {
                listener.onResponse(new ClusterShard(masterEp, List.of()));
                return;
            }
            ByteBuffer replicasCmd = Resp2Codec.encodeSentinelReplicasCommand(masterName);
            eventLoop.send(sentinelKey, replicasCmd, deadlineNanos, ActionListener.wrap(repReply -> {
                List<RedisEndpoint> replicas = List.of();
                try {
                    replicas = Resp2Codec.parseSentinelReplicasResponse(repReply, sentinel.host());
                } catch (Resp2Codec.RedisProtocolException e) {
                    logger.debug("Failed to parse SENTINEL REPLICAS for master [{}] from [{}]: {}", masterName, sentinel, e.getMessage());
                }
                listener.onResponse(new ClusterShard(masterEp, replicas));
            }, repErr -> {
                logger.debug("SENTINEL REPLICAS failed for master [{}] on [{}]: {}", masterName, sentinel, repErr.getMessage());
                listener.onResponse(new ClusterShard(masterEp, List.of()));
            }));
        }, err -> resolveSingleSentinelMaster(masterName, sentinels, sentinelIndex + 1, fetchReplicas, deadlineNanos, err, listener)));
    }

    private void scatterAndGather(
        TargetSelection selection,
        ByteBuffer commandBuffer,
        String idField,
        int k,
        DistanceMetric metric,
        long deadlineNanos,
        ActionListener<RedisHitList> listener
    ) {
        List<PoolKey> targets = selection.targets();
        if (targets.isEmpty()) {
            Exception err = selection.missingReplicaError() != null
                ? selection.missingReplicaError()
                : new IOException("No Redis target endpoints available");
            listener.onFailure(err);
            return;
        }

        final int numTargets = targets.size();
        final RedisHitList[] shardHits = new RedisHitList[numTargets];
        final AtomicInteger remaining = new AtomicInteger(numTargets);
        final AtomicInteger failures = new AtomicInteger(selection.missingReplicaCount());
        final AtomicReference<Exception> firstError = new AtomicReference<>(selection.missingReplicaError());

        for (int i = 0; i < numTargets; i++) {
            final int idx = i;
            PoolKey target = targets.get(i);
            eventLoop.send(target, commandBuffer.duplicate(), deadlineNanos, new ActionListener<>() {
                @Override
                public void onResponse(Object reply) {
                    try {
                        shardHits[idx] = Resp2Codec.parseFtSearchResponse(reply, idField, metric);
                    } catch (Resp2Codec.RedisProtocolException e) {
                        failures.incrementAndGet();
                        firstError.compareAndSet(null, e);
                    }
                    onShardDone();
                }

                @Override
                public void onFailure(Exception e) {
                    failures.incrementAndGet();
                    firstError.compareAndSet(null, e);
                    onShardDone();
                }

                private void onShardDone() {
                    if (remaining.decrementAndGet() != 0) {
                        return;
                    }
                    finalizeGather(shardHits, failures.get(), selection.missingReplicaCount(), firstError.get(), k, listener);
                }
            });
        }
    }

    private void finalizeGather(
        RedisHitList[] shardHits,
        int failureCount,
        int missingReplicaCount,
        @Nullable Exception firstError,
        int k,
        ActionListener<RedisHitList> listener
    ) {
        try {
            if (failureCount > 0 && (clusterEnabled || sentinelEnabled)) {
                topologyRefreshRequested.set(true);
            }

            List<RedisHitList> successfulHits = new ArrayList<>(shardHits.length);
            for (RedisHitList list : shardHits) {
                if (list != null) {
                    successfulHits.add(list);
                }
            }

            String partialFailureMessage = null;
            if (failureCount > 0) {
                if (successfulHits.isEmpty() || allowPartialResults == false) {
                    listener.onFailure(firstError != null ? firstError : new IOException("All Redis KNN shard requests failed"));
                    return;
                }
                int totalShards = shardHits.length + missingReplicaCount;
                String errSummary = firstError != null ? firstError.getMessage() : "unknown";
                partialFailureMessage = "partial Redis KNN results: "
                    + failureCount
                    + "/"
                    + totalShards
                    + " shard(s) failed ("
                    + errSummary
                    + ")";
                logger.warn(
                    "Redis KNN scatter-gather partial failure: [{}/{}] shards failed (first error: {}); "
                        + "gathering partial results from [{}] responsive shard(s)",
                    failureCount,
                    totalShards,
                    errSummary,
                    successfulHits.size()
                );
            }

            RedisHitList gathered = HitGatherer.gatherTopK(successfulHits, k).withPartialFailureMessage(partialFailureMessage);
            listener.onResponse(gathered);
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    private TargetSelection selectShardTargets(List<ClusterShard> shards, RedisReadFrom policy, ConnectionRole replicaRole) {
        int ticket = Math.floorMod(roundRobinCounter.getAndIncrement(), Integer.MAX_VALUE);
        List<PoolKey> targets = new ArrayList<>(shards.size());
        int missingReplicas = 0;
        Exception missingReplicaError = null;

        for (int i = 0; i < shards.size(); i++) {
            ClusterShard shard = shards.get(i);
            List<RedisEndpoint> replicas = shard.replicas();
            int shardSeed = ticket + i;
            switch (policy) {
                case MASTER -> targets.add(new PoolKey(shard.master(), ConnectionRole.DATA_MASTER));
                case REPLICA_PREFERRED -> {
                    if (replicas.isEmpty() == false) {
                        RedisEndpoint chosen = replicas.get(Math.floorMod(shardSeed, replicas.size()));
                        targets.add(new PoolKey(chosen, replicaRole));
                    } else {
                        targets.add(new PoolKey(shard.master(), ConnectionRole.DATA_MASTER));
                    }
                }
                case ANY -> {
                    int totalChoices = 1 + replicas.size();
                    int idx = Math.floorMod(shardSeed, totalChoices);
                    if (idx == 0) {
                        targets.add(new PoolKey(shard.master(), ConnectionRole.DATA_MASTER));
                    } else {
                        targets.add(new PoolKey(replicas.get(idx - 1), replicaRole));
                    }
                }
                case REPLICA_ONLY -> {
                    if (replicas.isEmpty() == false) {
                        RedisEndpoint chosen = replicas.get(Math.floorMod(shardSeed, replicas.size()));
                        targets.add(new PoolKey(chosen, replicaRole));
                    } else {
                        missingReplicas++;
                        if (missingReplicaError == null) {
                            missingReplicaError = new IOException(
                                "No replica available for Redis shard mastered by [" + shard.master() + "] with read_from=replica_only"
                            );
                        }
                    }
                }
            }
        }
        return new TargetSelection(targets, missingReplicas, missingReplicaError);
    }

    private Set<PoolKey> collectActivePoolKeys(List<ClusterShard> shards, ConnectionRole replicaRole) {
        Set<PoolKey> active = new HashSet<>();
        for (ClusterShard shard : shards) {
            active.add(new PoolKey(shard.master(), ConnectionRole.DATA_MASTER));
            for (RedisEndpoint replica : shard.replicas()) {
                active.add(new PoolKey(replica, replicaRole));
            }
        }
        if (sentinelEnabled) {
            for (RedisEndpoint sentinel : sentinelEndpoints) {
                active.add(new PoolKey(sentinel, ConnectionRole.SENTINEL));
            }
        }
        return active;
    }

    private void evictUnusedConnections(Set<PoolKey> activeKeys) {
        Set<PoolKey> keep = new HashSet<>(activeKeys);
        for (RedisEndpoint seed : seedEndpoints) {
            keep.add(new PoolKey(seed, ConnectionRole.DATA_MASTER));
        }
        if (sentinelEnabled) {
            for (RedisEndpoint sentinel : sentinelEndpoints) {
                keep.add(new PoolKey(sentinel, ConnectionRole.SENTINEL));
            }
        }
        eventLoop.evictUnused(keep);
    }

    private AuthCredentials credentialsFor(ConnectionRole role) {
        return role == ConnectionRole.SENTINEL ? this.sentinelCredentials : this.dataCredentials;
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            completeDiscoveryWaiters(null, new IOException("Redis KNN client is closed"));
            eventLoop.close();
            this.dataCredentials = AuthCredentials.NONE;
            this.sentinelCredentials = AuthCredentials.NONE;
        }
    }

    private static AuthCredentials buildCredentials(
        @Nullable SecureString username,
        @Nullable SecureString password,
        String usernameSettingKey,
        String passwordSettingKey
    ) {
        byte[] userBytes = toUtf8Bytes(username);
        byte[] passBytes = toUtf8Bytes(password);
        if (passBytes == null || passBytes.length == 0) {
            if (userBytes != null && userBytes.length > 0) {
                throw new IllegalArgumentException("[" + usernameSettingKey + "] cannot be set without [" + passwordSettingKey + "]");
            }
            return AuthCredentials.NONE;
        }
        return new AuthCredentials(userBytes, passBytes);
    }

    private static byte[] toUtf8Bytes(@Nullable SecureString secret) {
        if (secret == null || secret.length() == 0) {
            return null;
        }
        ByteBuffer encoded = StandardCharsets.UTF_8.encode(CharBuffer.wrap(secret.getChars()));
        byte[] bytes = new byte[encoded.remaining()];
        encoded.get(bytes);
        return bytes;
    }

    private record TargetSelection(List<PoolKey> targets, int missingReplicaCount, @Nullable Exception missingReplicaError) {}

    private record TopologySnapshot(List<ClusterShard> shards, long expiresAtNanos) {}
}
