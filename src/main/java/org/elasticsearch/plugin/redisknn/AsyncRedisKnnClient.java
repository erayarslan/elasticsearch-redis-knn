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
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.redisknn.RedisEventLoop.AuthCredentials;
import org.elasticsearch.plugin.redisknn.RedisEventLoop.ClientClosedException;
import org.elasticsearch.plugin.redisknn.RedisEventLoop.ConnectionRole;
import org.elasticsearch.plugin.redisknn.RedisEventLoop.PipelineSaturatedException;
import org.elasticsearch.plugin.redisknn.RedisEventLoop.PoolKey;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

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
 *       separate optional Sentinel credentials, healthy replica filtering, and failover refresh.</li>
 *   <li>Static multi-node scatter-gather ({@code redis_knn.nodes}).</li>
 *   <li>Single-node Redis ({@code redis_knn.host} / {@code redis_knn.port}).</li>
 * </ul>
 */
public class AsyncRedisKnnClient implements Closeable {

    private static final Logger logger = LogManager.getLogger(AsyncRedisKnnClient.class);

    private static final long MIN_ATTEMPT_TIMEOUT_NANOS = TimeUnit.MILLISECONDS.toNanos(10);
    private static final long MIN_TOPOLOGY_REFRESH_COOLDOWN_NANOS = TimeUnit.MILLISECONDS.toNanos(500);
    private static final int MAX_COORDINATOR_FAILOVER_ATTEMPTS = 3;

    enum TopologyMode {
        STATIC,
        CLUSTER,
        SENTINEL
    }

    private final Executor executor;
    @Nullable
    private final ThreadContext threadContext;
    private final RedisEventLoop eventLoop;
    private final int maxConnectionsPerNode;
    private final int channelsPerNode;
    private final int maxInFlightPerChannel;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicBoolean topologyRefreshRequested = new AtomicBoolean(false);
    private final AtomicLong topologyGeneration = new AtomicLong(0L);
    private final AtomicLong lastRefreshRequestNanos = new AtomicLong(0L);
    private final AtomicInteger roundRobinCounter = new AtomicInteger(0);
    private final AtomicInteger coordinatorRoundRobinCounter = new AtomicInteger(0);
    private final AtomicInteger seedRotationCounter = new AtomicInteger(0);
    private final AtomicInteger sentinelRotationCounter = new AtomicInteger(0);

    private final Object discoveryLock = new Object();
    private final Object credentialsLock = new Object();
    private boolean discoveryInFlight = false;
    private long discoveryInFlightGen = -1L;
    private long refreshRequestSeq = 0L;
    private final List<DiscoveryWaiter> discoveryWaiters = new ArrayList<>();

    private volatile AuthCredentials dataCredentials;
    private volatile AuthCredentials sentinelCredentials;

    private volatile String singleHost;
    private volatile int singlePort;
    private volatile List<String> configuredNodeSpecs;
    private volatile List<RedisEndpoint> seedEndpoints;
    private volatile long timeoutNanos;
    private volatile TopologyMode topologyMode;
    private volatile long topologyRefreshIntervalNanos;
    private volatile boolean allowPartialResults;
    private volatile RedisReadFrom readFrom;
    private volatile RedisClusterSearchMode clusterSearchMode;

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
            null,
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
            null,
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
            null,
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
            null,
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
     * Full constructor without explicit {@link ThreadContext} (convenience overload for unit tests).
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
        this(
            executor,
            null,
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            channelsPerNode,
            maxInFlightPerChannel,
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
     * deployments defaulting {@code clusterSearchMode} to {@link RedisClusterSearchMode#SCATTER}.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        @Nullable ThreadContext threadContext,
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
        this(
            executor,
            threadContext,
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            channelsPerNode,
            maxInFlightPerChannel,
            clusterEnabled,
            topologyRefreshInterval,
            allowPartialResults,
            readFrom,
            RedisClusterSearchMode.SCATTER,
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
     * deployments with explicit {@link ThreadContext}, multiplexing stripe, backpressure, and
     * {@link RedisClusterSearchMode} configuration.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        @Nullable ThreadContext threadContext,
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
        RedisClusterSearchMode clusterSearchMode,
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
        this.executor = executor;
        this.threadContext = threadContext;
        this.topologyMode = resolveTopologyMode(clusterEnabled, sentinelEnabled);
        this.maxConnectionsPerNode = maxConnectionsPerNode;
        this.channelsPerNode = Math.min(channelsPerNode, maxConnectionsPerNode);
        this.maxInFlightPerChannel = maxInFlightPerChannel;
        this.singleHost = Objects.requireNonNull(host, "host must not be null");
        this.singlePort = port;
        this.configuredNodeSpecs = nodeSpecs == null ? List.of() : List.copyOf(nodeSpecs);
        this.seedEndpoints = RedisKnnSettings.resolveConfiguredEndpoints(this.configuredNodeSpecs, this.singleHost, this.singlePort);
        this.timeoutNanos = Math.max(1L, Objects.requireNonNull(timeout, "timeout must not be null").nanos());
        this.topologyRefreshIntervalNanos = Math.max(
            1L,
            Objects.requireNonNull(topologyRefreshInterval, "topologyRefreshInterval must not be null").nanos()
        );
        this.allowPartialResults = allowPartialResults;
        this.readFrom = Objects.requireNonNull(readFrom, "readFrom must not be null");
        this.clusterSearchMode = Objects.requireNonNull(clusterSearchMode, "clusterSearchMode must not be null");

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

        this.eventLoop = new RedisEventLoop(
            executor,
            threadContext,
            this.channelsPerNode,
            this.maxInFlightPerChannel,
            this::credentialsFor
        );
    }

    private static TopologyMode resolveTopologyMode(boolean clusterEnabled, boolean sentinelEnabled) {
        if (clusterEnabled && sentinelEnabled) {
            throw new IllegalArgumentException("redis_knn.cluster.enabled and redis_knn.sentinel.enabled cannot both be true");
        }
        if (clusterEnabled) {
            return TopologyMode.CLUSTER;
        }
        if (sentinelEnabled) {
            return TopologyMode.SENTINEL;
        }
        return TopologyMode.STATIC;
    }

    /**
     * Atomically validates and updates both data-node and Sentinel credentials (used during keystore reload).
     * Neither credential set is mutated if either fails validation.
     */
    public void reloadCredentials(
        @Nullable SecureString username,
        @Nullable SecureString password,
        @Nullable SecureString sentinelUsername,
        @Nullable SecureString sentinelPassword
    ) {
        AuthCredentials nextData = buildCredentials(
            username,
            password,
            RedisKnnSettings.REDIS_USERNAME.getKey(),
            RedisKnnSettings.REDIS_PASSWORD.getKey()
        );
        final AuthCredentials nextSentinel;
        try {
            nextSentinel = buildCredentials(
                sentinelUsername,
                sentinelPassword,
                RedisKnnSettings.SENTINEL_USERNAME.getKey(),
                RedisKnnSettings.SENTINEL_PASSWORD.getKey()
            );
        } catch (RuntimeException e) {
            nextData.clear();
            throw e;
        }
        synchronized (credentialsLock) {
            if (closed.get()) {
                nextData.clear();
                nextSentinel.clear();
                return;
            }
            boolean dataChanged = nextData.equals(this.dataCredentials) == false;
            boolean sentinelChanged = nextSentinel.equals(this.sentinelCredentials) == false;
            if (dataChanged) {
                AuthCredentials prevData = this.dataCredentials;
                this.dataCredentials = nextData;
                eventLoop.resetDataConnections("Redis credentials rotated", prevData::clear);
            } else {
                nextData.clear();
            }
            if (sentinelChanged) {
                AuthCredentials prevSentinel = this.sentinelCredentials;
                this.sentinelCredentials = nextSentinel;
                eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel credentials rotated", prevSentinel::clear);
            } else {
                nextSentinel.clear();
            }
            if (dataChanged || sentinelChanged) {
                invalidateTopology();
            }
        }
    }

    /**
     * Atomically updates Redis data-node credentials and resets pooled data-plane connections.
     */
    public void updateCredentials(@Nullable SecureString username, @Nullable SecureString password) {
        AuthCredentials next = buildCredentials(
            username,
            password,
            RedisKnnSettings.REDIS_USERNAME.getKey(),
            RedisKnnSettings.REDIS_PASSWORD.getKey()
        );
        synchronized (credentialsLock) {
            if (closed.get()) {
                next.clear();
                return;
            }
            if (next.equals(this.dataCredentials) == false) {
                AuthCredentials prev = this.dataCredentials;
                this.dataCredentials = next;
                eventLoop.resetDataConnections("Redis credentials rotated", prev::clear);
                invalidateTopology();
            } else {
                next.clear();
            }
        }
    }

    /**
     * Atomically updates Redis Sentinel credentials and resets pooled Sentinel connections.
     */
    public void updateSentinelCredentials(@Nullable SecureString sentinelUsername, @Nullable SecureString sentinelPassword) {
        AuthCredentials next = buildCredentials(
            sentinelUsername,
            sentinelPassword,
            RedisKnnSettings.SENTINEL_USERNAME.getKey(),
            RedisKnnSettings.SENTINEL_PASSWORD.getKey()
        );
        synchronized (credentialsLock) {
            if (closed.get()) {
                next.clear();
                return;
            }
            if (next.equals(this.sentinelCredentials) == false) {
                AuthCredentials prev = this.sentinelCredentials;
                this.sentinelCredentials = next;
                eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel credentials rotated", prev::clear);
                invalidateTopology();
            } else {
                next.clear();
            }
        }
    }

    public void updateHost(String newHost) {
        Objects.requireNonNull(newHost, "host must not be null");
        boolean shouldEvictStatic = false;
        synchronized (discoveryLock) {
            if (newHost.equals(this.singleHost) == false) {
                this.singleHost = newHost;
                shouldEvictStatic = refreshSeedEndpointsLocked();
            }
        }
        if (shouldEvictStatic) {
            evictUnusedConnections(Set.of());
        }
    }

    public void updatePort(int newPort) {
        boolean shouldEvictStatic = false;
        synchronized (discoveryLock) {
            if (newPort != this.singlePort) {
                this.singlePort = newPort;
                shouldEvictStatic = refreshSeedEndpointsLocked();
            }
        }
        if (shouldEvictStatic) {
            evictUnusedConnections(Set.of());
        }
    }

    public void updateNodes(List<String> newNodes) {
        List<String> copy = newNodes == null ? List.of() : List.copyOf(newNodes);
        boolean shouldEvictStatic = false;
        synchronized (discoveryLock) {
            if (copy.equals(this.configuredNodeSpecs) == false) {
                this.configuredNodeSpecs = copy;
                shouldEvictStatic = refreshSeedEndpointsLocked();
            }
        }
        if (shouldEvictStatic) {
            evictUnusedConnections(Set.of());
        }
    }

    public void updateTimeout(TimeValue newTimeout) {
        this.timeoutNanos = Math.max(1L, Objects.requireNonNull(newTimeout, "timeout must not be null").nanos());
    }

    /**
     * Atomically updates cluster and Sentinel enablement together so transitions between
     * Cluster and Sentinel modes succeed in a single dynamic cluster settings update.
     */
    public void updateTopologyMode(boolean clusterEnabled, boolean sentinelEnabled) {
        TopologyMode nextMode = resolveTopologyMode(clusterEnabled, sentinelEnabled);
        boolean switchedToStatic = false;
        boolean leftSentinel = false;
        boolean leftCluster = false;
        synchronized (discoveryLock) {
            if (this.topologyMode != nextMode) {
                leftSentinel = (this.topologyMode == TopologyMode.SENTINEL);
                leftCluster = (this.topologyMode == TopologyMode.CLUSTER);
                this.topologyMode = nextMode;
                invalidateTopologyLocked();
                switchedToStatic = (nextMode == TopologyMode.STATIC);
            }
        }
        if (leftSentinel) {
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel mode disabled");
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL_REPLICA, "Redis Sentinel mode disabled");
        }
        if (leftCluster) {
            eventLoop.resetRoleConnections(ConnectionRole.DATA_REPLICA, "Redis Cluster mode disabled");
        }
        if (switchedToStatic) {
            evictUnusedConnections(Set.of());
        }
    }

    public void updateClusterEnabled(boolean enabled) {
        synchronized (discoveryLock) {
            updateTopologyMode(enabled, this.topologyMode == TopologyMode.SENTINEL);
        }
    }

    public void updateSentinelEnabled(boolean enabled) {
        synchronized (discoveryLock) {
            updateTopologyMode(this.topologyMode == TopologyMode.CLUSTER, enabled);
        }
    }

    public void updateSentinelMaster(String master) {
        String normalized = master == null ? "" : master;
        synchronized (discoveryLock) {
            if (normalized.equals(this.sentinelMaster) == false) {
                this.sentinelMaster = normalized;
                this.resolvedSentinelMasterNames = RedisKnnSettings.resolveSentinelMasterNames(this.sentinelMaster, this.sentinelMasters);
                invalidateTopologyLocked();
            }
        }
    }

    public void updateSentinelMasters(List<String> masters) {
        List<String> copy = masters == null ? List.of() : List.copyOf(masters);
        synchronized (discoveryLock) {
            if (copy.equals(this.sentinelMasters) == false) {
                this.sentinelMasters = copy;
                this.resolvedSentinelMasterNames = RedisKnnSettings.resolveSentinelMasterNames(this.sentinelMaster, this.sentinelMasters);
                invalidateTopologyLocked();
            }
        }
    }

    public void updateSentinelNodes(List<String> nodes) {
        List<String> copy = nodes == null ? List.of() : List.copyOf(nodes);
        boolean changed = false;
        synchronized (discoveryLock) {
            if (copy.equals(this.sentinelNodeSpecs) == false) {
                this.sentinelNodeSpecs = copy;
                this.sentinelEndpoints = RedisKnnSettings.resolveSentinelEndpoints(
                    this.sentinelNodeSpecs,
                    this.configuredNodeSpecs,
                    this.singleHost,
                    this.singlePort
                );
                invalidateTopologyLocked();
                changed = true;
            }
        }
        if (changed) {
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel endpoints updated");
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
        synchronized (discoveryLock) {
            RedisReadFrom prev = this.readFrom;
            this.readFrom = newReadFrom;
            if (this.topologyMode == TopologyMode.SENTINEL && prev == RedisReadFrom.MASTER && newReadFrom != RedisReadFrom.MASTER) {
                invalidateTopologyLocked();
            }
        }
    }

    public void updateClusterSearchMode(RedisClusterSearchMode newSearchMode) {
        this.clusterSearchMode = Objects.requireNonNull(newSearchMode, "clusterSearchMode must not be null");
    }

    private boolean refreshSeedEndpointsLocked() {
        this.seedEndpoints = RedisKnnSettings.resolveConfiguredEndpoints(this.configuredNodeSpecs, this.singleHost, this.singlePort);
        this.sentinelEndpoints = RedisKnnSettings.resolveSentinelEndpoints(
            this.sentinelNodeSpecs,
            this.configuredNodeSpecs,
            this.singleHost,
            this.singlePort
        );
        invalidateTopologyLocked();
        return this.topologyMode == TopologyMode.STATIC;
    }

    void invalidateTopology() {
        synchronized (discoveryLock) {
            invalidateTopologyLocked();
        }
    }

    private void invalidateTopologyLocked() {
        this.topologyGeneration.incrementAndGet();
        this.cachedTopology = null;
        this.refreshRequestSeq++;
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

    public RedisClusterSearchMode clusterSearchMode() {
        return clusterSearchMode;
    }

    /**
     * Executes an asynchronous, auto-pipelined RediSearch KNN {@code FT.SEARCH} across the
     * configured Redis endpoint or discovered Redis Cluster / Sentinel shards, gathering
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
            listener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        final ByteBuffer commandBuffer = Resp2Codec.encodeFtSearchCommand(index, vectorField, vector, idField, k, redisFilter);
        final long deadlineNanos = System.nanoTime() + timeoutNanos;
        final TopologyMode mode = this.topologyMode;
        final RedisClusterSearchMode searchMode = this.clusterSearchMode;

        if (mode == TopologyMode.STATIC) {
            List<RedisEndpoint> staticNodes = this.seedEndpoints;
            List<PoolKey> targets = new ArrayList<>(staticNodes.size());
            for (RedisEndpoint ep : staticNodes) {
                targets.add(new PoolKey(ep, ConnectionRole.DATA_MASTER));
            }
            if (searchMode == RedisClusterSearchMode.COORDINATOR && targets.size() > 1) {
                searchViaCoordinator(
                    new CoordinatorSelection(targets, targets.size(), null),
                    mode,
                    commandBuffer,
                    idField,
                    k,
                    metric,
                    deadlineNanos,
                    listener
                );
            } else {
                scatterAndGather(new TargetSelection(targets, 0, null), mode, commandBuffer, idField, k, metric, deadlineNanos, listener);
            }
            return;
        }

        resolveShardsAsync(mode, deadlineNanos, false, listener.delegateFailure((l, snapshot) -> {
            ConnectionRole replicaRole = mode == TopologyMode.CLUSTER ? ConnectionRole.DATA_REPLICA : ConnectionRole.SENTINEL_REPLICA;
            if (mode == TopologyMode.CLUSTER && searchMode == RedisClusterSearchMode.COORDINATOR) {
                CoordinatorSelection coordSelection = selectCoordinatorTargets(snapshot.shards(), this.readFrom, replicaRole);
                searchViaCoordinator(coordSelection, mode, commandBuffer, idField, k, metric, deadlineNanos, l);
            } else {
                TargetSelection selection = selectShardTargets(
                    snapshot.shards(),
                    this.readFrom,
                    replicaRole,
                    snapshot.failedDiscoveryCount(),
                    snapshot.discoveryError()
                );
                scatterAndGather(selection, mode, commandBuffer, idField, k, metric, deadlineNanos, l);
            }
        }));
    }

    /**
     * Non-blocking singleflight topology resolution: when cache is warm and matches the current
     * topology generation, completes synchronously outside the lock; when cold/dirty, coalesces
     * concurrent callers onto a single async discovery flight while preserving each waiter's
     * own {@link ThreadContext} and individual request deadline.
     */
    private void resolveShardsAsync(
        TopologyMode mode,
        long deadlineNanos,
        boolean retriedOnLeaderTimeout,
        ActionListener<TopologySnapshot> listener
    ) {
        if (closed.get()) {
            listener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        long now = System.nanoTime();
        long currentGen = topologyGeneration.get();
        TopologySnapshot snapshot = cachedTopology;
        if (snapshot != null
            && snapshot.generation() == currentGen
            && snapshot.mode() == mode
            && RedisEventLoop.isExpired(now, snapshot.expiresAtNanos()) == false
            && topologyRefreshRequested.get() == false) {
            listener.onResponse(snapshot);
            return;
        }

        // Capture the caller's own ThreadContext BEFORE joining singleflight waiters so no user
        // request ever inherits another user's security headers or degradation response headers.
        final Supplier<ThreadContext.StoredContext> waiterContext = threadContext != null ? threadContext.newRestorableContext(true) : null;

        TopologySnapshot warmSnapshot = null;
        boolean clientClosed = false;
        boolean startDiscovery = false;
        long launchGen = -1L;
        long launchRefreshSeq = -1L;
        TopologySnapshot previousSnapshot = null;

        synchronized (discoveryLock) {
            if (closed.get()) {
                clientClosed = true;
            } else {
                now = System.nanoTime();
                currentGen = topologyGeneration.get();
                snapshot = cachedTopology;
                if (snapshot != null
                    && snapshot.generation() == currentGen
                    && snapshot.mode() == mode
                    && RedisEventLoop.isExpired(now, snapshot.expiresAtNanos()) == false
                    && topologyRefreshRequested.get() == false) {
                    warmSnapshot = snapshot;
                } else {
                    discoveryWaiters.add(
                        new DiscoveryWaiter(currentGen, mode, deadlineNanos, retriedOnLeaderTimeout, waiterContext, listener)
                    );
                    if (discoveryInFlight == false || discoveryInFlightGen != currentGen) {
                        discoveryInFlight = true;
                        discoveryInFlightGen = currentGen;
                        startDiscovery = true;
                        launchGen = currentGen;
                        launchRefreshSeq = this.refreshRequestSeq;
                        previousSnapshot = (snapshot != null && snapshot.mode() == mode) ? snapshot : null;
                    }
                }
            }
        }

        // Invoke outside discoveryLock to prevent lock-inversion or re-entrant deadlock.
        if (clientClosed) {
            listener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        if (warmSnapshot != null) {
            listener.onResponse(warmSnapshot);
            return;
        }

        if (startDiscovery) {
            final long expectedGen = launchGen;
            final long expectedRefreshSeq = launchRefreshSeq;
            final TopologySnapshot previous = previousSnapshot;
            // When a valid previous topology exists, cap refresh discovery to half the remaining request
            // budget so that if Sentinels/seeds are down, FT.SEARCH still has budget to run on fallback.
            final long discoveryDeadlineNanos;
            if (previous != null && previous.shards().isEmpty() == false) {
                long rem = deadlineNanos - now;
                long capped = Math.max(MIN_ATTEMPT_TIMEOUT_NANOS, rem / 2L);
                discoveryDeadlineNanos = rem > MIN_ATTEMPT_TIMEOUT_NANOS ? now + Math.min(rem, capped) : deadlineNanos;
            } else {
                discoveryDeadlineNanos = deadlineNanos;
            }
            ActionListener<DiscoveryResult> completion = new ActionListener<>() {
                @Override
                public void onResponse(DiscoveryResult discovered) {
                    long ttlNanos = discovered.degradedReplicaDiscovery()
                        ? Math.min(topologyRefreshIntervalNanos, MIN_TOPOLOGY_REFRESH_COOLDOWN_NANOS)
                        : topologyRefreshIntervalNanos;
                    long expiresAt = System.nanoTime() + ttlNanos;
                    TopologySnapshot fresh = new TopologySnapshot(
                        discovered.shards(),
                        expiresAt,
                        expectedGen,
                        mode,
                        discovered.failedDiscoveryCount(),
                        discovered.firstError()
                    );
                    boolean shouldEvict = false;
                    synchronized (discoveryLock) {
                        if (closed.get() == false && topologyGeneration.get() == expectedGen) {
                            cachedTopology = fresh;
                            if (refreshRequestSeq == expectedRefreshSeq) {
                                topologyRefreshRequested.set(false);
                            }
                            shouldEvict = true;
                        }
                    }
                    if (shouldEvict) {
                        ConnectionRole replicaRole = mode == TopologyMode.CLUSTER
                            ? ConnectionRole.DATA_REPLICA
                            : ConnectionRole.SENTINEL_REPLICA;
                        evictUnusedConnections(collectActivePoolKeys(discovered.shards(), replicaRole, mode));
                    }
                    completeDiscoveryWaiters(expectedGen, fresh, null);
                }

                @Override
                public void onFailure(Exception err) {
                    TopologySnapshot retained = null;
                    synchronized (discoveryLock) {
                        if (closed.get() == false
                            && topologyGeneration.get() == expectedGen
                            && previous != null
                            && previous.shards().isEmpty() == false) {
                            long backoffNanos = Math.min(topologyRefreshIntervalNanos, MIN_TOPOLOGY_REFRESH_COOLDOWN_NANOS);
                            retained = new TopologySnapshot(
                                previous.shards(),
                                System.nanoTime() + backoffNanos,
                                expectedGen,
                                mode,
                                previous.failedDiscoveryCount(),
                                previous.discoveryError()
                            );
                            cachedTopology = retained;
                            if (refreshRequestSeq == expectedRefreshSeq) {
                                topologyRefreshRequested.set(false);
                            }
                        }
                    }
                    if (retained != null) {
                        logger.warn(
                            "Failed to refresh Redis topology ({}); retaining previous [{}] shard(s)",
                            err.getMessage(),
                            retained.shards().size()
                        );
                        completeDiscoveryWaiters(expectedGen, retained, null);
                    } else {
                        completeDiscoveryWaiters(expectedGen, null, err);
                    }
                }
            };

            // Stash ThreadContext so background CLUSTER SLOTS / SENTINEL discovery never captures any user's context.
            if (threadContext != null) {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    launchDiscovery(mode, previous, discoveryDeadlineNanos, completion);
                }
            } else {
                launchDiscovery(mode, previous, discoveryDeadlineNanos, completion);
            }
        }
    }

    private void launchDiscovery(
        TopologyMode mode,
        @Nullable TopologySnapshot previous,
        long discoveryDeadlineNanos,
        ActionListener<DiscoveryResult> completion
    ) {
        try {
            if (mode == TopologyMode.CLUSTER) {
                discoverClusterShardsAsync(previous, discoveryDeadlineNanos, completion);
            } else {
                discoverSentinelShardsAsync(discoveryDeadlineNanos, completion);
            }
        } catch (Exception e) {
            completion.onFailure(e);
        }
    }

    private void completeDiscoveryWaiters(long completedGen, @Nullable TopologySnapshot snapshot, @Nullable Exception error) {
        List<DiscoveryWaiter> toComplete = new ArrayList<>();
        synchronized (discoveryLock) {
            if (completedGen < 0L) {
                discoveryInFlight = false;
                toComplete.addAll(discoveryWaiters);
                discoveryWaiters.clear();
            } else {
                if (discoveryInFlightGen == completedGen) {
                    discoveryInFlight = false;
                }
                Iterator<DiscoveryWaiter> it = discoveryWaiters.iterator();
                while (it.hasNext()) {
                    DiscoveryWaiter w = it.next();
                    if (w.generation() == completedGen) {
                        toComplete.add(w);
                        it.remove();
                    }
                }
            }
        }
        int count = toComplete.size();
        for (int i = 0; i < count; i++) {
            final DiscoveryWaiter waiter = toComplete.get(i);
            Runnable notify = () -> notifySingleWaiter(waiter, snapshot, error);
            if (count > 1) {
                try {
                    if (threadContext != null) {
                        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                            executor.execute(notify);
                        }
                    } else {
                        executor.execute(notify);
                    }
                    continue;
                } catch (RuntimeException rejected) {
                    // Fall through to inline notification to guarantee listener liveness.
                }
            }
            notify.run();
        }
    }

    private void notifySingleWaiter(DiscoveryWaiter waiter, @Nullable TopologySnapshot snapshot, @Nullable Exception error) {
        Runnable action = () -> {
            long now = System.nanoTime();
            if (error != null) {
                // If the leader's discovery timed out but this waiter joined later with plenty of its own
                // deadline left, give it one fresh discovery attempt instead of failing prematurely.
                if (error instanceof TimeoutException
                    && waiter.retriedOnLeaderTimeout() == false
                    && closed.get() == false
                    && (waiter.deadlineNanos() - now) >= MIN_ATTEMPT_TIMEOUT_NANOS) {
                    resolveShardsAsync(waiter.mode(), waiter.deadlineNanos(), true, waiter.listener());
                    return;
                }
                waiter.listener().onFailure(error);
            } else if (RedisEventLoop.isExpired(now, waiter.deadlineNanos())) {
                waiter.listener().onFailure(new TimeoutException("Timed out waiting for Redis topology discovery"));
            } else {
                waiter.listener().onResponse(snapshot);
            }
        };
        Supplier<ThreadContext.StoredContext> ctx = waiter.restorableContext();
        if (ctx != null) {
            try (ThreadContext.StoredContext ignored = ctx.get()) {
                action.run();
            } catch (Exception e) {
                logger.warn("Unexpected exception completing Redis topology discovery waiter", e);
            }
        } else {
            try {
                action.run();
            } catch (Exception e) {
                logger.warn("Unexpected exception completing Redis topology discovery waiter", e);
            }
        }
    }

    private void discoverClusterShardsAsync(
        @Nullable TopologySnapshot previous,
        long deadlineNanos,
        ActionListener<DiscoveryResult> listener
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
        int startOffset = Math.floorMod(seedRotationCounter.get(), candidates.size());
        tryClusterSeed(candidates, startOffset, 0, Resp2Codec.encodeClusterSlotsCommand(), deadlineNanos, null, listener);
    }

    private void tryClusterSeed(
        List<RedisEndpoint> candidates,
        int startOffset,
        int attemptIndex,
        ByteBuffer clusterSlotsCmd,
        long overallDeadlineNanos,
        @Nullable Exception lastError,
        ActionListener<DiscoveryResult> listener
    ) {
        int totalCandidates = candidates.size();
        if (attemptIndex >= totalCandidates) {
            listener.onFailure(lastError != null ? lastError : new IOException("Failed to discover Redis Cluster shards"));
            return;
        }
        long now = System.nanoTime();
        if (RedisEventLoop.isExpired(now, overallDeadlineNanos)) {
            listener.onFailure(lastError != null ? lastError : new TimeoutException("Timed out discovering Redis Cluster topology"));
            return;
        }
        int remainingCandidates = totalCandidates - attemptIndex;
        long attemptDeadlineNanos = computeAttemptDeadline(now, overallDeadlineNanos, remainingCandidates);
        RedisEndpoint candidate = candidates.get((startOffset + attemptIndex) % totalCandidates);

        eventLoop.send(
            new PoolKey(candidate, ConnectionRole.DATA_MASTER),
            clusterSlotsCmd.duplicate(),
            attemptDeadlineNanos,
            new ActionListener<>() {
                @Override
                public void onResponse(Object reply) {
                    List<ClusterShard> shards;
                    try {
                        shards = Resp2Codec.parseClusterSlotsResponse(reply, candidate.host());
                    } catch (Exception e) {
                        seedRotationCounter.incrementAndGet();
                        tryClusterSeed(candidates, startOffset, attemptIndex + 1, clusterSlotsCmd, overallDeadlineNanos, e, listener);
                        return;
                    }
                    logger.debug("Discovered [{}] Redis Cluster shard(s) via seed [{}]: {}", shards.size(), candidate, shards);
                    listener.onResponse(new DiscoveryResult(shards, 0, null, false));
                }

                @Override
                public void onFailure(Exception err) {
                    seedRotationCounter.incrementAndGet();
                    tryClusterSeed(candidates, startOffset, attemptIndex + 1, clusterSlotsCmd, overallDeadlineNanos, err, listener);
                }
            }
        );
    }

    private void discoverSentinelShardsAsync(long deadlineNanos, ActionListener<DiscoveryResult> listener) {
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
        AtomicBoolean degradedReplicaDiscovery = new AtomicBoolean(false);
        AtomicInteger remaining = new AtomicInteger(totalMasters);
        int startOffset = Math.floorMod(sentinelRotationCounter.get(), sentinels.size());

        for (int i = 0; i < totalMasters; i++) {
            final int slotIdx = i;
            String masterName = masterNames.get(i);
            resolveSingleSentinelMaster(
                masterName,
                sentinels,
                startOffset,
                0,
                fetchReplicas,
                deadlineNanos,
                null,
                degradedReplicaDiscovery,
                new ActionListener<>() {
                    @Override
                    public void onResponse(ClusterShard shard) {
                        resolvedSlots[slotIdx] = shard;
                        finishSentinelSlot(resolvedSlots, firstError, degradedReplicaDiscovery, remaining, listener);
                    }

                    @Override
                    public void onFailure(Exception err) {
                        firstError.compareAndSet(null, err);
                        finishSentinelSlot(resolvedSlots, firstError, degradedReplicaDiscovery, remaining, listener);
                    }
                }
            );
        }
    }

    private void finishSentinelSlot(
        ClusterShard[] resolvedSlots,
        AtomicReference<Exception> firstError,
        AtomicBoolean degradedReplicaDiscovery,
        AtomicInteger remaining,
        ActionListener<DiscoveryResult> listener
    ) {
        if (remaining.decrementAndGet() != 0) {
            return;
        }
        List<ClusterShard> resolved = new ArrayList<>(resolvedSlots.length);
        int failedCount = 0;
        for (ClusterShard shard : resolvedSlots) {
            if (shard != null) {
                resolved.add(shard);
            } else {
                failedCount++;
            }
        }
        if (resolved.isEmpty() == false && (failedCount == 0 || allowPartialResults)) {
            listener.onResponse(new DiscoveryResult(List.copyOf(resolved), failedCount, firstError.get(), degradedReplicaDiscovery.get()));
        } else {
            Exception err = firstError.get();
            listener.onFailure(err != null ? err : new IOException("Failed to resolve Redis master(s) via Sentinel"));
        }
    }

    private void resolveSingleSentinelMaster(
        String masterName,
        List<RedisEndpoint> sentinels,
        int startOffset,
        int attemptIndex,
        boolean fetchReplicas,
        long overallDeadlineNanos,
        @Nullable Exception lastError,
        AtomicBoolean degradedReplicaDiscovery,
        ActionListener<ClusterShard> listener
    ) {
        int totalSentinels = sentinels.size();
        if (attemptIndex >= totalSentinels) {
            listener.onFailure(lastError != null ? lastError : new IOException("Failed to resolve Sentinel master [" + masterName + "]"));
            return;
        }
        long now = System.nanoTime();
        if (RedisEventLoop.isExpired(now, overallDeadlineNanos)) {
            listener.onFailure(
                lastError != null ? lastError : new TimeoutException("Timed out resolving Sentinel master [" + masterName + "]")
            );
            return;
        }
        int remainingSentinels = totalSentinels - attemptIndex;
        long attemptDeadlineNanos = computeAttemptDeadline(now, overallDeadlineNanos, remainingSentinels);
        RedisEndpoint sentinel = sentinels.get((startOffset + attemptIndex) % totalSentinels);
        PoolKey sentinelKey = new PoolKey(sentinel, ConnectionRole.SENTINEL);
        ByteBuffer masterCmd = Resp2Codec.encodeSentinelGetMasterAddrByNameCommand(masterName);

        eventLoop.send(sentinelKey, masterCmd, attemptDeadlineNanos, new ActionListener<>() {
            @Override
            public void onResponse(Object reply) {
                final RedisEndpoint masterEp;
                try {
                    masterEp = Resp2Codec.parseSentinelMasterAddrResponse(reply, sentinel.host());
                } catch (Exception e) {
                    sentinelRotationCounter.incrementAndGet();
                    resolveSingleSentinelMaster(
                        masterName,
                        sentinels,
                        startOffset,
                        attemptIndex + 1,
                        fetchReplicas,
                        overallDeadlineNanos,
                        e,
                        degradedReplicaDiscovery,
                        listener
                    );
                    return;
                }
                long afterMasterNow = System.nanoTime();
                if (fetchReplicas == false) {
                    listener.onResponse(new ClusterShard(masterEp, List.of()));
                    return;
                }
                if (RedisEventLoop.isExpired(afterMasterNow, overallDeadlineNanos)) {
                    degradedReplicaDiscovery.set(true);
                    listener.onResponse(new ClusterShard(masterEp, List.of()));
                    return;
                }
                // Budget SENTINEL REPLICAS to at most half the remaining request deadline so FT.SEARCH still has budget.
                long replicasDeadlineNanos = computeAttemptDeadline(afterMasterNow, overallDeadlineNanos, 2);
                ByteBuffer replicasCmd = Resp2Codec.encodeSentinelReplicasCommand(masterName);
                eventLoop.send(sentinelKey, replicasCmd, replicasDeadlineNanos, new ActionListener<>() {
                    @Override
                    public void onResponse(Object repReply) {
                        List<RedisEndpoint> replicas = List.of();
                        try {
                            List<RedisEndpoint> parsed = Resp2Codec.parseSentinelReplicasResponse(repReply, sentinel.host());
                            if (parsed.isEmpty() == false) {
                                List<RedisEndpoint> filtered = new ArrayList<>(parsed.size());
                                for (RedisEndpoint ep : parsed) {
                                    if (ep.equals(masterEp) == false) {
                                        filtered.add(ep);
                                    }
                                }
                                replicas = List.copyOf(filtered);
                            }
                        } catch (Exception e) {
                            degradedReplicaDiscovery.set(true);
                            logger.debug(
                                "Failed to parse SENTINEL REPLICAS for master [{}] from [{}]: {}",
                                masterName,
                                sentinel,
                                e.getMessage()
                            );
                        }
                        listener.onResponse(new ClusterShard(masterEp, replicas));
                    }

                    @Override
                    public void onFailure(Exception repErr) {
                        degradedReplicaDiscovery.set(true);
                        logger.debug("SENTINEL REPLICAS failed for master [{}] on [{}]: {}", masterName, sentinel, repErr.getMessage());
                        listener.onResponse(new ClusterShard(masterEp, List.of()));
                    }
                });
            }

            @Override
            public void onFailure(Exception err) {
                sentinelRotationCounter.incrementAndGet();
                resolveSingleSentinelMaster(
                    masterName,
                    sentinels,
                    startOffset,
                    attemptIndex + 1,
                    fetchReplicas,
                    overallDeadlineNanos,
                    err,
                    degradedReplicaDiscovery,
                    listener
                );
            }
        });
    }

    private static long computeAttemptDeadline(long nowNanos, long overallDeadlineNanos, int remainingAttempts) {
        long remainingNanos = overallDeadlineNanos - nowNanos;
        if (remainingAttempts <= 1 || remainingNanos <= MIN_ATTEMPT_TIMEOUT_NANOS) {
            return overallDeadlineNanos;
        }
        long budgeted = Math.max(MIN_ATTEMPT_TIMEOUT_NANOS, remainingNanos / remainingAttempts);
        return nowNanos + Math.min(remainingNanos, budgeted);
    }

    /**
     * Budgets per-attempt deadlines for coordinator failover so a blackholed/hung coordinator
     * node times out with enough remaining budget to fail over to a healthy cluster node.
     */
    private static long computeCoordinatorAttemptDeadline(long nowNanos, long overallDeadlineNanos, int remainingAttempts) {
        long remainingNanos = overallDeadlineNanos - nowNanos;
        if (remainingAttempts <= 1 || remainingNanos < 2L * MIN_ATTEMPT_TIMEOUT_NANOS) {
            return overallDeadlineNanos;
        }
        // Allocate 60% of remaining budget to the current attempt (leaving >= 40% and >= MIN_ATTEMPT_TIMEOUT_NANOS for failover).
        long budgeted = (remainingNanos * 3L) / 5L;
        long maxAllowed = remainingNanos - MIN_ATTEMPT_TIMEOUT_NANOS;
        long attemptBudget = Math.max(MIN_ATTEMPT_TIMEOUT_NANOS, Math.min(budgeted, maxAllowed));
        return nowNanos + attemptBudget;
    }

    /**
     * Executes a single cluster-wide {@code FT.SEARCH} via one round-robin selected coordinator
     * node (for Redis 8+ Search Cluster / Redis Enterprise), avoiding {@code N^2} query
     * amplification while failing over to another cluster node on transient transport,
     * backpressure, timeout, or topology errors when request budget remains.
     */
    private void searchViaCoordinator(
        CoordinatorSelection selection,
        TopologyMode mode,
        ByteBuffer commandBuffer,
        String idField,
        int k,
        DistanceMetric metric,
        long deadlineNanos,
        ActionListener<RedisHitList> listener
    ) {
        List<PoolKey> targets = selection.targets();
        if (targets.isEmpty()) {
            if (mode != TopologyMode.STATIC) {
                requestTopologyRefreshWithCooldown();
            }
            Exception err = selection.missingReplicaError() != null
                ? selection.missingReplicaError()
                : new IOException("No Redis target endpoints available");
            listener.onFailure(err);
            return;
        }
        int primaryCount = Math.min(selection.primaryPoolSize(), targets.size());
        int startIdx = Math.floorMod(coordinatorRoundRobinCounter.getAndIncrement(), primaryCount);
        int maxAttempts = Math.min(targets.size(), MAX_COORDINATOR_FAILOVER_ATTEMPTS);
        tryCoordinatorTarget(targets, startIdx, 0, maxAttempts, mode, commandBuffer, idField, k, metric, deadlineNanos, listener);
    }

    private void tryCoordinatorTarget(
        List<PoolKey> targets,
        int startIdx,
        int attempt,
        int maxAttempts,
        TopologyMode mode,
        ByteBuffer commandBuffer,
        String idField,
        int k,
        DistanceMetric metric,
        long deadlineNanos,
        ActionListener<RedisHitList> listener
    ) {
        if (closed.get()) {
            listener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        long now = System.nanoTime();
        int remainingAttempts = maxAttempts - attempt;
        long attemptDeadlineNanos = computeCoordinatorAttemptDeadline(now, deadlineNanos, remainingAttempts);
        PoolKey target = targets.get((startIdx + attempt) % targets.size());
        eventLoop.send(target, commandBuffer.duplicate(), attemptDeadlineNanos, new ActionListener<>() {
            @Override
            public void onResponse(Object reply) {
                final RedisHitList gathered;
                try {
                    RedisHitList parsed = Resp2Codec.parseFtSearchResponse(reply, idField, metric, k);
                    gathered = HitGatherer.gatherTopK(List.of(parsed), k);
                } catch (Exception e) {
                    handleFailure(e);
                    return;
                }
                // Complete listener OUTSIDE try/catch so downstream exceptions never trigger double completion.
                listener.onResponse(gathered);
            }

            @Override
            public void onFailure(Exception e) {
                handleFailure(e);
            }

            private void handleFailure(Exception e) {
                if (isTopologyTriggeringError(e) && mode != TopologyMode.STATIC) {
                    requestTopologyRefreshWithCooldown();
                }
                if (isCoordinatorFailoverError(e)
                    && closed.get() == false
                    && (attempt + 1) < maxAttempts
                    && (deadlineNanos - System.nanoTime()) >= MIN_ATTEMPT_TIMEOUT_NANOS) {
                    logger.debug(
                        "Redis coordinator [{}] failed ({}); failing over to next coordinator ({}/{})",
                        target.endpoint(),
                        e.getMessage(),
                        attempt + 2,
                        maxAttempts
                    );
                    tryCoordinatorTarget(
                        targets,
                        startIdx,
                        attempt + 1,
                        maxAttempts,
                        mode,
                        commandBuffer,
                        idField,
                        k,
                        metric,
                        deadlineNanos,
                        listener
                    );
                    return;
                }
                listener.onFailure(e);
            }
        });
    }

    private void scatterAndGather(
        TargetSelection selection,
        TopologyMode mode,
        ByteBuffer commandBuffer,
        String idField,
        int k,
        DistanceMetric metric,
        long deadlineNanos,
        ActionListener<RedisHitList> listener
    ) {
        List<PoolKey> targets = selection.targets();
        if (targets.isEmpty()) {
            if (mode != TopologyMode.STATIC) {
                requestTopologyRefreshWithCooldown();
            }
            Exception err = selection.missingReplicaError() != null
                ? selection.missingReplicaError()
                : new IOException("No Redis target endpoints available");
            listener.onFailure(err);
            return;
        }

        final int numTargets = targets.size();
        final RedisHitList[] shardHits = new RedisHitList[numTargets];
        final AtomicInteger remaining = new AtomicInteger(numTargets);
        final AtomicInteger failures = new AtomicInteger(selection.preExistingFailureCount());
        final AtomicReference<Exception> firstError = new AtomicReference<>(selection.missingReplicaError());
        final AtomicBoolean sawTopologyTriggerError = new AtomicBoolean(isTopologyTriggeringError(selection.missingReplicaError()));

        for (int i = 0; i < numTargets; i++) {
            final int idx = i;
            PoolKey target = targets.get(i);
            eventLoop.send(target, commandBuffer.duplicate(), deadlineNanos, new ActionListener<>() {
                @Override
                public void onResponse(Object reply) {
                    try {
                        shardHits[idx] = Resp2Codec.parseFtSearchResponse(reply, idField, metric, k);
                    } catch (Exception e) {
                        failures.incrementAndGet();
                        firstError.compareAndSet(null, e);
                        if (isTopologyTriggeringError(e)) {
                            sawTopologyTriggerError.set(true);
                        }
                    } finally {
                        onShardDone();
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    failures.incrementAndGet();
                    firstError.compareAndSet(null, e);
                    if (isTopologyTriggeringError(e)) {
                        sawTopologyTriggerError.set(true);
                    }
                    onShardDone();
                }

                private void onShardDone() {
                    if (remaining.decrementAndGet() != 0) {
                        return;
                    }
                    finalizeGather(
                        shardHits,
                        failures.get(),
                        selection.preExistingFailureCount(),
                        firstError.get(),
                        sawTopologyTriggerError.get(),
                        mode,
                        k,
                        listener
                    );
                }
            });
        }
    }

    private void finalizeGather(
        RedisHitList[] shardHits,
        int failureCount,
        int preExistingFailureCount,
        @Nullable Exception firstError,
        boolean sawTopologyTriggerError,
        TopologyMode mode,
        int k,
        ActionListener<RedisHitList> listener
    ) {
        RedisHitList gathered = null;
        Exception terminalError = null;
        try {
            if (failureCount > 0 && sawTopologyTriggerError && mode != TopologyMode.STATIC) {
                requestTopologyRefreshWithCooldown();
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
                    terminalError = firstError != null ? firstError : new IOException("All Redis KNN shard requests failed");
                } else {
                    int totalShards = shardHits.length + preExistingFailureCount;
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
            }

            if (terminalError == null) {
                gathered = HitGatherer.gatherTopK(successfulHits, k).withPartialFailureMessage(partialFailureMessage);
            }
        } catch (Exception e) {
            terminalError = e;
        }
        // Complete listener OUTSIDE try/catch so downstream exceptions never cause double completion.
        if (terminalError != null) {
            listener.onFailure(terminalError);
        } else {
            listener.onResponse(gathered);
        }
    }

    private void requestTopologyRefreshWithCooldown() {
        long now = System.nanoTime();
        long prev = lastRefreshRequestNanos.get();
        if (prev == 0L || (now - prev) >= MIN_TOPOLOGY_REFRESH_COOLDOWN_NANOS) {
            if (lastRefreshRequestNanos.compareAndSet(prev, now)) {
                synchronized (discoveryLock) {
                    refreshRequestSeq++;
                    topologyRefreshRequested.set(true);
                }
            }
        }
    }

    static boolean isCoordinatorFailoverError(@Nullable Exception e) {
        if (e == null || e instanceof ClientClosedException) {
            return false;
        }
        return e instanceof PipelineSaturatedException || isTopologyTriggeringError(e);
    }

    static boolean isTopologyTriggeringError(@Nullable Exception e) {
        if (e == null || e instanceof ClientClosedException || e instanceof PipelineSaturatedException) {
            return false;
        }
        if (e instanceof TimeoutException) {
            return true;
        }
        if (e instanceof Resp2Codec.RedisProtocolException) {
            String msg = e.getMessage();
            if (msg == null) {
                return false;
            }
            String normalized = msg;
            String prefix = "Redis returned error: ";
            if (normalized.startsWith(prefix)) {
                normalized = normalized.substring(prefix.length());
            }
            String upper = normalized.trim().toUpperCase(Locale.ROOT);
            return upper.startsWith("MOVED ")
                || upper.startsWith("ASK ")
                || upper.startsWith("CLUSTERDOWN")
                || upper.startsWith("LOADING")
                || upper.startsWith("READONLY")
                || upper.startsWith("TRYAGAIN")
                || upper.startsWith("MASTERDOWN");
        }
        return e instanceof IOException;
    }

    /**
     * Builds a flat, deduplicated coordinator target list honoring {@link RedisReadFrom},
     * avoiding lockstep modulo aliasing with per-shard scatter selection and exposing all
     * eligible cluster nodes (including multi-replica shards) for failover.
     */
    private CoordinatorSelection selectCoordinatorTargets(List<ClusterShard> shards, RedisReadFrom policy, ConnectionRole replicaRole) {
        LinkedHashSet<PoolKey> masters = new LinkedHashSet<>(shards.size());
        LinkedHashSet<PoolKey> replicas = new LinkedHashSet<>();
        for (ClusterShard shard : shards) {
            masters.add(new PoolKey(shard.master(), ConnectionRole.DATA_MASTER));
            for (RedisEndpoint replica : shard.replicas()) {
                replicas.add(new PoolKey(replica, replicaRole));
            }
        }
        return switch (policy) {
            case MASTER -> new CoordinatorSelection(List.copyOf(masters), masters.size(), null);
            case REPLICA_ONLY -> {
                if (replicas.isEmpty()) {
                    yield new CoordinatorSelection(
                        List.of(),
                        0,
                        new IOException("No replica available in Redis Cluster with read_from=replica_only")
                    );
                }
                yield new CoordinatorSelection(List.copyOf(replicas), replicas.size(), null);
            }
            case REPLICA_PREFERRED -> {
                if (replicas.isEmpty()) {
                    yield new CoordinatorSelection(List.copyOf(masters), masters.size(), null);
                }
                List<PoolKey> combined = new ArrayList<>(replicas.size() + masters.size());
                combined.addAll(replicas);
                combined.addAll(masters);
                // Normal round-robin rotates across replicas; failover naturally spills over into masters.
                yield new CoordinatorSelection(List.copyOf(combined), replicas.size(), null);
            }
            case ANY -> {
                List<PoolKey> combined = new ArrayList<>(masters.size() + replicas.size());
                combined.addAll(masters);
                combined.addAll(replicas);
                yield new CoordinatorSelection(List.copyOf(combined), combined.size(), null);
            }
        };
    }

    private TargetSelection selectShardTargets(
        List<ClusterShard> shards,
        RedisReadFrom policy,
        ConnectionRole replicaRole,
        int failedDiscoveryCount,
        @Nullable Exception discoveryError
    ) {
        int ticket = Math.floorMod(roundRobinCounter.getAndIncrement(), Integer.MAX_VALUE);
        List<PoolKey> targets = new ArrayList<>(shards.size());
        int preExistingFailures = failedDiscoveryCount;
        Exception preExistingError = discoveryError;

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
                        preExistingFailures++;
                        if (preExistingError == null) {
                            preExistingError = new IOException(
                                "No replica available for Redis shard mastered by [" + shard.master() + "] with read_from=replica_only"
                            );
                        }
                    }
                }
            }
        }
        return new TargetSelection(targets, preExistingFailures, preExistingError);
    }

    private Set<PoolKey> collectActivePoolKeys(List<ClusterShard> shards, ConnectionRole replicaRole, TopologyMode mode) {
        Set<PoolKey> active = new HashSet<>();
        for (ClusterShard shard : shards) {
            active.add(new PoolKey(shard.master(), ConnectionRole.DATA_MASTER));
            for (RedisEndpoint replica : shard.replicas()) {
                active.add(new PoolKey(replica, replicaRole));
            }
        }
        if (mode == TopologyMode.SENTINEL) {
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
        if (this.topologyMode == TopologyMode.SENTINEL) {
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
            synchronized (discoveryLock) {
                this.topologyGeneration.incrementAndGet();
                this.cachedTopology = null;
            }
            completeDiscoveryWaiters(-1L, null, new ClientClosedException("Redis KNN client is closed"));
            boolean stopped = eventLoop.closeAndAwaitStop();
            synchronized (credentialsLock) {
                AuthCredentials prevData = this.dataCredentials;
                AuthCredentials prevSentinel = this.sentinelCredentials;
                this.dataCredentials = AuthCredentials.NONE;
                this.sentinelCredentials = AuthCredentials.NONE;
                if (stopped) {
                    prevData.clear();
                    prevSentinel.clear();
                }
            }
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
                Arrays.fill(userBytes, (byte) 0);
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
        if (encoded.hasArray()) {
            Arrays.fill(encoded.array(), (byte) 0);
        }
        return bytes;
    }

    private record DiscoveryWaiter(
        long generation,
        TopologyMode mode,
        long deadlineNanos,
        boolean retriedOnLeaderTimeout,
        @Nullable Supplier<ThreadContext.StoredContext> restorableContext,
        ActionListener<TopologySnapshot> listener
    ) {}

    private record TargetSelection(List<PoolKey> targets, int preExistingFailureCount, @Nullable Exception missingReplicaError) {}

    private record CoordinatorSelection(List<PoolKey> targets, int primaryPoolSize, @Nullable Exception missingReplicaError) {}

    private record DiscoveryResult(
        List<ClusterShard> shards,
        int failedDiscoveryCount,
        @Nullable Exception firstError,
        boolean degradedReplicaDiscovery
    ) {}

    private record TopologySnapshot(
        List<ClusterShard> shards,
        long expiresAtNanos,
        long generation,
        TopologyMode mode,
        int failedDiscoveryCount,
        @Nullable Exception discoveryError
    ) {}
}
