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

import org.elasticsearch.common.settings.SecureSetting;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.core.TimeValue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * Node and cluster settings for the Redis KNN plugin (supporting Redis Cluster,
 * Redis Sentinel, static multi-node scatter-gather, and standalone Redis).
 */
public final class RedisKnnSettings {

    public static final int MAX_CONFIGURED_NODES = 256;

    public static final Setting<String> REDIS_HOST = new Setting<>("redis_knn.host", "127.0.0.1", value -> {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("redis_knn.host must not be blank");
        }
        String trimmed = value.trim();
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c <= 0x20 || c == 0x7f || c == '[' || c == ']') {
                throw new IllegalArgumentException(
                    "redis_knn.host must not contain whitespace, control characters, or brackets (use bare IPv6 host without [])"
                );
            }
        }
        return trimmed;
    }, Property.NodeScope, Property.Dynamic);

    public static final Setting<Integer> REDIS_PORT = Setting.intSetting(
        "redis_knn.port",
        6379,
        1,
        65535,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Optional list of {@code host:port} endpoints. In static mode ({@code cluster.enabled=false},
     * {@code sentinel.enabled=false}), requests are scattered across all configured nodes and gathered
     * in the plugin. In cluster mode, these serve as seed nodes for {@code CLUSTER SLOTS} discovery.
     */
    public static final Setting<List<String>> REDIS_NODES = Setting.listSetting("redis_knn.nodes", Collections.emptyList(), spec -> {
        RedisEndpoint.parse(spec);
        return spec.trim();
    }, list -> {
        if (list.size() > MAX_CONFIGURED_NODES) {
            throw new IllegalArgumentException("redis_knn.nodes exceeds maximum size [" + MAX_CONFIGURED_NODES + "]");
        }
    }, Property.NodeScope, Property.Dynamic);

    public static final Setting<SecureString> REDIS_USERNAME = SecureSetting.secureString("redis_knn.username", null);

    public static final Setting<SecureString> REDIS_PASSWORD = SecureSetting.secureString("redis_knn.password", null);

    public static final Setting<TimeValue> REDIS_TIMEOUT = Setting.timeSetting(
        "redis_knn.timeout",
        TimeValue.timeValueMillis(50),
        TimeValue.timeValueMillis(1),
        TimeValue.timeValueSeconds(60),
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * When {@code true} (default), Redis connection, timeout, or protocol errors do not fail the
     * Elasticsearch search request; instead {@code redis_knn} degrades to {@code match_none} so
     * native lexical search executes normally, and RFC 7234 {@code Warning} plus
     * {@code X-Redis-Knn-Degraded: true} / {@code X-Redis-Knn-Degraded-Reason} HTTP response headers
     * are attached to the {@code 200 OK} response.
     * When {@code false}, Redis errors fail the search request unless overridden per query.
     */
    public static final Setting<Boolean> FALLBACK_ON_ERROR = Setting.boolSetting(
        "redis_knn.fallback_on_error",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Default execution placement mode for {@code redis_knn} queries: {@code coordinator} (default,
     * async coordinator rewrite with global scatter-gather and Murmur3 shard partitioning) or
     * {@code shard} (1-hop shard-local execution sending a single targeted {@code FT.SEARCH} per
     * Elasticsearch shard without cross-shard Redis scatter-gather when vectors are aligned with ES
     * shards). Can be overridden per query via {@code execution_mode}.
     */
    public static final Setting<RedisExecutionMode> EXECUTION_MODE = new Setting<>(
        "redis_knn.execution_mode",
        RedisExecutionMode.COORDINATOR.getValue(),
        RedisExecutionMode::fromString,
        Property.NodeScope,
        Property.Dynamic
    );

    public static final Setting<Integer> REDIS_MAX_CONNECTIONS = Setting.intSetting(
        "redis_knn.max_connections",
        16,
        1,
        1024,
        Property.NodeScope
    );

    /**
     * Number of striped persistent multiplexed/auto-pipelined TCP channels per Redis endpoint.
     * Using 2–4 channels per node enables OS {@code writev} auto-pipelining while minimizing
     * head-of-line blocking for variable-latency HNSW {@code FT.SEARCH} queries.
     */
    public static final Setting<Integer> CHANNELS_PER_NODE = Setting.intSetting(
        "redis_knn.channels_per_node",
        2,
        1,
        32,
        Property.NodeScope
    );

    /**
     * Maximum number of pipelined in-flight commands queued per multiplexed TCP channel before
     * backpressure rejects excess requests (triggering graceful degradation to lexical search).
     */
    public static final Setting<Integer> MAX_IN_FLIGHT_PER_CHANNEL = Setting.intSetting(
        "redis_knn.max_in_flight_per_channel",
        128,
        1,
        4096,
        Property.NodeScope
    );

    /**
     * When {@code true}, discovers all shards (masters + replicas) of a Redis Cluster
     * via {@code CLUSTER SLOTS}. Legacy RediSearch 2.x clusters execute parallel plugin-side
     * scatter-gather across every shard; Redis 8+ clusters with built-in cluster search
     * ({@code search} module {@code >= 80000}) are auto-detected via {@code MODULE LIST} and
     * queried round-robin with automatic failover to prevent {@code N^2} query amplification.
     * For maximum throughput with full plugin-side scatter-gather on Redis 8+, run independent
     * standalone shards ({@code cluster-enabled no}) via {@link #REDIS_NODES} or Sentinel
     * auto-discovery ({@link #SENTINEL_ENABLED}).
     */
    public static final Setting<Boolean> CLUSTER_ENABLED = Setting.boolSetting(
        "redis_knn.cluster.enabled",
        false,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * How long discovered Redis Cluster or Sentinel topology is cached before refreshing.
     */
    public static final Setting<TimeValue> CLUSTER_TOPOLOGY_REFRESH_INTERVAL = Setting.timeSetting(
        "redis_knn.cluster.topology_refresh_interval",
        TimeValue.timeValueSeconds(30),
        TimeValue.timeValueMillis(100),
        TimeValue.timeValueHours(24),
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * When {@code true} (default), if a subset of Redis shards fail or time out during scatter-gather,
     * the plugin logs a warning and gathers partial results from the responsive shards rather than discarding all
     * vector hits. When {@code false}, any shard failure triggers graceful fallback to lexical search.
     */
    public static final Setting<Boolean> CLUSTER_ALLOW_PARTIAL_RESULTS = Setting.boolSetting(
        "redis_knn.cluster.allow_partial_results",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Node selection policy per Redis Cluster or Sentinel shard: {@code master} (default),
     * {@code replica_preferred}, {@code any} (master + replicas round-robin), or {@code replica_only}.
     * In Redis Cluster mode, connections to replicas automatically issue {@code READONLY} once upon connect.
     */
    public static final Setting<RedisReadFrom> CLUSTER_READ_FROM = new Setting<>(
        "redis_knn.cluster.read_from",
        RedisReadFrom.MASTER.getValue(),
        RedisReadFrom::fromString,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * When {@code true}, resolves Redis master(s) and healthy replicas via Redis Sentinel.
     * When both {@link #SENTINEL_MASTER} and {@link #SENTINEL_MASTERS} are empty, auto-discovers
     * all monitored shard masters via {@code SENTINEL MASTERS} (and healthy replicas via
     * {@code SENTINEL REPLICAS}) for zero-config plugin-side scatter-gather across standalone
     * HA Redis shards. Mutually exclusive with {@link #CLUSTER_ENABLED}.
     */
    public static final Setting<Boolean> SENTINEL_ENABLED = Setting.boolSetting(
        "redis_knn.sentinel.enabled",
        false,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Single monitored master name for Redis Sentinel (e.g. {@code mymaster}).
     */
    public static final Setting<String> SENTINEL_MASTER = new Setting<>("redis_knn.sentinel.master", "", value -> {
        if (value == null) {
            return "";
        }
        String trimmed = value.trim();
        if (trimmed.isEmpty() == false) {
            validateSentinelMasterName("redis_knn.sentinel.master", trimmed);
        }
        return trimmed;
    }, Property.NodeScope, Property.Dynamic);

    /**
     * Optional list of Sentinel-monitored master names when scattering across multiple independent
     * Sentinel-managed Redis shards. Overrides {@link #SENTINEL_MASTER} if non-empty.
     */
    public static final Setting<List<String>> SENTINEL_MASTERS = Setting.listSetting("redis_knn.sentinel.masters", Collections.emptyList(), name -> {
        String trimmed = name.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("redis_knn.sentinel.masters entries must not be blank");
        }
        validateSentinelMasterName("redis_knn.sentinel.masters", trimmed);
        return trimmed;
    }, list -> {
        if (list.size() > MAX_CONFIGURED_NODES) {
            throw new IllegalArgumentException("redis_knn.sentinel.masters exceeds maximum size [" + MAX_CONFIGURED_NODES + "]");
        }
    }, Property.NodeScope, Property.Dynamic);

    /**
     * List of Redis Sentinel {@code host:port} endpoints (e.g. {@code ["10.0.0.1:26379", "10.0.0.2:26379"]}).
     * If empty, falls back to {@link #REDIS_NODES} or {@link #REDIS_HOST}:{@link #REDIS_PORT}.
     */
    public static final Setting<List<String>> SENTINEL_NODES = Setting.listSetting("redis_knn.sentinel.nodes", Collections.emptyList(), spec -> {
        RedisEndpoint.parse(spec);
        return spec.trim();
    }, list -> {
        if (list.size() > MAX_CONFIGURED_NODES) {
            throw new IllegalArgumentException("redis_knn.sentinel.nodes exceeds maximum size [" + MAX_CONFIGURED_NODES + "]");
        }
    }, Property.NodeScope, Property.Dynamic);

    private static void validateSentinelMasterName(String settingName, String name) {
        if (name.length() > RedisKnnQueryBuilder.MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException(
                settingName + " exceeds max length [" + RedisKnnQueryBuilder.MAX_IDENTIFIER_LENGTH + "]"
            );
        }
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (c <= 0x20 || c == 0x7f) {
                throw new IllegalArgumentException(settingName + " must not contain whitespace or control characters");
            }
        }
    }

    /**
     * Optional ACL username for authenticating to Sentinel nodes (stored in the Elasticsearch keystore).
     */
    public static final Setting<SecureString> SENTINEL_USERNAME = SecureSetting.secureString("redis_knn.sentinel.username", null);

    /**
     * Optional password for authenticating to Sentinel nodes (stored in the Elasticsearch keystore).
     */
    public static final Setting<SecureString> SENTINEL_PASSWORD = SecureSetting.secureString("redis_knn.sentinel.password", null);

    private RedisKnnSettings() {}

    public static List<Setting<?>> getSettings() {
        return List.of(
            REDIS_HOST,
            REDIS_PORT,
            REDIS_NODES,
            REDIS_USERNAME,
            REDIS_PASSWORD,
            REDIS_TIMEOUT,
            FALLBACK_ON_ERROR,
            EXECUTION_MODE,
            REDIS_MAX_CONNECTIONS,
            CHANNELS_PER_NODE,
            MAX_IN_FLIGHT_PER_CHANNEL,
            CLUSTER_ENABLED,
            CLUSTER_TOPOLOGY_REFRESH_INTERVAL,
            CLUSTER_ALLOW_PARTIAL_RESULTS,
            CLUSTER_READ_FROM,
            SENTINEL_ENABLED,
            SENTINEL_MASTER,
            SENTINEL_MASTERS,
            SENTINEL_NODES,
            SENTINEL_USERNAME,
            SENTINEL_PASSWORD
        );
    }

    /**
     * Resolves configured seed/target endpoints from {@link #REDIS_NODES} if non-empty,
     * falling back to {@link #REDIS_HOST} and {@link #REDIS_PORT}.
     */
    public static List<RedisEndpoint> resolveConfiguredEndpoints(List<String> nodes, String host, int port) {
        if (nodes != null && nodes.isEmpty() == false) {
            return RedisEndpoint.parseList(nodes);
        }
        return List.of(new RedisEndpoint(host, port));
    }

    /**
     * Resolves Sentinel endpoints from {@link #SENTINEL_NODES} if non-empty, falling back
     * to {@link #REDIS_NODES} or {@link #REDIS_HOST}:{@link #REDIS_PORT}.
     */
    public static List<RedisEndpoint> resolveSentinelEndpoints(List<String> sentinelNodes, List<String> nodes, String host, int port) {
        if (sentinelNodes != null && sentinelNodes.isEmpty() == false) {
            return RedisEndpoint.parseList(sentinelNodes);
        }
        return resolveConfiguredEndpoints(nodes, host, port);
    }

    /**
     * Resolves monitored Sentinel master names from {@link #SENTINEL_MASTERS} if non-empty,
     * otherwise from {@link #SENTINEL_MASTER}.
     */
    public static List<String> resolveSentinelMasterNames(String singleMaster, List<String> multiMasters) {
        if (multiMasters != null && multiMasters.isEmpty() == false) {
            LinkedHashSet<String> unique = new LinkedHashSet<>(multiMasters.size());
            for (String m : multiMasters) {
                if (m != null && m.isBlank() == false) {
                    unique.add(m.trim());
                }
            }
            return List.copyOf(new ArrayList<>(unique));
        }
        if (singleMaster != null && singleMaster.isBlank() == false) {
            return List.of(singleMaster.trim());
        }
        return List.of();
    }
}
