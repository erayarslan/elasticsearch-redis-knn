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

import java.util.Locale;

/**
 * Execution strategy for {@code FT.SEARCH} queries against a multi-node Redis Cluster
 * (or static multi-node Redis endpoints).
 */
public enum RedisClusterSearchMode {
    /**
     * Client-side parallel scatter-gather: send {@code FT.SEARCH} to every discovered shard
     * in parallel and merge the global top-k in the plugin via {@link HitGatherer}.
     * Required for legacy RediSearch 2.x clusters without built-in cluster-wide search,
     * or independent unclustered shards.
     */
    SCATTER("scatter"),

    /**
     * Native Redis Cluster search coordination (Redis 8+ Search / Redis Enterprise):
     * send a single {@code FT.SEARCH} per query, round-robin across all healthy discovered
     * cluster nodes (honoring {@link RedisReadFrom}), letting Redis coordinate cluster-wide
     * vector search internally without {@code N^2} query amplification, with automatic
     * failover to another cluster node on transient transport or topology errors.
     */
    COORDINATOR("coordinator");

    private final String value;

    RedisClusterSearchMode(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static RedisClusterSearchMode fromString(String value) {
        if (value == null) {
            throw new IllegalArgumentException("redis_knn.cluster.search_mode must not be null");
        }
        return switch (value.toLowerCase(Locale.ROOT)) {
            case "scatter" -> SCATTER;
            case "coordinator" -> COORDINATOR;
            default -> throw new IllegalArgumentException(
                "invalid redis_knn.cluster.search_mode [" + value + "]; supported values are [scatter, coordinator]"
            );
        };
    }
}
