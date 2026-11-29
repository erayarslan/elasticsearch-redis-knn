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
 * Node selection strategy for scattering {@code FT.SEARCH} queries across shards of an
 * open-source Redis Cluster.
 */
public enum RedisReadFrom {
    /** Always query each shard's primary (master) node. */
    MASTER("master"),
    /** Prefer each shard's replica nodes (round-robin); fall back to the shard's master if no replica exists. */
    REPLICA_PREFERRED("replica_preferred"),
    /** Load-balance across each shard's master and replica nodes (round-robin). */
    ANY("any"),
    /** Only query replica nodes (round-robin); fails a shard if it has no replica. */
    REPLICA_ONLY("replica_only");

    private final String value;

    RedisReadFrom(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static RedisReadFrom fromString(String value) {
        if (value == null) {
            throw new IllegalArgumentException("redis_knn.cluster.read_from must not be null");
        }
        return switch (value.toLowerCase(Locale.ROOT)) {
            case "master" -> MASTER;
            case "replica_preferred" -> REPLICA_PREFERRED;
            case "any" -> ANY;
            case "replica_only" -> REPLICA_ONLY;
            default -> throw new IllegalArgumentException(
                "invalid redis_knn.cluster.read_from [" + value + "]; supported values are [master, replica_preferred, any, replica_only]"
            );
        };
    }
}
