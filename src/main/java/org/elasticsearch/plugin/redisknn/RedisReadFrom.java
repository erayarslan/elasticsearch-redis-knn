/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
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
