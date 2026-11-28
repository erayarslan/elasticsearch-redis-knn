/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.plugin.redisknn;

import java.util.List;
import java.util.Objects;

/**
 * Represents one open-source Redis Cluster shard (hash-slot owner): one primary {@code master}
 * endpoint and zero or more {@code replicas}.
 */
public record ClusterShard(RedisEndpoint master, List<RedisEndpoint> replicas) {

    public ClusterShard {
        Objects.requireNonNull(master, "master endpoint must not be null");
        replicas = replicas == null ? List.of() : List.copyOf(replicas);
    }
}
