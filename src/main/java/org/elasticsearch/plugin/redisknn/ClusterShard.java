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
