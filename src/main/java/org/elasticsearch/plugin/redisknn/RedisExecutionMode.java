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

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;

import java.io.IOException;
import java.util.Locale;

/**
 * Execution placement mode for {@code redis_knn} queries:
 * <ul>
 *   <li>{@link #COORDINATOR} (default): executes once asynchronously on the Elasticsearch coordinator
 *       node during query rewrite, scatters across Redis shards (or dispatches 1x round-robin on
 *       Redis 8+ Cluster), gathers the global top-{@code k}, and Murmur3-partitions results into
 *       {@link RedisScoreQueryBuilder} with zero Redis I/O on data nodes.</li>
 *   <li>{@link #SHARD}: skips coordinator Redis I/O and executes shard-locally inside
 *       {@code doToQuery(SearchExecutionContext)} on each Elasticsearch data shard, sending a single
 *       targeted {@code FT.SEARCH} for that shard (no cross-shard Redis scatter-gather) when Redis
 *       vectors are aligned 1:1 with Elasticsearch shards via node/Sentinel mapping or
 *       {@code {shard_id}} index templates.</li>
 * </ul>
 */
public enum RedisExecutionMode implements Writeable {
    COORDINATOR("coordinator"),
    SHARD("shard");

    private final String value;

    RedisExecutionMode(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static RedisExecutionMode fromString(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("execution_mode must not be blank (supported: coordinator, shard)");
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        for (RedisExecutionMode mode : values()) {
            if (mode.value.equals(normalized)) {
                return mode;
            }
        }
        throw new IllegalArgumentException("Unsupported execution_mode [" + value + "] (supported: coordinator, shard)");
    }

    public static RedisExecutionMode readFrom(StreamInput in) throws IOException {
        byte ordinal = in.readByte();
        RedisExecutionMode[] values = values();
        if (ordinal < 0 || ordinal >= values.length) {
            throw new IllegalArgumentException("Invalid RedisExecutionMode ordinal [" + ordinal + "]");
        }
        return values[ordinal];
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeByte((byte) ordinal());
    }
}
