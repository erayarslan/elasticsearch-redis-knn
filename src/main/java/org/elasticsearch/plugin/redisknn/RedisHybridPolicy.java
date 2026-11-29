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
 * RediSearch pre-filtered vector KNN execution strategy ({@code HYBRID_POLICY}) passed inside
 * {@code (<filter>)=>[KNN <k> @<field> $vec HYBRID_POLICY <policy> AS __vec_dist]}.
 */
public enum RedisHybridPolicy implements Writeable {
    /** Ad-hoc brute-force scan over filter matches (optimal for very selective filters). */
    ADHOC_BF("adhoc_bf", "ADHOC_BF"),
    /** Iterative batched HNSW traversal (matches filtered HNSW search at medium selectivity). */
    BATCHES("batches", "BATCHES");

    private final String value;
    private final String redisKeyword;

    RedisHybridPolicy(String value, String redisKeyword) {
        this.value = value;
        this.redisKeyword = redisKeyword;
    }

    public String getValue() {
        return value;
    }

    public String redisKeyword() {
        return redisKeyword;
    }

    public static RedisHybridPolicy fromString(String value) {
        if (value == null) {
            throw new IllegalArgumentException("hybrid_policy must not be null");
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "adhoc_bf" -> ADHOC_BF;
            case "batches" -> BATCHES;
            default -> throw new IllegalArgumentException(
                "invalid hybrid_policy [" + value + "]; supported values are [adhoc_bf, batches]"
            );
        };
    }

    public static RedisHybridPolicy readFrom(StreamInput in) throws IOException {
        return in.readEnum(RedisHybridPolicy.class);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeEnum(this);
    }
}
