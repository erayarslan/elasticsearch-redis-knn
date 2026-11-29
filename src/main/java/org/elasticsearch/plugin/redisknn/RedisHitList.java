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

import org.elasticsearch.core.Nullable;

/**
 * Primitive container holding raw {@code (ext_id, similarity_score)} pairs returned by Redis,
 * along with an optional diagnostic message when partial shard degradation occurred.
 */
public final class RedisHitList {

    public static final RedisHitList EMPTY = new RedisHitList(new long[0], new float[0], 0, null);

    private final long[] ids;
    private final float[] scores;
    private final int size;
    @Nullable
    private final String partialFailureMessage;

    public RedisHitList(long[] ids, float[] scores, int size) {
        this(ids, scores, size, null);
    }

    public RedisHitList(long[] ids, float[] scores, int size, @Nullable String partialFailureMessage) {
        if (size < 0 || size > ids.length || size > scores.length) {
            throw new IllegalArgumentException("invalid hit list size [" + size + "]");
        }
        this.ids = ids;
        this.scores = scores;
        this.size = size;
        this.partialFailureMessage = partialFailureMessage;
    }

    public RedisHitList withPartialFailureMessage(@Nullable String message) {
        if (message == null) {
            return this;
        }
        return new RedisHitList(ids, scores, size, message);
    }

    public long[] ids() {
        return ids;
    }

    public float[] scores() {
        return scores;
    }

    public int size() {
        return size;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    @Nullable
    public String partialFailureMessage() {
        return partialFailureMessage;
    }
}
