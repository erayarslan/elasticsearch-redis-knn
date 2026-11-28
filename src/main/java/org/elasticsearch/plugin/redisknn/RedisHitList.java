/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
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
