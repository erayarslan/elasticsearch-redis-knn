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

import java.util.Arrays;
import java.util.List;

/**
 * Gathers local top-k {@link RedisHitList} results from multiple open-source Redis Cluster
 * master shards into a single globally deduplicated top-k {@link RedisHitList}.
 * <p>
 * Duplicate {@code ext_id} entries across masters are merged by keeping the highest similarity
 * score. When the number of unique candidates exceeds {@code k}, the exact global top-{@code k}
 * highest-scoring hits are selected (breaking score ties deterministically by lowest {@code ext_id}).
 */
public final class HitGatherer {

    private HitGatherer() {}

    /**
     * Gathers hits from one or more Redis master shards and retains at most the global top {@code k}.
     */
    public static RedisHitList gatherTopK(List<RedisHitList> shardHits, int k) {
        if (k < 1) {
            throw new IllegalArgumentException("k must be >= 1, got [" + k + "]");
        }
        if (shardHits == null || shardHits.isEmpty()) {
            return RedisHitList.EMPTY;
        }

        int totalCount = 0;
        int nonEmptyLists = 0;
        RedisHitList singleNonEmpty = null;
        for (RedisHitList list : shardHits) {
            if (list != null && list.isEmpty() == false) {
                totalCount = Math.addExact(totalCount, list.size());
                nonEmptyLists++;
                singleNonEmpty = list;
            }
        }
        if (totalCount == 0) {
            return RedisHitList.EMPTY;
        }

        // Single responsive shard: still deduplicate by ext_id keeping max score to satisfy contract
        if (nonEmptyLists == 1 && singleNonEmpty.size() <= k) {
            ShardPartitioner.PartitionedHits deduped = ShardPartitioner.sortAndDeduplicate(
                singleNonEmpty.ids(),
                singleNonEmpty.scores(),
                singleNonEmpty.size()
            );
            return new RedisHitList(deduped.ids(), deduped.scores(), deduped.ids().length);
        }

        // Concatenate all hits into primitive arrays
        long[] mergedIds = new long[totalCount];
        float[] mergedScores = new float[totalCount];
        int offset = 0;
        for (RedisHitList list : shardHits) {
            if (list != null && list.isEmpty() == false) {
                int len = list.size();
                System.arraycopy(list.ids(), 0, mergedIds, offset, len);
                System.arraycopy(list.scores(), 0, mergedScores, offset, len);
                offset += len;
            }
        }

        // Deduplicate by ext_id keeping the highest score so duplicate IDs never consume multiple top-k slots
        ShardPartitioner.PartitionedHits deduped = ShardPartitioner.sortAndDeduplicate(mergedIds, mergedScores, totalCount);
        long[] uniqueIds = deduped.ids();
        float[] uniqueScores = deduped.scores();
        int uniqueCount = uniqueIds.length;
        if (uniqueCount <= k) {
            return new RedisHitList(uniqueIds, uniqueScores, uniqueCount);
        }

        // Maintain a primitive min-heap of size k ordered by (lowest score first; tie-break by highest id first)
        // so the weakest candidate sits at root index 0 and is replaced whenever a better candidate arrives.
        long[] heapIds = new long[k];
        float[] heapScores = new float[k];
        for (int i = 0; i < k; i++) {
            heapIds[i] = uniqueIds[i];
            heapScores[i] = uniqueScores[i];
        }
        for (int i = (k >>> 1) - 1; i >= 0; i--) {
            siftDownMinHeap(heapIds, heapScores, i, k);
        }
        for (int i = k; i < uniqueCount; i++) {
            long candId = uniqueIds[i];
            float candScore = uniqueScores[i];
            if (isBetter(candScore, candId, heapScores[0], heapIds[0])) {
                heapIds[0] = candId;
                heapScores[0] = candScore;
                siftDownMinHeap(heapIds, heapScores, 0, k);
            }
        }

        return new RedisHitList(heapIds, heapScores, k);
    }

    /**
     * Returns {@code true} iff candidate {@code (scoreA, idA)} ranks strictly better than {@code (scoreB, idB)}:
     * higher score wins; exact score ties break by smaller {@code ext_id}.
     */
    private static boolean isBetter(float scoreA, long idA, float scoreB, long idB) {
        float sa = Float.isFinite(scoreA) && scoreA > 0.0f ? scoreA : 0.0f;
        float sb = Float.isFinite(scoreB) && scoreB > 0.0f ? scoreB : 0.0f;
        int cmp = Float.compare(sa, sb);
        if (cmp != 0) {
            return cmp > 0;
        }
        return idA < idB;
    }

    private static void siftDownMinHeap(long[] ids, float[] scores, int root, int heapSize) {
        long rootId = ids[root];
        float rootScore = scores[root];
        int half = heapSize >>> 1;
        while (root < half) {
            int child = (root << 1) + 1;
            int right = child + 1;
            // Pick the WORSE of the two children to bubble toward the root of the min-heap
            if (right < heapSize && isBetter(scores[child], ids[child], scores[right], ids[right])) {
                child = right;
            }
            if (isBetter(scores[child], ids[child], rootScore, rootId)) {
                break;
            }
            ids[root] = ids[child];
            scores[root] = scores[child];
            root = child;
        }
        ids[root] = rootId;
        scores[root] = rootScore;
    }

    /**
     * Convenience helper returning a copy sorted descending by score (for diagnostics/tests).
     */
    static RedisHitList sortByScoreDesc(RedisHitList hits) {
        int n = hits.size();
        if (n <= 1) {
            return hits;
        }
        Integer[] order = new Integer[n];
        for (int i = 0; i < n; i++) {
            order[i] = i;
        }
        long[] ids = hits.ids();
        float[] scores = hits.scores();
        Arrays.sort(order, (a, b) -> {
            int cmp = Float.compare(scores[b], scores[a]);
            return cmp != 0 ? cmp : Long.compare(ids[a], ids[b]);
        });
        long[] sortedIds = new long[n];
        float[] sortedScores = new float[n];
        for (int i = 0; i < n; i++) {
            sortedIds[i] = ids[order[i]];
            sortedScores[i] = scores[order[i]];
        }
        return new RedisHitList(sortedIds, sortedScores, n);
    }
}
