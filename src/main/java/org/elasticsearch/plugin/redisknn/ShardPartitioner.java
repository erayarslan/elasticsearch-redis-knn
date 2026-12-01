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

import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;

/**
 * Partitions Redis KNN hits on the coordinator node using Elasticsearch's Murmur3
 * shard routing formula so each shard receives contiguous prefix-offset slices.
 * <p>
 * Resolves {@code target_index} in {@link ClusterState} (accepting a concrete index or single-target alias),
 * partitions Redis KNN hits into contiguous shard buckets matching Elasticsearch's {@link IndexRouting},
 * and sorts + deduplicates each slice ascending by non-negative {@code ext_id} (keeping the highest score).
 */
public final class ShardPartitioner {

    private static final int JOIN_CACHE_STRIPES = 16;

    private static final class JoinCacheStripe extends WeakHashMap<MappingMetadata, Boolean> {}

    private static final JoinCacheStripe[] JOIN_FIELD_CACHE = new JoinCacheStripe[JOIN_CACHE_STRIPES];

    static {
        for (int i = 0; i < JOIN_CACHE_STRIPES; i++) {
            JOIN_FIELD_CACHE[i] = new JoinCacheStripe();
        }
    }

    private ShardPartitioner() {}

    /**
     * Computes the exact Elasticsearch primary shard ID ({@code 0..numberOfShards-1}) for {@code docId}
     * using Elasticsearch's Murmur3 {@link IndexRouting} formula. Useful for indexing pipelines aligning
     * Redis shards/indices 1:1 with Elasticsearch shards for {@code execution_mode=shard}.
     */
    public static int computeShardId(IndexMetadata meta, String docId) {
        if (meta == null) {
            throw new IllegalArgumentException("IndexMetadata must not be null");
        }
        if (docId == null || docId.isEmpty()) {
            throw new IllegalArgumentException("docId must not be null or empty");
        }
        return IndexRouting.fromIndexMetadata(meta).getShard(docId, null);
    }

    /**
     * Result of partitioning (or globally sorting) a {@link RedisHitList}.
     */
    public record PartitionedHits(@Nullable String indexUuid, @Nullable int[] shardOffsets, long[] ids, float[] scores) {
        public static final PartitionedHits EMPTY = new PartitionedHits(null, null, new long[0], new float[0]);

        public boolean isEmpty() {
            return ids.length == 0;
        }

        public boolean isPartitioned() {
            return shardOffsets != null && indexUuid != null;
        }
    }

    /**
     * Resolves {@code targetIndex} in {@code clusterState} to a single partitionable {@link IndexMetadata},
     * or returns {@code null} if partitioning must be skipped.
     */
    @Nullable
    public static IndexMetadata resolvePartitionableIndex(@Nullable ClusterState clusterState, @Nullable String targetIndex) {
        if (clusterState == null || targetIndex == null || targetIndex.isBlank()) {
            return null;
        }
        ProjectMetadata projectMetadata = clusterState.metadata().getProject(ProjectId.DEFAULT);
        if (projectMetadata == null) {
            return null;
        }
        IndexAbstraction abstraction = projectMetadata.getIndicesLookup().get(targetIndex);
        if (abstraction == null) {
            return null;
        }
        IndexAbstraction.Type type = abstraction.getType();
        if (type != IndexAbstraction.Type.CONCRETE_INDEX && type != IndexAbstraction.Type.ALIAS) {
            return null;
        }
        if (abstraction.isDataStreamRelated()
            || abstraction.getParentDataStream() != null
            || abstraction.isFailureIndexOfDataStream()) {
            return null;
        }
        List<Index> concreteIndices = abstraction.getIndices();
        if (concreteIndices.size() != 1) {
            return null;
        }
        IndexMetadata meta = projectMetadata.index(concreteIndices.get(0));
        if (isPartitionable(meta) == false) {
            return null;
        }
        if (type == IndexAbstraction.Type.ALIAS) {
            AliasMetadata aliasMeta = meta.getAliases().get(targetIndex);
            if (aliasMeta == null || aliasMeta.indexRouting() != null || aliasMeta.searchRouting() != null) {
                return null;
            }
        }
        return meta;
    }

    /**
     * Returns {@code true} iff documents in {@code meta} use {@link IndexMode#STANDARD} and are
     * routed solely by {@code _id} without routing partitioning, custom routing paths, required
     * routing, parent-child {@code join} fields, alias index routing, or active resharding.
     */
    public static boolean isPartitionable(@Nullable IndexMetadata meta) {
        if (meta == null) {
            return false;
        }
        if (meta.getNumberOfShards() <= 0 || meta.getNumberOfShards() > RedisScoreQueryBuilder.MAX_SHARDS) {
            return false;
        }
        if (meta.isRoutingPartitionedIndex()) {
            return false;
        }
        if (meta.getRoutingPaths().isEmpty() == false) {
            return false;
        }
        if (meta.getReshardingMetadata() != null) {
            return false;
        }
        IndexMode indexMode = meta.getIndexMode();
        if (indexMode != null && indexMode != IndexMode.STANDARD) {
            return false;
        }
        MappingMetadata mapping = meta.mapping();
        if (mapping != null) {
            if (mapping.routingRequired()) {
                return false;
            }
            if (hasJoinFieldCached(mapping)) {
                return false;
            }
        }
        for (AliasMetadata alias : meta.getAliases().values()) {
            if (alias.indexRouting() != null) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasJoinFieldCached(MappingMetadata mapping) {
        JoinCacheStripe stripe = JOIN_FIELD_CACHE[System.identityHashCode(mapping) & (JOIN_CACHE_STRIPES - 1)];
        synchronized (stripe) {
            Boolean cached = stripe.get(mapping);
            if (cached != null) {
                return cached;
            }
        }
        boolean computed = hasJoinField(mapping.sourceAsMap());
        synchronized (stripe) {
            stripe.put(mapping, computed);
        }
        return computed;
    }

    private static boolean hasJoinField(@Nullable Map<String, Object> mappingMap) {
        if (mappingMap == null || mappingMap.isEmpty()) {
            return false;
        }
        Object propsObj = mappingMap.get("properties");
        if (propsObj instanceof Map<?, ?> props) {
            return containsJoinProperty(props, 0);
        }
        return false;
    }

    private static boolean containsJoinProperty(Map<?, ?> properties, int depth) {
        if (depth > 32) {
            return true;
        }
        for (Object value : properties.values()) {
            if (value instanceof Map<?, ?> fieldDef) {
                Object typeObj = fieldDef.get("type");
                if ("join".equals(typeObj)) {
                    return true;
                }
                Object nestedProps = fieldDef.get("properties");
                if (nestedProps instanceof Map<?, ?> nested && containsJoinProperty(nested, depth + 1)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Partitions {@code hits} using {@code targetIndex} in {@code clusterState}, or falls back to
     * a globally sorted unpartitioned layout if {@code targetIndex} cannot be partitioned.
     */
    public static PartitionedHits partition(RedisHitList hits, @Nullable ClusterState clusterState, @Nullable String targetIndex) {
        if (hits == null || hits.isEmpty()) {
            return PartitionedHits.EMPTY;
        }
        IndexMetadata meta = resolvePartitionableIndex(clusterState, targetIndex);
        if (meta == null) {
            return sortAndDeduplicate(hits.ids(), hits.scores(), hits.size());
        }
        return partitionVerified(hits, meta);
    }

    /**
     * Partitions {@code hits} according to {@code meta} (when non-null and partitionable),
     * or returns a globally sorted unpartitioned {@link PartitionedHits}.
     */
    public static PartitionedHits partition(RedisHitList hits, @Nullable IndexMetadata meta) {
        if (hits == null || hits.isEmpty()) {
            return PartitionedHits.EMPTY;
        }
        if (isPartitionable(meta) == false) {
            return sortAndDeduplicate(hits.ids(), hits.scores(), hits.size());
        }
        return partitionVerified(hits, meta);
    }

    private static PartitionedHits partitionVerified(RedisHitList hits, IndexMetadata meta) {
        final int count = hits.size();
        final long[] rawIds = hits.ids();
        final float[] rawScores = hits.scores();

        final int numShards = meta.getNumberOfShards();
        final IndexRouting indexRouting = IndexRouting.fromIndexMetadata(meta);

        final int[] hitShards = new int[count];
        final int[] shardCounts = new int[numShards];
        for (int i = 0; i < count; i++) {
            long extId = rawIds[i];
            if (extId < 0L) {
                throw new IllegalArgumentException("ext_id must be non-negative, got [" + extId + "]");
            }
            int shard = indexRouting.getShard(Long.toString(extId), null);
            hitShards[i] = shard;
            shardCounts[shard]++;
        }

        final int[] rawOffsets = new int[numShards + 1];
        final int[] writeCursor = new int[numShards];
        for (int s = 0; s < numShards; s++) {
            rawOffsets[s + 1] = rawOffsets[s] + shardCounts[s];
            writeCursor[s] = rawOffsets[s];
        }

        final long[] bucketIds = new long[count];
        final float[] bucketScores = new float[count];
        for (int i = 0; i < count; i++) {
            int pos = writeCursor[hitShards[i]]++;
            bucketIds[pos] = rawIds[i];
            bucketScores[pos] = rawScores[i];
        }

        // Sort each shard slice ascending by ext_id and deduplicate in-place keeping the highest score.
        final int[] finalOffsets = new int[numShards + 1];
        int outPos = 0;
        for (int s = 0; s < numShards; s++) {
            finalOffsets[s] = outPos;
            int sliceStart = rawOffsets[s];
            int sliceEnd = rawOffsets[s + 1];
            if (sliceStart < sliceEnd) {
                sortRangeById(bucketIds, bucketScores, sliceStart, sliceEnd);
                outPos = compactDeduplicated(bucketIds, bucketScores, sliceStart, sliceEnd, outPos);
            }
        }
        finalOffsets[numShards] = outPos;

        long[] finalIds = outPos == count ? bucketIds : Arrays.copyOf(bucketIds, outPos);
        float[] finalScores = outPos == count ? bucketScores : Arrays.copyOf(bucketScores, outPos);
        return new PartitionedHits(meta.getIndexUUID(), finalOffsets, finalIds, finalScores);
    }

    /**
     * Builds a globally sorted, deduplicated copy of {@code (ids, scores)} keeping the highest score
     * for any duplicate {@code ext_id}. Used both for unpartitioned queries and for the UUID-mismatch
     * safety fallback in {@link RedisScoreQueryBuilder}.
     */
    public static PartitionedHits sortAndDeduplicate(long[] ids, float[] scores) {
        return sortAndDeduplicate(ids, scores, ids.length);
    }

    public static PartitionedHits sortAndDeduplicate(long[] ids, float[] scores, int count) {
        if (count == 0) {
            return PartitionedHits.EMPTY;
        }
        for (int i = 0; i < count; i++) {
            if (ids[i] < 0L) {
                throw new IllegalArgumentException("ext_id must be non-negative, got [" + ids[i] + "]");
            }
        }
        long[] copyIds = Arrays.copyOf(ids, count);
        float[] copyScores = Arrays.copyOf(scores, count);
        sortRangeById(copyIds, copyScores, 0, count);
        int dedupCount = compactDeduplicated(copyIds, copyScores, 0, count, 0);
        if (dedupCount < count) {
            copyIds = Arrays.copyOf(copyIds, dedupCount);
            copyScores = Arrays.copyOf(copyScores, dedupCount);
        }
        return new PartitionedHits(null, null, copyIds, copyScores);
    }

    /**
     * Compacts a sorted range {@code [sliceStart, sliceEnd)} into {@code [outPos, ...)},
     * deduplicating equal IDs by retaining the maximum score.
     */
    private static int compactDeduplicated(long[] ids, float[] scores, int sliceStart, int sliceEnd, int outPos) {
        long currentId = ids[sliceStart];
        float maxScore = sanitizeFiniteNonNegative(scores[sliceStart]);
        for (int i = sliceStart + 1; i < sliceEnd; i++) {
            float candidateScore = sanitizeFiniteNonNegative(scores[i]);
            if (ids[i] == currentId) {
                if (candidateScore > maxScore) {
                    maxScore = candidateScore;
                }
            } else {
                ids[outPos] = currentId;
                scores[outPos] = maxScore;
                outPos++;
                currentId = ids[i];
                maxScore = candidateScore;
            }
        }
        ids[outPos] = currentId;
        scores[outPos] = maxScore;
        return outPos + 1;
    }

    private static float sanitizeFiniteNonNegative(float score) {
        return Float.isFinite(score) && score > 0.0f ? score : 0.0f;
    }

    /**
     * In-place heapsort/insertion-sort of parallel {@code (ids, scores)} arrays on {@code [from, to)}
     * ascending by {@code ids}. Guaranteed O(n log n) worst-case with zero allocations.
     */
    static void sortRangeById(long[] ids, float[] scores, int from, int to) {
        int len = to - from;
        if (len <= 1) {
            return;
        }
        if (len <= 32) {
            insertionSort(ids, scores, from, to);
            return;
        }
        // Build max-heap over [0, len) mapped to [from, to)
        for (int i = (len >>> 1) - 1; i >= 0; i--) {
            siftDown(ids, scores, from, i, len);
        }
        for (int end = len - 1; end > 0; end--) {
            swap(ids, scores, from, from + end);
            siftDown(ids, scores, from, 0, end);
        }
    }

    private static void insertionSort(long[] ids, float[] scores, int from, int to) {
        for (int i = from + 1; i < to; i++) {
            long keyId = ids[i];
            float keyScore = scores[i];
            int j = i - 1;
            while (j >= from && ids[j] > keyId) {
                ids[j + 1] = ids[j];
                scores[j + 1] = scores[j];
                j--;
            }
            ids[j + 1] = keyId;
            scores[j + 1] = keyScore;
        }
    }

    private static void siftDown(long[] ids, float[] scores, int offset, int root, int heapSize) {
        long rootId = ids[offset + root];
        float rootScore = scores[offset + root];
        int half = heapSize >>> 1;
        while (root < half) {
            int child = (root << 1) + 1;
            int right = child + 1;
            if (right < heapSize && ids[offset + right] > ids[offset + child]) {
                child = right;
            }
            if (rootId >= ids[offset + child]) {
                break;
            }
            ids[offset + root] = ids[offset + child];
            scores[offset + root] = scores[offset + child];
            root = child;
        }
        ids[offset + root] = rootId;
        scores[offset + root] = rootScore;
    }

    private static void swap(long[] ids, float[] scores, int a, int b) {
        long tmpId = ids[a];
        ids[a] = ids[b];
        ids[b] = tmpId;
        float tmpScore = scores[a];
        scores[a] = scores[b];
        scores[b] = tmpScore;
    }
}
