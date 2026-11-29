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

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.ArrayUtil;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/**
 * Native Lucene {@link Query} that intersects a sorted slice of non-negative {@code long} external
 * document IDs with a segment's BKD tree ({@link PointValues}), pruning cells outside the target ID
 * range via binary search and scoring matched documents with their precomputed Redis KNN similarity
 * scores.
 * <p>
 * {@link Weight#isCacheable(LeafReaderContext)} always returns {@code false} so dynamic per-query
 * Redis hits never pollute Lucene's {@code IndicesQueryCache}.
 */
public final class RedisSliceQuery extends Query {

    private final String idField;
    private final long[] ids;
    private final float[] scores;
    private final int start;
    private final int end;
    private final float boost;

    public RedisSliceQuery(String idField, long[] ids, float[] scores, int start, int end) {
        this(idField, ids, scores, start, end, 1.0f);
    }

    public RedisSliceQuery(String idField, long[] ids, float[] scores, int start, int end, float boost) {
        this(idField, ids, scores, start, end, boost, true);
    }

    /**
     * Zero-copy internal factory for pre-validated, unshared immutable slices produced by
     * {@link RedisScoreQueryBuilder}.
     */
    static RedisSliceQuery createTrusted(String idField, long[] ids, float[] scores, int start, int end, float boost) {
        return new RedisSliceQuery(idField, ids, scores, start, end, boost, false);
    }

    private RedisSliceQuery(
        String idField,
        long[] ids,
        float[] scores,
        int start,
        int end,
        float boost,
        boolean defensiveCopyAndValidate
    ) {
        this.idField = Objects.requireNonNull(idField, "idField must not be null");
        Objects.requireNonNull(ids, "ids must not be null");
        Objects.requireNonNull(scores, "scores must not be null");
        if (ids.length != scores.length) {
            throw new IllegalArgumentException("ids and scores length mismatch: " + ids.length + " vs " + scores.length);
        }
        if (start < 0 || end < start || end > ids.length) {
            throw new IllegalArgumentException("invalid slice range [" + start + ", " + end + ") for length " + ids.length);
        }
        if (Float.isFinite(boost) == false || boost < 0.0f) {
            throw new IllegalArgumentException("boost must be finite and non-negative, got [" + boost + "]");
        }
        if (defensiveCopyAndValidate) {
            long[] clonedIds = ids.clone();
            float[] clonedScores = scores.clone();
            for (int i = start; i < end; i++) {
                if (clonedIds[i] < 0L) {
                    throw new IllegalArgumentException("ids must be non-negative, got [" + clonedIds[i] + "] at index [" + i + "]");
                }
                if (i > start && clonedIds[i] <= clonedIds[i - 1]) {
                    throw new IllegalArgumentException("slice ids must be strictly ascending at index [" + i + "]");
                }
                if (Float.isFinite(clonedScores[i]) == false || clonedScores[i] < 0.0f) {
                    throw new IllegalArgumentException("scores must be finite and non-negative, got [" + clonedScores[i] + "]");
                }
            }
            this.ids = clonedIds;
            this.scores = clonedScores;
        } else {
            this.ids = ids;
            this.scores = scores;
        }
        this.start = start;
        this.end = end;
        this.boost = boost;
    }

    public String idField() {
        return idField;
    }

    public int sliceSize() {
        return end - start;
    }

    public int start() {
        return start;
    }

    public int end() {
        return end;
    }

    public long[] ids() {
        return ids.clone();
    }

    public float[] scores() {
        return scores.clone();
    }

    public float boost() {
        return boost;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float weightBoost) {
        final float effectiveBoost = sanitizeBoost(this.boost, weightBoost);
        return new Weight(this) {
            @Override
            public boolean isCacheable(LeafReaderContext ctx) {
                return false;
            }

            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext ctx) throws IOException {
                if (start == end) {
                    return null;
                }
                PointValues values = ctx.reader().getPointValues(idField);
                if (values == null
                    || values.size() == 0
                    || values.getNumDimensions() != 1
                    || values.getNumIndexDimensions() != 1
                    || values.getBytesPerDimension() != Long.BYTES) {
                    return null;
                }
                byte[] minPacked = values.getMinPackedValue();
                byte[] maxPacked = values.getMaxPackedValue();
                if (minPacked == null || maxPacked == null) {
                    return null;
                }
                long segMin = LongPoint.decodeDimension(minPacked, 0);
                long segMax = LongPoint.decodeDimension(maxPacked, 0);
                if (hasTargetInRange(ids, start, end, segMin, segMax) == false) {
                    return null;
                }

                final boolean needsScores = scoreMode.needsScores();
                SegmentMatchCollector collector = new SegmentMatchCollector(ids, scores, start, end, effectiveBoost, needsScores);
                values.intersect(collector);
                if (collector.matchCount == 0) {
                    return null;
                }

                if (needsScores == false) {
                    int count = sortAndDeduplicateDocsOnly(collector.matchDocs, collector.matchCount);
                    return new DefaultScorerSupplier(new RedisSliceNoScoreScorer(collector.matchDocs, count));
                }

                int count = sortAndDeduplicateDocMatches(collector.matchDocs, collector.matchScores, collector.matchCount);
                float[] suffixMax = buildSuffixMax(collector.matchScores, count);
                float[] blockMax = buildBlockMax(collector.matchScores, count);
                RedisSliceScorer scorer = new RedisSliceScorer(collector.matchDocs, collector.matchScores, suffixMax, blockMax, count);
                return new DefaultScorerSupplier(scorer);
            }

            @Override
            public Explanation explain(LeafReaderContext context, int doc) throws IOException {
                Scorer scorer = scorer(context);
                if (scorer != null && scorer.iterator().advance(doc) == doc) {
                    return Explanation.match(
                        scorer.score(),
                        "redis_slice match on field [" + idField + "] with effective boost [" + effectiveBoost + "]"
                    );
                }
                return Explanation.noMatch("no matching redis_slice hit for doc [" + doc + "] on field [" + idField + "]");
            }
        };
    }

    /**
     * Returns {@code true} iff at least one element of sorted {@code ids[start..end)} lies in {@code [min, max]}.
     */
    static boolean hasTargetInRange(long[] ids, int start, int end, long min, long max) {
        if (start >= end || min > max) {
            return false;
        }
        if (ids[end - 1] < min || ids[start] > max) {
            return false;
        }
        int pos = Arrays.binarySearch(ids, start, end, min);
        if (pos >= 0) {
            return true;
        }
        int insertionPoint = -(pos + 1);
        return insertionPoint < end && ids[insertionPoint] <= max;
    }

    private static int sortAndDeduplicateDocsOnly(int[] docs, int count) {
        if (count <= 1) {
            return count;
        }
        Arrays.sort(docs, 0, count);
        int out = 0;
        int currentDoc = docs[0];
        for (int i = 1; i < count; i++) {
            if (docs[i] != currentDoc) {
                docs[out++] = currentDoc;
                currentDoc = docs[i];
            }
        }
        docs[out++] = currentDoc;
        return out;
    }

    private static int sortAndDeduplicateDocMatches(int[] docs, float[] scores, int count) {
        if (count <= 1) {
            return count;
        }
        sortByDocId(docs, scores, count);
        int out = 0;
        int currentDoc = docs[0];
        float maxScore = scores[0];
        for (int i = 1; i < count; i++) {
            if (docs[i] == currentDoc) {
                if (scores[i] > maxScore) {
                    maxScore = scores[i];
                }
            } else {
                docs[out] = currentDoc;
                scores[out] = maxScore;
                out++;
                currentDoc = docs[i];
                maxScore = scores[i];
            }
        }
        docs[out] = currentDoc;
        scores[out] = maxScore;
        return out + 1;
    }

    private static void sortByDocId(int[] docs, float[] scores, int count) {
        if (count <= 32) {
            for (int i = 1; i < count; i++) {
                int keyDoc = docs[i];
                float keyScore = scores[i];
                int j = i - 1;
                while (j >= 0 && docs[j] > keyDoc) {
                    docs[j + 1] = docs[j];
                    scores[j + 1] = scores[j];
                    j--;
                }
                docs[j + 1] = keyDoc;
                scores[j + 1] = keyScore;
            }
            return;
        }
        for (int i = (count >>> 1) - 1; i >= 0; i--) {
            siftDown(docs, scores, i, count);
        }
        for (int end = count - 1; end > 0; end--) {
            int tmpDoc = docs[0];
            docs[0] = docs[end];
            docs[end] = tmpDoc;
            float tmpScore = scores[0];
            scores[0] = scores[end];
            scores[end] = tmpScore;
            siftDown(docs, scores, 0, end);
        }
    }

    private static void siftDown(int[] docs, float[] scores, int root, int heapSize) {
        int rootDoc = docs[root];
        float rootScore = scores[root];
        int half = heapSize >>> 1;
        while (root < half) {
            int child = (root << 1) + 1;
            int right = child + 1;
            if (right < heapSize && docs[right] > docs[child]) {
                child = right;
            }
            if (rootDoc >= docs[child]) {
                break;
            }
            docs[root] = docs[child];
            scores[root] = scores[child];
            root = child;
        }
        docs[root] = rootDoc;
        scores[root] = rootScore;
    }

    private static final int BLOCK_SHIFT = 6;
    private static final int BLOCK_SIZE = 1 << BLOCK_SHIFT;

    private static float sanitizeBoost(float queryBoost, float weightBoost) {
        if (Float.isFinite(weightBoost) == false || weightBoost <= 0.0f || queryBoost <= 0.0f) {
            return 0.0f;
        }
        float prod = queryBoost * weightBoost;
        if (Float.isFinite(prod)) {
            return prod;
        }
        return Float.MAX_VALUE;
    }

    private static float sanitizeMultipliedScore(float baseScore, float effectiveBoost) {
        if (Float.isFinite(baseScore) == false || baseScore <= 0.0f || effectiveBoost <= 0.0f) {
            return 0.0f;
        }
        float score = baseScore * effectiveBoost;
        if (Float.isFinite(score)) {
            return score > 0.0f ? score : 0.0f;
        }
        return Float.MAX_VALUE;
    }

    private static float[] buildSuffixMax(float[] scores, int count) {
        float[] suffixMax = new float[count];
        float runningMax = 0.0f;
        for (int i = count - 1; i >= 0; i--) {
            if (scores[i] > runningMax) {
                runningMax = scores[i];
            }
            suffixMax[i] = runningMax;
        }
        return suffixMax;
    }

    private static float[] buildBlockMax(float[] scores, int count) {
        int numBlocks = (count + BLOCK_SIZE - 1) >>> BLOCK_SHIFT;
        float[] blockMax = new float[numBlocks];
        for (int b = 0; b < numBlocks; b++) {
            int from = b << BLOCK_SHIFT;
            int to = Math.min(count, from + BLOCK_SIZE);
            float max = 0.0f;
            for (int i = from; i < to; i++) {
                if (scores[i] > max) {
                    max = scores[i];
                }
            }
            blockMax[b] = max;
        }
        return blockMax;
    }

    @Override
    public void visit(QueryVisitor visitor) {
        if (visitor.acceptField(idField)) {
            visitor.visitLeaf(this);
        }
    }

    @Override
    public String toString(String field) {
        StringBuilder sb = new StringBuilder("RedisSliceQuery(");
        sb.append("id_field=").append(idField);
        sb.append(", slice_size=").append(end - start);
        if (boost != 1.0f) {
            sb.append(", boost=").append(boost);
        }
        sb.append(')');
        return sb.toString();
    }

    @Override
    public boolean equals(Object obj) {
        if (sameClassAs(obj) == false) {
            return false;
        }
        RedisSliceQuery other = (RedisSliceQuery) obj;
        return Objects.equals(idField, other.idField)
            && Float.floatToIntBits(boost) == Float.floatToIntBits(other.boost)
            && (end - start) == (other.end - other.start)
            && Arrays.equals(ids, start, end, other.ids, other.start, other.end)
            && Arrays.equals(scores, start, end, other.scores, other.start, other.end);
    }

    @Override
    public int hashCode() {
        int h = classHash();
        h = 31 * h + idField.hashCode();
        h = 31 * h + Float.floatToIntBits(boost);
        for (int i = start; i < end; i++) {
            h = 31 * h + Long.hashCode(ids[i]);
            h = 31 * h + Float.floatToIntBits(scores[i]);
        }
        return h;
    }

    private static final class SegmentMatchCollector implements PointValues.IntersectVisitor {

        private final long[] targetIds;
        private final float[] targetScores;
        private final int start;
        private final int end;
        private final long sliceMinTarget;
        private final long sliceMaxTarget;
        private final float effectiveBoost;
        private final boolean needsScores;

        // Narrowed target bounds cached from the most recent CELL_CROSSES_QUERY compare() call.
        // Always guarded by [leafMin, leafMax] in visit() so out-of-order or direct visit() calls
        // transparently fall back to searching [start, end).
        private long leafMin = Long.MAX_VALUE;
        private long leafMax = Long.MIN_VALUE;
        private int leafLo;
        private int leafHi;
        private long leafSingleTarget = -1L;

        int[] matchDocs;
        float[] matchScores;
        int matchCount;

        SegmentMatchCollector(long[] targetIds, float[] targetScores, int start, int end, float effectiveBoost, boolean needsScores) {
            this.targetIds = targetIds;
            this.targetScores = targetScores;
            this.start = start;
            this.end = end;
            this.sliceMinTarget = targetIds[start];
            this.sliceMaxTarget = targetIds[end - 1];
            this.effectiveBoost = effectiveBoost;
            this.needsScores = needsScores;
            int initialCapacity = Math.min(Math.max(8, end - start), 256);
            this.matchDocs = new int[initialCapacity];
            this.matchScores = needsScores ? new float[initialCapacity] : null;
        }

        @Override
        public void visit(int docID) {
            throw new UnsupportedOperationException("CELL_INSIDE_QUERY is never returned by RedisSliceQuery");
        }

        @Override
        public void visit(int docID, byte[] packedValue) {
            long val = LongPoint.decodeDimension(packedValue, 0);
            int idx = findTargetIndex(val);
            if (idx >= 0) {
                recordMatch(docID, idx);
            }
        }

        @Override
        public void visit(DocIdSetIterator iterator, byte[] packedValue) throws IOException {
            long val = LongPoint.decodeDimension(packedValue, 0);
            int idx = findTargetIndex(val);
            if (idx >= 0) {
                float score = needsScores ? sanitizeMultipliedScore(targetScores[idx], effectiveBoost) : 0.0f;
                int docID;
                while ((docID = iterator.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
                    recordMatchWithScore(docID, score);
                }
            }
        }

        private int findTargetIndex(long val) {
            if (val < sliceMinTarget || val > sliceMaxTarget) {
                return -1;
            }
            if (val >= leafMin && val <= leafMax) {
                if (leafSingleTarget >= 0L) {
                    return val == leafSingleTarget ? leafLo : -1;
                }
                int lo = leafLo;
                int hi = leafHi;
                if (hi - lo <= 8) {
                    for (int i = lo; i < hi; i++) {
                        long tid = targetIds[i];
                        if (val <= tid) {
                            return val == tid ? i : -1;
                        }
                    }
                    return -1;
                }
                return Arrays.binarySearch(targetIds, lo, hi, val);
            }
            return Arrays.binarySearch(targetIds, start, end, val);
        }

        private void recordMatch(int docID, int targetIdx) {
            float score = needsScores ? sanitizeMultipliedScore(targetScores[targetIdx], effectiveBoost) : 0.0f;
            recordMatchWithScore(docID, score);
        }

        private void recordMatchWithScore(int docID, float score) {
            if (matchCount == matchDocs.length) {
                matchDocs = ArrayUtil.grow(matchDocs);
                if (needsScores) {
                    matchScores = ArrayUtil.grow(matchScores);
                }
            }
            matchDocs[matchCount] = docID;
            if (needsScores) {
                matchScores[matchCount] = score;
            }
            matchCount++;
        }

        @Override
        public PointValues.Relation compare(byte[] minPackedValue, byte[] maxPackedValue) {
            long min = LongPoint.decodeDimension(minPackedValue, 0);
            long max = LongPoint.decodeDimension(maxPackedValue, 0);
            if (min > max || sliceMaxTarget < min || sliceMinTarget > max) {
                return PointValues.Relation.CELL_OUTSIDE_QUERY;
            }
            int lo;
            if (sliceMinTarget >= min) {
                lo = start;
            } else {
                int pos = Arrays.binarySearch(targetIds, start, end, min);
                lo = pos >= 0 ? pos : -(pos + 1);
                if (lo >= end || targetIds[lo] > max) {
                    return PointValues.Relation.CELL_OUTSIDE_QUERY;
                }
            }
            int hi;
            if (sliceMaxTarget <= max) {
                hi = end;
            } else if (end - lo <= 8) {
                hi = lo + 1;
                while (hi < end && targetIds[hi] <= max) {
                    hi++;
                }
            } else {
                int pos = Arrays.binarySearch(targetIds, lo + 1, end, max);
                hi = pos >= 0 ? pos + 1 : -(pos + 1);
            }
            leafMin = min;
            leafMax = max;
            leafLo = lo;
            leafHi = hi;
            leafSingleTarget = (hi - lo == 1) ? targetIds[lo] : -1L;
            return PointValues.Relation.CELL_CROSSES_QUERY;
        }
    }

    /**
     * Zero-score-allocation scorer used when {@link ScoreMode#needsScores()} is {@code false}
     * (e.g. {@code bool.filter}, {@code post_filter}, or count-only queries).
     */
    private static final class RedisSliceNoScoreScorer extends Scorer {

        private final int[] matchDocs;
        private final int count;
        private int index = -1;

        private final DocIdSetIterator iterator = new DocIdSetIterator() {
            @Override
            public int docID() {
                if (index < 0) {
                    return -1;
                }
                if (index >= count) {
                    return NO_MORE_DOCS;
                }
                return matchDocs[index];
            }

            @Override
            public int nextDoc() {
                index++;
                return index < count ? matchDocs[index] : NO_MORE_DOCS;
            }

            @Override
            public int advance(int target) {
                if (index >= count) {
                    return NO_MORE_DOCS;
                }
                int lo = Math.max(index + 1, 0);
                int pos = Arrays.binarySearch(matchDocs, lo, count, target);
                index = pos >= 0 ? pos : -(pos + 1);
                return index < count ? matchDocs[index] : NO_MORE_DOCS;
            }

            @Override
            public long cost() {
                return count;
            }
        };

        RedisSliceNoScoreScorer(int[] matchDocs, int count) {
            this.matchDocs = matchDocs;
            this.count = count;
        }

        @Override
        public int docID() {
            return iterator.docID();
        }

        @Override
        public DocIdSetIterator iterator() {
            return iterator;
        }

        @Override
        public float score() {
            return 0.0f;
        }

        @Override
        public float getMaxScore(int upTo) {
            return 0.0f;
        }
    }

    private static final class RedisSliceScorer extends Scorer {

        private final int[] matchDocs;
        private final float[] matchScores;
        private final float[] suffixMax;
        private final float[] blockMax;
        private final int count;
        private int index = -1;
        private int shallowIndex = 0;

        private final DocIdSetIterator iterator = new DocIdSetIterator() {
            @Override
            public int docID() {
                if (index < 0) {
                    return -1;
                }
                if (index >= count) {
                    return NO_MORE_DOCS;
                }
                return matchDocs[index];
            }

            @Override
            public int nextDoc() {
                index++;
                if (index > shallowIndex) {
                    shallowIndex = index;
                }
                return index < count ? matchDocs[index] : NO_MORE_DOCS;
            }

            @Override
            public int advance(int target) {
                if (index >= count) {
                    return NO_MORE_DOCS;
                }
                int lo = Math.max(index + 1, 0);
                int pos = Arrays.binarySearch(matchDocs, lo, count, target);
                index = pos >= 0 ? pos : -(pos + 1);
                if (index > shallowIndex) {
                    shallowIndex = index;
                }
                return index < count ? matchDocs[index] : NO_MORE_DOCS;
            }

            @Override
            public long cost() {
                return count;
            }
        };

        RedisSliceScorer(int[] matchDocs, float[] matchScores, float[] suffixMax, float[] blockMax, int count) {
            this.matchDocs = matchDocs;
            this.matchScores = matchScores;
            this.suffixMax = suffixMax;
            this.blockMax = blockMax;
            this.count = count;
        }

        @Override
        public int docID() {
            return iterator.docID();
        }

        @Override
        public DocIdSetIterator iterator() {
            return iterator;
        }

        @Override
        public float score() {
            return matchScores[index];
        }

        @Override
        public int advanceShallow(int target) {
            if (index >= count) {
                return DocIdSetIterator.NO_MORE_DOCS;
            }
            int lo = Math.max(0, index);
            int pos = Arrays.binarySearch(matchDocs, lo, count, target);
            shallowIndex = pos >= 0 ? pos : -(pos + 1);
            if (shallowIndex >= count) {
                return DocIdSetIterator.NO_MORE_DOCS;
            }
            int blockEndIdx = Math.min(count - 1, ((shallowIndex >>> BLOCK_SHIFT) + 1) * BLOCK_SIZE - 1);
            if (blockEndIdx == count - 1) {
                return DocIdSetIterator.NO_MORE_DOCS;
            }
            return Math.max(target, matchDocs[blockEndIdx]);
        }

        @Override
        public float getMaxScore(int upTo) {
            if (index >= count) {
                return 0.0f;
            }
            int fromIdx = Math.max(Math.max(0, index), shallowIndex);
            if (fromIdx >= count || matchDocs[fromIdx] > upTo) {
                return 0.0f;
            }
            if (upTo >= matchDocs[count - 1]) {
                return suffixMax[fromIdx];
            }
            int pos = Arrays.binarySearch(matchDocs, fromIdx, count, upTo);
            int toIdx = pos >= 0 ? pos : (-(pos + 1)) - 1;
            if (toIdx < fromIdx) {
                return 0.0f;
            }
            int startBlock = fromIdx >>> BLOCK_SHIFT;
            int endBlock = toIdx >>> BLOCK_SHIFT;
            if (startBlock == endBlock) {
                int blockStart = startBlock << BLOCK_SHIFT;
                int blockEnd = Math.min(count - 1, blockStart + BLOCK_SIZE - 1);
                if (fromIdx == blockStart && toIdx == blockEnd) {
                    return blockMax[startBlock];
                }
                float max = 0.0f;
                for (int i = fromIdx; i <= toIdx; i++) {
                    if (matchScores[i] > max) {
                        max = matchScores[i];
                    }
                }
                return max;
            }
            float max = 0.0f;
            int firstBlockEnd = ((startBlock + 1) << BLOCK_SHIFT) - 1;
            if (fromIdx == (startBlock << BLOCK_SHIFT)) {
                max = blockMax[startBlock];
            } else {
                for (int i = fromIdx; i <= firstBlockEnd; i++) {
                    if (matchScores[i] > max) {
                        max = matchScores[i];
                    }
                }
            }
            for (int b = startBlock + 1; b < endBlock; b++) {
                if (blockMax[b] > max) {
                    max = blockMax[b];
                }
            }
            int lastBlockStart = endBlock << BLOCK_SHIFT;
            int lastBlockEnd = Math.min(count - 1, lastBlockStart + BLOCK_SIZE - 1);
            if (toIdx == lastBlockEnd) {
                if (blockMax[endBlock] > max) {
                    max = blockMax[endBlock];
                }
            } else {
                for (int i = lastBlockStart; i <= toIdx; i++) {
                    if (matchScores[i] > max) {
                        max = matchScores[i];
                    }
                }
            }
            return max;
        }
    }
}
