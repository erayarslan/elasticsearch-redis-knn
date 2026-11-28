/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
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
        this.idField = Objects.requireNonNull(idField, "idField must not be null");
        this.ids = Objects.requireNonNull(ids, "ids must not be null");
        this.scores = Objects.requireNonNull(scores, "scores must not be null");
        if (ids.length != scores.length) {
            throw new IllegalArgumentException("ids and scores length mismatch: " + ids.length + " vs " + scores.length);
        }
        if (start < 0 || end < start || end > ids.length) {
            throw new IllegalArgumentException("invalid slice range [" + start + ", " + end + ") for length " + ids.length);
        }
        if (Float.isFinite(boost) == false || boost < 0.0f) {
            throw new IllegalArgumentException("boost must be finite and non-negative, got [" + boost + "]");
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
        return ids;
    }

    public float[] scores() {
        return scores;
    }

    public float boost() {
        return boost;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float weightBoost) {
        final float effectiveBoost = this.boost * weightBoost;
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
                if (values == null || values.getNumDimensions() != 1 || values.getBytesPerDimension() != Long.BYTES) {
                    return null;
                }
                long segMin = LongPoint.decodeDimension(values.getMinPackedValue(), 0);
                long segMax = LongPoint.decodeDimension(values.getMaxPackedValue(), 0);
                if (hasTargetInRange(ids, start, end, segMin, segMax) == false) {
                    return null;
                }

                SegmentMatchCollector collector = new SegmentMatchCollector(ids, scores, start, end, effectiveBoost);
                values.intersect(collector);
                if (collector.matchCount == 0) {
                    return null;
                }

                int count = sortAndDeduplicateDocMatches(collector.matchDocs, collector.matchScores, collector.matchCount);
                float[] suffixMax = buildSuffixMax(collector.matchScores, count);
                RedisSliceScorer scorer = new RedisSliceScorer(collector.matchDocs, collector.matchScores, suffixMax, count);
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
        private final float effectiveBoost;

        int[] matchDocs;
        float[] matchScores;
        int matchCount;

        SegmentMatchCollector(long[] targetIds, float[] targetScores, int start, int end, float effectiveBoost) {
            this.targetIds = targetIds;
            this.targetScores = targetScores;
            this.start = start;
            this.end = end;
            this.effectiveBoost = effectiveBoost;
            int initialCapacity = Math.min(Math.max(8, end - start), 256);
            this.matchDocs = new int[initialCapacity];
            this.matchScores = new float[initialCapacity];
        }

        @Override
        public void visit(int docID) {
            throw new UnsupportedOperationException("CELL_INSIDE_QUERY is never returned by RedisSliceQuery");
        }

        @Override
        public void visit(int docID, byte[] packedValue) {
            long val = LongPoint.decodeDimension(packedValue, 0);
            int idx = Arrays.binarySearch(targetIds, start, end, val);
            if (idx >= 0) {
                float score = targetScores[idx] * effectiveBoost;
                if (matchCount == matchDocs.length) {
                    int newCap = Math.max(8, matchDocs.length * 2);
                    matchDocs = Arrays.copyOf(matchDocs, newCap);
                    matchScores = Arrays.copyOf(matchScores, newCap);
                }
                matchDocs[matchCount] = docID;
                matchScores[matchCount] = score;
                matchCount++;
            }
        }

        @Override
        public PointValues.Relation compare(byte[] minPackedValue, byte[] maxPackedValue) {
            long min = LongPoint.decodeDimension(minPackedValue, 0);
            long max = LongPoint.decodeDimension(maxPackedValue, 0);
            return hasTargetInRange(targetIds, start, end, min, max)
                ? PointValues.Relation.CELL_CROSSES_QUERY
                : PointValues.Relation.CELL_OUTSIDE_QUERY;
        }
    }

    private static final class RedisSliceScorer extends Scorer {

        private final int[] matchDocs;
        private final float[] matchScores;
        private final float[] suffixMax;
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

        RedisSliceScorer(int[] matchDocs, float[] matchScores, float[] suffixMax, int count) {
            this.matchDocs = matchDocs;
            this.matchScores = matchScores;
            this.suffixMax = suffixMax;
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
        public float getMaxScore(int upTo) {
            if (index >= count) {
                return 0.0f;
            }
            int currentIdx = Math.max(0, index);
            if (matchDocs[currentIdx] > upTo) {
                return 0.0f;
            }
            if (upTo >= matchDocs[count - 1]) {
                return suffixMax[currentIdx];
            }
            float max = 0.0f;
            for (int i = currentIdx; i < count && matchDocs[i] <= upTo; i++) {
                if (matchScores[i] > max) {
                    max = matchScores[i];
                }
            }
            return max;
        }
    }
}
