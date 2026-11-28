/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.plugin.redisknn;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class RedisSliceQueryTests extends ESTestCase {

    public void testBkdIntersectionScoringBoostAndNotCacheable() throws Exception {
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                // Segment 1: ext_id 0..49
                for (long extId = 0; extId < 50; extId++) {
                    Document doc = new Document();
                    doc.add(new LongPoint("ext_id", extId));
                    doc.add(new StoredField("ext_id_stored", extId));
                    writer.addDocument(doc);
                }
                writer.commit();
                // Segment 2: ext_id 100..149
                for (long extId = 100; extId < 150; extId++) {
                    Document doc = new Document();
                    doc.add(new LongPoint("ext_id", extId));
                    doc.add(new StoredField("ext_id_stored", extId));
                    writer.addDocument(doc);
                }
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                // Backing arrays hold extra elements outside slice [1, 4) to prove slicing is strict
                long[] ids = new long[] { 1L, 10L, 42L, 125L, 999L };
                float[] scores = new float[] { 9.9f, 0.35f, 0.95f, 0.70f, 8.8f };

                RedisSliceQuery query = new RedisSliceQuery("ext_id", ids, scores, 1, 4, 1.0f);
                Weight weight = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE, 1.0f);

                // Must never be cacheable in IndicesQueryCache
                for (LeafReaderContext leaf : reader.leaves()) {
                    assertFalse("RedisSliceQuery must never be cacheable", weight.isCacheable(leaf));
                }

                TopDocs topDocs = searcher.search(query, 10);
                assertThat(topDocs.totalHits.value(), equalTo(3L));

                // Ordered descending by score: 42 (0.95), 125 (0.70), 10 (0.35)
                assertThat(
                    reader.storedFields().document(topDocs.scoreDocs[0].doc).getField("ext_id_stored").numericValue().longValue(),
                    equalTo(42L)
                );
                assertThat((double) topDocs.scoreDocs[0].score, closeTo(0.95, 1e-6));

                assertThat(
                    reader.storedFields().document(topDocs.scoreDocs[1].doc).getField("ext_id_stored").numericValue().longValue(),
                    equalTo(125L)
                );
                assertThat((double) topDocs.scoreDocs[1].score, closeTo(0.70, 1e-6));

                assertThat(
                    reader.storedFields().document(topDocs.scoreDocs[2].doc).getField("ext_id_stored").numericValue().longValue(),
                    equalTo(10L)
                );
                assertThat((double) topDocs.scoreDocs[2].score, closeTo(0.35, 1e-6));

                // Verify BoostQuery multiplies scores cleanly
                TopDocs boosted = searcher.search(new BoostQuery(query, 2.0f), 10);
                assertThat((double) boosted.scoreDocs[0].score, closeTo(1.90, 1e-6));
                assertThat((double) boosted.scoreDocs[1].score, closeTo(1.40, 1e-6));
                assertThat((double) boosted.scoreDocs[2].score, closeTo(0.70, 1e-6));

                // Verify direct query boost
                RedisSliceQuery directBoost = new RedisSliceQuery("ext_id", ids, scores, 1, 4, 2.5f);
                TopDocs directBoostDocs = searcher.search(directBoost, 10);
                assertThat((double) directBoostDocs.scoreDocs[0].score, closeTo(0.95 * 2.5, 1e-5));

                // Verify explain for matching and non-matching docs
                Explanation matchExpl = searcher.explain(query, topDocs.scoreDocs[0].doc);
                assertTrue(matchExpl.isMatch());
                assertThat((double) matchExpl.getValue().floatValue(), closeTo(0.95, 1e-6));

                int nonMatchDoc = findDocByExtId(reader, 2L);
                Explanation noMatchExpl = searcher.explain(query, nonMatchDoc);
                assertFalse(noMatchExpl.isMatch());
            }
        }
    }

    public void testBkdCellPruningAndScorerAdvanceAndMaxScore() throws Exception {
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                // Insert 2000 docs so BKD tree has multiple leaf blocks (> 512 points per block)
                for (long extId = 0; extId < 2000; extId++) {
                    Document doc = new Document();
                    doc.add(new LongPoint("ext_id", extId));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                LeafReader rawLeaf = reader.leaves().get(0).reader();
                AtomicInteger visitedLeafBlocks = new AtomicInteger();

                LeafReader countingLeaf = new FilterLeafReader(rawLeaf) {
                    @Override
                    public PointValues getPointValues(String field) throws IOException {
                        PointValues delegate = super.getPointValues(field);
                        if (delegate == null) {
                            return null;
                        }
                        return new PointValues() {
                            @Override
                            public PointTree getPointTree() throws IOException {
                                PointTree delegateTree = delegate.getPointTree();
                                return new PointTree() {
                                    @Override
                                    public PointTree clone() {
                                        return delegateTree.clone();
                                    }

                                    @Override
                                    public boolean moveToChild() throws IOException {
                                        return delegateTree.moveToChild();
                                    }

                                    @Override
                                    public boolean moveToSibling() throws IOException {
                                        return delegateTree.moveToSibling();
                                    }

                                    @Override
                                    public boolean moveToParent() throws IOException {
                                        return delegateTree.moveToParent();
                                    }

                                    @Override
                                    public byte[] getMinPackedValue() {
                                        return delegateTree.getMinPackedValue();
                                    }

                                    @Override
                                    public byte[] getMaxPackedValue() {
                                        return delegateTree.getMaxPackedValue();
                                    }

                                    @Override
                                    public long size() {
                                        return delegateTree.size();
                                    }

                                    @Override
                                    public void visitDocIDs(IntersectVisitor visitor) throws IOException {
                                        delegateTree.visitDocIDs(visitor);
                                    }

                                    @Override
                                    public void visitDocValues(IntersectVisitor visitor) throws IOException {
                                        visitedLeafBlocks.incrementAndGet();
                                        delegateTree.visitDocValues(visitor);
                                    }
                                };
                            }

                            @Override
                            public byte[] getMinPackedValue() throws IOException {
                                return delegate.getMinPackedValue();
                            }

                            @Override
                            public byte[] getMaxPackedValue() throws IOException {
                                return delegate.getMaxPackedValue();
                            }

                            @Override
                            public int getNumDimensions() throws IOException {
                                return delegate.getNumDimensions();
                            }

                            @Override
                            public int getNumIndexDimensions() throws IOException {
                                return delegate.getNumIndexDimensions();
                            }

                            @Override
                            public int getBytesPerDimension() throws IOException {
                                return delegate.getBytesPerDimension();
                            }

                            @Override
                            public long size() {
                                return delegate.size();
                            }

                            @Override
                            public int getDocCount() {
                                return delegate.getDocCount();
                            }
                        };
                    }

                    @Override
                    public CacheHelper getCoreCacheHelper() {
                        return null;
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return null;
                    }
                };

                // Target 3 IDs concentrated in one narrow range -> BKD tree must prune the other 3 leaf blocks!
                long[] ids = new long[] { 10L, 12L, 15L };
                float[] scores = new float[] { 0.4f, 0.9f, 0.6f };
                RedisSliceQuery query = new RedisSliceQuery("ext_id", ids, scores, 0, 3);
                IndexSearcher searcher = new IndexSearcher(countingLeaf);
                Weight weight = searcher.createWeight(query, ScoreMode.COMPLETE, 1.0f);
                Scorer scorer = weight.scorer(countingLeaf.getContext());
                assertNotNull(scorer);
                assertThat("Expected BKD pruning to visit only 1 leaf block out of 4", visitedLeafBlocks.get(), equalTo(1));

                // Test getMaxScore and advance
                assertThat((double) scorer.getMaxScore(Integer.MAX_VALUE), closeTo(0.9, 1e-6));
                int first = scorer.iterator().nextDoc();
                assertThat(first, equalTo(10));
                assertThat((double) scorer.score(), closeTo(0.4, 1e-6));
                assertThat((double) scorer.getMaxScore(10), closeTo(0.4, 1e-6));
                assertThat((double) scorer.getMaxScore(15), closeTo(0.9, 1e-6));

                // Advance past doc 12 directly to doc 15
                int advanced = scorer.iterator().advance(14);
                assertThat(advanced, equalTo(15));
                assertThat((double) scorer.score(), closeTo(0.6, 1e-6));
                assertThat((double) scorer.getMaxScore(Integer.MAX_VALUE), closeTo(0.6, 1e-6));

                assertThat(scorer.iterator().nextDoc(), equalTo(DocIdSetIterator.NO_MORE_DOCS));
                assertThat(scorer.getMaxScore(Integer.MAX_VALUE), equalTo(0.0f));
            }
        }
    }

    public void testMissingFieldEmptySliceAndEqualsHashCodeVisit() throws Exception {
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                Document doc = new Document();
                doc.add(new LongPoint("other_field", 1L));
                writer.addDocument(doc);
                writer.commit();
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                RedisSliceQuery missingField = new RedisSliceQuery("ext_id", new long[] { 1L }, new float[] { 1.0f }, 0, 1);
                Weight w = searcher.createWeight(missingField, ScoreMode.COMPLETE, 1.0f);
                assertThat(w.scorer(reader.leaves().get(0)), nullValue());

                RedisSliceQuery emptySlice = new RedisSliceQuery("other_field", new long[] { 1L }, new float[] { 1.0f }, 1, 1);
                Weight wEmpty = searcher.createWeight(emptySlice, ScoreMode.COMPLETE, 1.0f);
                assertThat(wEmpty.scorer(reader.leaves().get(0)), nullValue());
            }
        }

        // Two slice queries with different backing arrays but identical logical slices must be equal
        RedisSliceQuery q1 = new RedisSliceQuery(
            "ext_id",
            new long[] { 1L, 10L, 20L, 99L },
            new float[] { 0.1f, 0.5f, 0.8f, 0.2f },
            1,
            3,
            1.5f
        );
        RedisSliceQuery q2 = new RedisSliceQuery("ext_id", new long[] { 10L, 20L }, new float[] { 0.5f, 0.8f }, 0, 2, 1.5f);
        RedisSliceQuery q3 = new RedisSliceQuery("ext_id", new long[] { 10L, 21L }, new float[] { 0.5f, 0.8f }, 0, 2, 1.5f);

        assertThat(q1, equalTo(q2));
        assertThat(q1.hashCode(), equalTo(q2.hashCode()));
        assertThat(q1, not(equalTo(q3)));
        assertTrue(q1.toString("ext_id").contains("ext_id"));

        Set<Query> visited = new HashSet<>();
        q1.visit(new QueryVisitor() {
            @Override
            public void visitLeaf(Query query) {
                visited.add(query);
            }
        });
        assertTrue(visited.contains(q1));
    }

    public void testHasTargetInRangeBoundaryConditions() {
        long[] ids = new long[] { 10L, 20L, 30L };
        assertFalse(RedisSliceQuery.hasTargetInRange(ids, 0, 3, 0L, 9L));
        assertFalse(RedisSliceQuery.hasTargetInRange(ids, 0, 3, 11L, 19L));
        assertFalse(RedisSliceQuery.hasTargetInRange(ids, 0, 3, 31L, 100L));
        assertTrue(RedisSliceQuery.hasTargetInRange(ids, 0, 3, 0L, 10L));
        assertTrue(RedisSliceQuery.hasTargetInRange(ids, 0, 3, 10L, 10L));
        assertTrue(RedisSliceQuery.hasTargetInRange(ids, 0, 3, 11L, 20L));
        assertTrue(RedisSliceQuery.hasTargetInRange(ids, 0, 3, 20L, 25L));
        assertTrue(RedisSliceQuery.hasTargetInRange(ids, 0, 3, 30L, 100L));
        assertFalse(RedisSliceQuery.hasTargetInRange(ids, 1, 2, 10L, 10L));
        assertTrue(RedisSliceQuery.hasTargetInRange(ids, 1, 2, 20L, 20L));
    }

    private static int findDocByExtId(DirectoryReader reader, long targetExtId) throws IOException {
        Map<Long, Integer> map = new HashMap<>();
        for (int docId = 0; docId < reader.maxDoc(); docId++) {
            long extId = reader.storedFields().document(docId).getField("ext_id_stored").numericValue().longValue();
            map.put(extId, docId);
        }
        return map.get(targetExtId);
    }
}
