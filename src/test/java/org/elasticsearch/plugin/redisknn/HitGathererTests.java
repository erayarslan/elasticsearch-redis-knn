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

import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class HitGathererTests extends ESTestCase {

    public void testGatherTopKAcrossEightMastersWithDeduplicationAndTieBreaking() {
        final int numMasters = 8;
        final int k = 15;

        List<RedisHitList> masterHits = new ArrayList<>(numMasters);
        Map<Long, Float> expectedBest = new HashMap<>();

        for (int m = 0; m < numMasters; m++) {
            long[] ids = new long[10];
            float[] scores = new float[10];
            for (int j = 0; j < 10; j++) {
                // Mix unique per-master IDs and cross-master duplicate IDs (1000..1004)
                long id = (j < 2) ? (1000L + (m + j) % 5) : (m * 100L + j);
                float score = (j == 9) ? 0.5f : randomFloat(); // force exact tie at 0.5f across masters
                ids[j] = id;
                scores[j] = score;
                expectedBest.merge(id, score, Math::max);
            }
            masterHits.add(new RedisHitList(ids, scores, ids.length));
        }

        RedisHitList gathered = HitGatherer.gatherTopK(masterHits, k);
        assertThat(gathered.size(), equalTo(k));

        List<Map.Entry<Long, Float>> expectedTopK = expectedBest.entrySet()
            .stream()
            .sorted(Comparator.<Map.Entry<Long, Float>>comparingDouble(e -> -e.getValue()).thenComparingLong(Map.Entry::getKey))
            .limit(k)
            .toList();

        RedisHitList sortedGathered = HitGatherer.sortByScoreDesc(gathered);
        for (int i = 0; i < k; i++) {
            assertThat("rank " + i + " id mismatch", sortedGathered.ids()[i], equalTo(expectedTopK.get(i).getKey()));
            assertThat("rank " + i + " score mismatch", sortedGathered.scores()[i], equalTo(expectedTopK.get(i).getValue()));
        }
    }

    public void testGatherFewerThanKAndEmptyMasters() {
        List<RedisHitList> shards = List.of(
            RedisHitList.EMPTY,
            new RedisHitList(new long[] { 50L, 10L }, new float[] { 0.3f, 0.8f }, 2),
            RedisHitList.EMPTY,
            new RedisHitList(new long[] { 10L, 30L }, new float[] { 0.9f, 0.7f }, 2)
        );
        RedisHitList gathered = HitGatherer.gatherTopK(shards, 10);
        assertThat(gathered.size(), equalTo(3));

        RedisHitList sorted = HitGatherer.sortByScoreDesc(gathered);
        assertArrayEquals(new long[] { 10L, 30L, 50L }, sorted.ids());
        assertArrayEquals(new float[] { 0.9f, 0.7f, 0.3f }, sorted.scores(), 1e-6f);

        assertTrue(HitGatherer.gatherTopK(List.of(RedisHitList.EMPTY, RedisHitList.EMPTY), 5).isEmpty());
    }
}
