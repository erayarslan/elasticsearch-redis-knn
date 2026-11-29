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

import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.cluster.routing.Murmur3HashFunction;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class ShardPartitionerTests extends ESTestCase {

    public void testPartitioningMatchesIndexRoutingForLegacyRoutingNumShards() {
        // Test across multiple shard counts and number_of_routing_shards values using legacy routing version
        int[][] configs = new int[][] { { 1, 1 }, { 3, 3 }, { 3, 12 }, { 5, 15 }, { 4, 32 }, { 7, 28 } };
        IndexVersion legacyVersion = IndexVersions.V_8_8_0;

        for (int[] cfg : configs) {
            int numShards = cfg[0];
            int routingNumShards = cfg[1];
            IndexMetadata meta = IndexMetadata.builder("legacy_idx_" + numShards + "_" + routingNumShards)
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, legacyVersion)
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numShards)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                        .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-" + numShards + "-" + routingNumShards)
                )
                .setRoutingNumShards(routingNumShards)
                .build();

            verifyPartitioningMatchesRouting(meta, true);
        }
    }

    public void testPartitioningMatchesIndexRoutingForCurrentModRouting() {
        int[] shardCounts = new int[] { 1, 2, 3, 5, 8, 13 };
        for (int numShards : shardCounts) {
            IndexMetadata meta = IndexMetadata.builder("modern_idx_" + numShards)
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numShards)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                        .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-modern-" + numShards)
                )
                .build();

            verifyPartitioningMatchesRouting(meta, false);
        }
    }

    private void verifyPartitioningMatchesRouting(IndexMetadata meta, boolean legacyFormula) {
        final int hitCount = 300;
        long[] ids = new long[hitCount];
        float[] scores = new float[hitCount];
        Map<Long, Float> expectedBestScore = new HashMap<>();

        for (int i = 0; i < hitCount; i++) {
            // Deliberately include duplicates and unsorted IDs
            long id = (i % 7 == 0) ? (i / 7) * 100L : randomLongBetween(0L, 1_000_000L);
            float score = randomFloat() * 10.0f;
            ids[i] = id;
            scores[i] = score;
            expectedBestScore.merge(id, score, Math::max);
        }

        ShardPartitioner.PartitionedHits result = ShardPartitioner.partition(new RedisHitList(ids, scores, hitCount), meta);
        assertTrue(result.isPartitioned());
        assertThat(result.indexUuid(), equalTo(meta.getIndexUUID()));
        assertThat(result.shardOffsets().length, equalTo(meta.getNumberOfShards() + 1));
        assertThat(result.shardOffsets()[0], equalTo(0));
        assertThat(result.shardOffsets()[meta.getNumberOfShards()], equalTo(result.ids().length));
        assertThat(result.ids().length, equalTo(expectedBestScore.size()));

        IndexRouting indexRouting = IndexRouting.fromIndexMetadata(meta);
        int seenTotal = 0;
        for (int shard = 0; shard < meta.getNumberOfShards(); shard++) {
            int start = result.shardOffsets()[shard];
            int end = result.shardOffsets()[shard + 1];
            long prev = -1L;
            for (int i = start; i < end; i++) {
                long id = result.ids()[i];
                float score = result.scores()[i];
                assertTrue("slice ids must be strictly increasing after dedup", id > prev);
                prev = id;

                String idStr = Long.toString(id);
                int expectedShard = indexRouting.getShard(idStr, null);
                assertThat("shard mismatch for id " + id, shard, equalTo(expectedShard));

                int hash = Murmur3HashFunction.hash(idStr);
                int formulaShard = legacyFormula
                    ? Math.floorMod(hash, meta.getRoutingNumShards()) / meta.getRoutingFactor()
                    : Math.floorMod(hash, meta.getNumberOfShards());
                assertThat("Murmur3 formula mismatch for id " + id, shard, equalTo(formulaShard));

                assertThat(score, equalTo(expectedBestScore.get(id)));
                seenTotal++;
            }
        }
        assertThat(seenTotal, equalTo(expectedBestScore.size()));
    }

    public void testClusterStateTargetIndexResolution() {
        IndexMetadata idx1 = IndexMetadata.builder("products-v1")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 4)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-v1")
            )
            .putAlias(AliasMetadata.builder("products_live").build())
            .putAlias(AliasMetadata.builder("products_all").build())
            .build();

        IndexMetadata idx2 = IndexMetadata.builder("products-v2")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 4)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-v2")
            )
            .putAlias(AliasMetadata.builder("products_all").build())
            .build();

        IndexMetadata partitionedRoutingIdx = IndexMetadata.builder("routing_partitioned")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 4)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_ROUTING_PARTITION_SIZE, 2)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-rp")
            )
            .build();

        ClusterState state = ClusterState.builder(new ClusterName("test"))
            .metadata(
                Metadata.builder()
                    .put(ProjectMetadata.builder(ProjectId.DEFAULT).put(idx1, false).put(idx2, false).put(partitionedRoutingIdx, false))
            )
            .build();

        RedisHitList hits = new RedisHitList(new long[] { 30L, 10L, 20L, 10L }, new float[] { 0.3f, 0.4f, 0.5f, 0.9f }, 4);

        // 1. Concrete index -> partitioned
        ShardPartitioner.PartitionedHits concrete = ShardPartitioner.partition(hits, state, "products-v1");
        assertTrue(concrete.isPartitioned());
        assertThat(concrete.indexUuid(), equalTo("uuid-v1"));
        assertThat(concrete.ids().length, equalTo(3));

        // 2. Single-target alias -> partitioned with underlying concrete index UUID
        ShardPartitioner.PartitionedHits singleAlias = ShardPartitioner.partition(hits, state, "products_live");
        assertTrue(singleAlias.isPartitioned());
        assertThat(singleAlias.indexUuid(), equalTo("uuid-v1"));
        assertThat(singleAlias.ids().length, equalTo(3));

        // 3. Multi-target alias -> unpartitioned, globally sorted & deduped
        ShardPartitioner.PartitionedHits multiAlias = ShardPartitioner.partition(hits, state, "products_all");
        assertFalse(multiAlias.isPartitioned());
        assertThat(multiAlias.indexUuid(), nullValue());
        assertThat(multiAlias.shardOffsets(), nullValue());
        assertArrayEquals(new long[] { 10L, 20L, 30L }, multiAlias.ids());
        assertArrayEquals(new float[] { 0.9f, 0.5f, 0.3f }, multiAlias.scores(), 1e-6f);

        // 4. Missing target_index -> unpartitioned
        ShardPartitioner.PartitionedHits missing = ShardPartitioner.partition(hits, state, "does_not_exist");
        assertFalse(missing.isPartitioned());
        assertThat(missing.indexUuid(), nullValue());
        assertThat(missing.shardOffsets(), nullValue());

        // 5. Null target_index -> unpartitioned
        ShardPartitioner.PartitionedHits nullTarget = ShardPartitioner.partition(hits, state, null);
        assertFalse(nullTarget.isPartitioned());

        // 6. Routing-partitioned index -> unpartitioned
        ShardPartitioner.PartitionedHits rp = ShardPartitioner.partition(hits, state, "routing_partitioned");
        assertFalse(rp.isPartitioned());
        assertThat(rp.indexUuid(), nullValue());
        assertThat(rp.shardOffsets(), nullValue());
    }

    public void testAliasWithCustomRoutingSkipsPartitioning() {
        IndexMetadata routedAliasIdx = IndexMetadata.builder("tenant-idx")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 4)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-tenant")
            )
            .putAlias(AliasMetadata.builder("tenant_a").routing("tenant_a_key").build())
            .build();

        IndexMetadata searchRoutedAliasIdx = IndexMetadata.builder("search-routed-idx")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 4)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-search-routed")
            )
            .putAlias(AliasMetadata.builder("search_only_routed").searchRouting("shard_key").build())
            .build();

        ClusterState state = ClusterState.builder(new ClusterName("test"))
            .metadata(Metadata.builder().put(ProjectMetadata.builder(ProjectId.DEFAULT).put(routedAliasIdx, false).put(searchRoutedAliasIdx, false)))
            .build();

        RedisHitList hits = new RedisHitList(new long[] { 30L, 10L, 20L }, new float[] { 0.3f, 0.9f, 0.5f }, 3);

        // Alias with index_routing/search_routing -> unpartitioned
        assertFalse(ShardPartitioner.partition(hits, state, "tenant_a").isPartitioned());
        // Underlying concrete index also has an alias with index_routing -> unpartitioned
        assertFalse(ShardPartitioner.partition(hits, state, "tenant-idx").isPartitioned());
        // Alias with search_routing only -> unpartitioned when targeting the alias, partitioned when targeting concrete index
        assertFalse(ShardPartitioner.partition(hits, state, "search_only_routed").isPartitioned());
        assertTrue(ShardPartitioner.partition(hits, state, "search-routed-idx").isPartitioned());
    }

    public void testLogsDbAndJoinFieldsSkipPartitioningAndNegativeIdRejected() throws Exception {
        IndexMetadata logsDbIdx = IndexMetadata.builder("logs-idx")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 3)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-logsdb")
                    .put("index.mode", "logsdb")
            )
            .build();
        assertFalse("LOGSDB index must not be shard-partitioned", ShardPartitioner.isPartitionable(logsDbIdx));

        IndexMetadata joinIdx = IndexMetadata.builder("parent-child-idx")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 3)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-join")
            )
            .putMapping("{\"properties\":{\"rel\":{\"type\":\"join\",\"relations\":{\"parent\":\"child\"}}}}")
            .build();
        assertFalse("Index with join (parent-child) mapping must not be shard-partitioned", ShardPartitioner.isPartitionable(joinIdx));
        // Repeated check exercises WeakHashMap join-field cache
        assertFalse("Cached join-field check must remain non-partitionable", ShardPartitioner.isPartitionable(joinIdx));

        IndexMetadata normalMappedIdx = IndexMetadata.builder("normal-mapped-idx")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 3)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "uuid-normal-mapped")
            )
            .putMapping("{\"properties\":{\"ext_id\":{\"type\":\"long\"},\"title\":{\"type\":\"text\"}}}")
            .build();
        assertTrue(ShardPartitioner.isPartitionable(normalMappedIdx));
        assertTrue("Cached non-join mapping must remain partitionable", ShardPartitioner.isPartitionable(normalMappedIdx));

        expectThrows(
            IllegalArgumentException.class,
            () -> ShardPartitioner.sortAndDeduplicate(new long[] { -5L, 10L }, new float[] { 0.5f, 0.9f })
        );
    }
}
