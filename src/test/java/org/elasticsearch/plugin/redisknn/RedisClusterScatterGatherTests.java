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

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Tests open-source Redis Cluster parallel scatter-gather across 8 master nodes,
 * covering {@code CLUSTER SLOTS} discovery, static multi-master mode, partial failure
 * tolerance, and topology refresh after failover.
 */
public class RedisClusterScatterGatherTests extends ESTestCase {

    public void testEightMasterAutoDiscoveredClusterScatterGatherAndTopologyCache() throws Exception {
        final int numMasters = 8;
        List<MockRedisServer> masters = new ArrayList<>(numMasters);
        List<RedisEndpoint> endpoints = new ArrayList<>(numMasters);
        AtomicInteger clusterSlotsCalls = new AtomicInteger();
        int[] ftSearchCalls = new int[numMasters];
        ExecutorService executor = Executors.newFixedThreadPool(4);

        try {
            // Spin up 8 OSS Redis master instances
            for (int m = 0; m < numMasters; m++) {
                final int masterIdx = m;
                MockRedisServer server = new MockRedisServer(args -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("CLUSTER".equals(cmd)) {
                        clusterSlotsCalls.incrementAndGet();
                        return MockRedisServer.encodeClusterSlotsReply(endpoints, true);
                    }
                    synchronized (ftSearchCalls) {
                        ftSearchCalls[masterIdx]++;
                    }
                    // Each master holds 2 unique docs plus shared doc 9999 with score varying by master
                    long idA = masterIdx * 100L + 1;
                    long idB = masterIdx * 100L + 2;
                    float distA = 0.05f + masterIdx * 0.1f; // best on master 0 (0.05 -> score 0.975)
                    float distB = 0.20f + masterIdx * 0.1f;
                    float distDup = 1.6f - masterIdx * 0.2f; // best on master 7 (0.20 -> score 0.90)
                    return MockRedisServer.encodeFtSearchReply(
                        "ext_id",
                        new long[] { idA, idB, 9999L },
                        new float[] { distA, distB, distDup }
                    );
                });
                masters.add(server);
                endpoints.add(new RedisEndpoint("127.0.0.1", server.port()));
            }

            // Configure client with ONLY seed master 0 and cluster.enabled = true
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    endpoints.get(0).port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    true,
                    TimeValue.timeValueSeconds(60),
                    true
                )
            ) {
                RedisHitList gathered = searchSync(client, 5);
                assertThat("CLUSTER SLOTS should be called once to discover 8 masters", clusterSlotsCalls.get(), equalTo(1));
                for (int m = 0; m < numMasters; m++) {
                    assertThat("master " + m + " must have received FT.SEARCH", ftSearchCalls[m], equalTo(1));
                }

                // Top 5 expected across all 8 masters (cosine: 1 - dist/2):
                // 1. id=1 (master 0, dist=0.05 -> score=0.975)
                // 2. id=101 (master 1, dist=0.15 -> score=0.925)
                // 3. id=2 (master 0, dist=0.20 -> score=0.900) (tie on 0.900 broken by smaller id: 2 < 9999)
                // 4. id=9999 (deduped best from master 7, dist=0.20 -> score=0.900)
                // 5. id=201 (master 2, dist=0.25 -> score=0.875)
                assertThat(gathered.size(), equalTo(5));
                RedisHitList sorted = HitGatherer.sortByScoreDesc(gathered);
                assertArrayEquals(new long[] { 1L, 101L, 2L, 9999L, 201L }, sorted.ids());
                assertThat((double) sorted.scores()[0], closeTo(0.975, 1e-5));
                assertThat((double) sorted.scores()[1], closeTo(0.925, 1e-5));
                assertThat((double) sorted.scores()[2], closeTo(0.900, 1e-5));
                assertThat((double) sorted.scores()[3], closeTo(0.900, 1e-5));
                assertThat((double) sorted.scores()[4], closeTo(0.875, 1e-5));

                // Second search should use cached topology (no extra CLUSTER SLOTS) and reuse connections
                RedisHitList second = searchSync(client, 5);
                assertThat(second.size(), equalTo(5));
                assertThat(clusterSlotsCalls.get(), equalTo(1));
                for (int m = 0; m < numMasters; m++) {
                    assertThat(ftSearchCalls[m], equalTo(2));
                    assertThat("master " + m + " should reuse its pooled connection", masters.get(m).acceptedConnections(), equalTo(1));
                }
            }
        } finally {
            closeAll(masters);
            terminate(executor);
        }
    }

    public void testStaticEightMasterScatterGatherWithoutClusterSlots() throws Exception {
        final int numMasters = 8;
        List<MockRedisServer> masters = new ArrayList<>(numMasters);
        List<String> nodeSpecs = new ArrayList<>(numMasters);
        AtomicInteger unexpectedClusterCmds = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(4);

        try {
            for (int m = 0; m < numMasters; m++) {
                final long extId = 5000L + m;
                final float dist = (numMasters - 1 - m) * 0.1f; // master 7 has dist 0.0 -> score 1.0
                MockRedisServer server = new MockRedisServer(args -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("CLUSTER".equals(cmd)) {
                        unexpectedClusterCmds.incrementAndGet();
                    }
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { extId }, new float[] { dist });
                });
                masters.add(server);
                nodeSpecs.add("127.0.0.1:" + server.port());
            }

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    6379,
                    nodeSpecs,
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    false,
                    TimeValue.timeValueSeconds(30),
                    true
                )
            ) {
                RedisHitList gathered = searchSync(client, 3);
                assertThat(unexpectedClusterCmds.get(), equalTo(0));
                assertThat(gathered.size(), equalTo(3));
                RedisHitList sorted = HitGatherer.sortByScoreDesc(gathered);
                assertArrayEquals(new long[] { 5007L, 5006L, 5005L }, sorted.ids());
            }
        } finally {
            closeAll(masters);
            terminate(executor);
        }
    }

    public void testPartialFailureToleranceAndFailoverTopologyRefresh() throws Exception {
        final int numMasters = 8;
        List<MockRedisServer> masters = new ArrayList<>(numMasters);
        AtomicReference<List<RedisEndpoint>> activeEndpointsRef = new AtomicReference<>();
        ExecutorService executor = Executors.newFixedThreadPool(4);

        MockRedisServer replacementMaster = null;
        try {
            List<RedisEndpoint> initialEndpoints = new ArrayList<>(numMasters);
            for (int m = 0; m < numMasters; m++) {
                final long extId = 100L + m;
                final float dist = 0.2f;
                MockRedisServer server = new MockRedisServer(args -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("CLUSTER".equals(cmd)) {
                        return MockRedisServer.encodeClusterSlotsReply(activeEndpointsRef.get(), false);
                    }
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { extId }, new float[] { dist });
                });
                masters.add(server);
                initialEndpoints.add(new RedisEndpoint("127.0.0.1", server.port()));
            }
            activeEndpointsRef.set(List.copyOf(initialEndpoints));

            // Make master 7 return a cluster topology error while masters 0..6 stay healthy
            masters.get(7).setHandler(args -> MockRedisServer.errorReply("CLUSTERDOWN Hash slot not served"));

            // 1. allowPartialResults = true -> gathers hits from the 7 healthy masters
            try (
                AsyncRedisKnnClient partialClient = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    initialEndpoints.get(0).port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    true,
                    TimeValue.timeValueSeconds(60),
                    true
                )
            ) {
                RedisHitList partial = searchSync(partialClient, 10);
                assertThat(partial.size(), equalTo(7));

                // Now simulate failover: master 7 replaced by replacementMaster holding ext_id 8888 (best score)
                replacementMaster = new MockRedisServer(
                    args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 8888L }, new float[] { 0.0f })
                );
                List<RedisEndpoint> updatedEndpoints = new ArrayList<>(initialEndpoints.subList(0, 7));
                updatedEndpoints.add(new RedisEndpoint("127.0.0.1", replacementMaster.port()));
                activeEndpointsRef.set(List.copyOf(updatedEndpoints));

                // Because previous search observed a failure, topology refresh was automatically scheduled!
                RedisHitList afterFailover = searchSync(partialClient, 10);
                assertThat(afterFailover.size(), equalTo(8));
                RedisHitList sorted = HitGatherer.sortByScoreDesc(afterFailover);
                assertThat(sorted.ids()[0], equalTo(8888L));
            }

            // 2. allowPartialResults = false -> failure on master 7 fails the whole Redis scatter-gather
            activeEndpointsRef.set(List.copyOf(initialEndpoints));
            try (
                AsyncRedisKnnClient strictClient = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    initialEndpoints.get(0).port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    true,
                    TimeValue.timeValueSeconds(60),
                    false
                )
            ) {
                Exception failure = searchExpectFailure(strictClient, 10);
                assertTrue(failure.getMessage().contains("CLUSTERDOWN"));
            }
        } finally {
            if (replacementMaster != null) {
                replacementMaster.close();
            }
            closeAll(masters);
            terminate(executor);
        }
    }

    public void testEightShardReplicaPreferredAndReadOnlyHandshakeWithAuth() throws Exception {
        final int numShards = 8;
        List<MockRedisServer> masters = new ArrayList<>(numShards);
        List<MockRedisServer> replicas = new ArrayList<>(numShards);
        List<ClusterShard> shards = new ArrayList<>(numShards);
        AtomicInteger masterSearchCalls = new AtomicInteger();
        AtomicInteger[] replicaReadOnlyCalls = new AtomicInteger[numShards];
        AtomicInteger[] replicaAuthCalls = new AtomicInteger[numShards];
        AtomicInteger[] replicaSearchCalls = new AtomicInteger[numShards];
        ExecutorService executor = Executors.newFixedThreadPool(4);

        try {
            for (int s = 0; s < numShards; s++) {
                final int idx = s;
                replicaReadOnlyCalls[idx] = new AtomicInteger();
                replicaAuthCalls[idx] = new AtomicInteger();
                replicaSearchCalls[idx] = new AtomicInteger();

                MockRedisServer master = new MockRedisServer((ctx, args) -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("AUTH".equals(cmd)) {
                        ctx.authenticated = true;
                        return MockRedisServer.simpleOk();
                    }
                    if (ctx.authenticated == false) {
                        return MockRedisServer.errorReply("NOAUTH Authentication required.");
                    }
                    if ("CLUSTER".equals(cmd)) {
                        return MockRedisServer.encodeClusterShardsReply(shards);
                    }
                    masterSearchCalls.incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 9000L + idx }, new float[] { 0.5f });
                });

                MockRedisServer replica = new MockRedisServer((ctx, args) -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("AUTH".equals(cmd)) {
                        replicaAuthCalls[idx].incrementAndGet();
                        ctx.authenticated = true;
                        return MockRedisServer.simpleOk();
                    }
                    if (ctx.authenticated == false) {
                        return MockRedisServer.errorReply("NOAUTH Authentication required.");
                    }
                    if ("READONLY".equals(cmd)) {
                        replicaReadOnlyCalls[idx].incrementAndGet();
                        ctx.readOnly = true;
                        return MockRedisServer.simpleOk();
                    }
                    // Enforce real OSS Redis Cluster per-connection behavior: reject FT.SEARCH unless READONLY was sent on THIS socket!
                    if (ctx.readOnly == false) {
                        return MockRedisServer.errorReply("MOVED 0 127.0.0.1:6379");
                    }
                    replicaSearchCalls[idx].incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply(
                        "ext_id",
                        new long[] { 3000L + idx },
                        new float[] { (numShards - idx) * 0.1f }
                    );
                });

                masters.add(master);
                replicas.add(replica);
                shards.add(
                    new ClusterShard(new RedisEndpoint("127.0.0.1", master.port()), List.of(new RedisEndpoint("127.0.0.1", replica.port())))
                );
            }

            try (
                SecureString pass = new SecureString("secret-pass".toCharArray());
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    shards.get(0).master().port(),
                    List.of(),
                    null,
                    pass,
                    TimeValue.timeValueSeconds(3),
                    4,
                    true,
                    TimeValue.timeValueSeconds(60),
                    true,
                    RedisReadFrom.REPLICA_PREFERRED
                )
            ) {
                // First search: all 8 replicas must receive AUTH + READONLY + FT.SEARCH, 0 FT.SEARCH on masters!
                RedisHitList first = searchSync(client, 4);
                assertThat(first.size(), equalTo(4));
                assertThat("masters must not receive FT.SEARCH when replicas exist", masterSearchCalls.get(), equalTo(0));
                RedisHitList sorted = HitGatherer.sortByScoreDesc(first);
                assertArrayEquals(new long[] { 3007L, 3006L, 3005L, 3004L }, sorted.ids());

                for (int s = 0; s < numShards; s++) {
                    assertThat("replica " + s + " AUTH count", replicaAuthCalls[s].get(), equalTo(1));
                    assertThat("replica " + s + " READONLY count", replicaReadOnlyCalls[s].get(), equalTo(1));
                    assertThat("replica " + s + " FT.SEARCH count", replicaSearchCalls[s].get(), equalTo(1));
                }

                // Second search: pooled replica connections skip AUTH and READONLY completely!
                RedisHitList second = searchSync(client, 4);
                assertThat(second.size(), equalTo(4));
                assertThat(masterSearchCalls.get(), equalTo(0));
                for (int s = 0; s < numShards; s++) {
                    assertThat("pooled replica should not re-AUTH", replicaAuthCalls[s].get(), equalTo(1));
                    assertThat("pooled replica should not re-send READONLY", replicaReadOnlyCalls[s].get(), equalTo(1));
                    assertThat("replica " + s + " FT.SEARCH count", replicaSearchCalls[s].get(), equalTo(2));
                }
            }
        } finally {
            closeAll(replicas);
            closeAll(masters);
            terminate(executor);
        }
    }

    public void testReadFromAnyAndReplicaPreferredFallbackAndReplicaOnly() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<MockRedisServer> servers = new ArrayList<>();
        List<ClusterShard> shards = new ArrayList<>();
        AtomicInteger master0Searches = new AtomicInteger();
        AtomicInteger replica0Searches = new AtomicInteger();
        AtomicInteger master0ReadOnly = new AtomicInteger();
        AtomicInteger master1Searches = new AtomicInteger();

        try {
            // Shard 0 has 1 master + 1 replica; Shard 1 has ONLY 1 master (no replica)
            MockRedisServer master0 = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("CLUSTER".equals(cmd)) {
                    return MockRedisServer.encodeClusterShardsReply(shards);
                }
                if ("READONLY".equals(cmd)) {
                    master0ReadOnly.incrementAndGet();
                    return MockRedisServer.simpleOk();
                }
                master0Searches.incrementAndGet();
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 10L }, new float[] { 0.2f });
            });
            MockRedisServer replica0 = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("READONLY".equals(cmd)) {
                    return MockRedisServer.simpleOk();
                }
                replica0Searches.incrementAndGet();
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 10L }, new float[] { 0.2f });
            });
            MockRedisServer master1 = new MockRedisServer(args -> {
                master1Searches.incrementAndGet();
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 20L }, new float[] { 0.4f });
            });
            servers.add(master0);
            servers.add(replica0);
            servers.add(master1);

            shards.add(
                new ClusterShard(new RedisEndpoint("127.0.0.1", master0.port()), List.of(new RedisEndpoint("127.0.0.1", replica0.port())))
            );
            shards.add(new ClusterShard(new RedisEndpoint("127.0.0.1", master1.port()), List.of()));

            // 1. REPLICA_PREFERRED: shard 0 uses replica0, shard 1 falls back to master1
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    master0.port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    true,
                    TimeValue.timeValueSeconds(60),
                    true,
                    RedisReadFrom.REPLICA_PREFERRED
                )
            ) {
                RedisHitList res = searchSync(client, 5);
                assertThat(res.size(), equalTo(2));
                assertThat(master0Searches.get(), equalTo(0));
                assertThat(replica0Searches.get(), equalTo(1));
                assertThat(master1Searches.get(), equalTo(1));

                // 2. Dynamically switch to ANY -> spreads reads across both master0 and replica0 (never sending READONLY to master0)
                client.updateReadFrom(RedisReadFrom.ANY);
                for (int i = 0; i < 4; i++) {
                    assertThat(searchSync(client, 5).size(), equalTo(2));
                }
                assertThat(master0Searches.get(), greaterThan(0));
                assertThat(replica0Searches.get(), greaterThan(1));
                assertThat("masters must never receive READONLY", master0ReadOnly.get(), equalTo(0));

                // 3. Dynamically switch to REPLICA_ONLY with allowPartialResults=true -> returns only shard 0 (from replica0)
                client.updateReadFrom(RedisReadFrom.REPLICA_ONLY);
                RedisHitList partial = searchSync(client, 5);
                assertThat(partial.size(), equalTo(1));
                assertThat(partial.ids()[0], equalTo(10L));

                // 4. REPLICA_ONLY with allowPartialResults=false -> fails because shard 1 has no replica
                client.updateAllowPartialResults(false);
                Exception ex = searchExpectFailure(client, 5);
                assertTrue(ex.getMessage().contains("No replica available"));
            }
        } finally {
            closeAll(servers);
            terminate(executor);
        }
    }

    public void testClusterAclAuthEnforcedOnClusterSlotsAndCredentialRotation() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<MockRedisServer> servers = new ArrayList<>();
        List<ClusterShard> shards = new ArrayList<>();
        AtomicReference<String> expectedPass = new AtomicReference<>("pass-v1");
        AtomicBoolean seedAuthed = new AtomicBoolean(false);
        AtomicBoolean replicaAuthed = new AtomicBoolean(false);
        AtomicBoolean replicaReadOnly = new AtomicBoolean(false);

        try {
            // Seed master enforces strict ACL AUTH before CLUSTER SLOTS
            MockRedisServer master = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("AUTH".equals(cmd)) {
                    if (args.size() == 3
                        && "vector_reader".equals(new String(args.get(1), StandardCharsets.UTF_8))
                        && expectedPass.get().equals(new String(args.get(2), StandardCharsets.UTF_8))) {
                        seedAuthed.set(true);
                        return MockRedisServer.simpleOk();
                    }
                    return MockRedisServer.errorReply("WRONGPASS invalid username-password pair");
                }
                if (seedAuthed.get() == false) {
                    return MockRedisServer.errorReply("NOAUTH Authentication required.");
                }
                if ("CLUSTER".equals(cmd)) {
                    return MockRedisServer.encodeClusterShardsReply(shards);
                }
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 101L }, new float[] { 0.2f });
            });

            // Replica enforces strict ACL AUTH -> READONLY -> FT.SEARCH
            MockRedisServer replica = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("AUTH".equals(cmd)) {
                    if (args.size() == 3
                        && "vector_reader".equals(new String(args.get(1), StandardCharsets.UTF_8))
                        && expectedPass.get().equals(new String(args.get(2), StandardCharsets.UTF_8))) {
                        replicaAuthed.set(true);
                        return MockRedisServer.simpleOk();
                    }
                    return MockRedisServer.errorReply("WRONGPASS invalid username-password pair");
                }
                if (replicaAuthed.get() == false) {
                    return MockRedisServer.errorReply("NOAUTH Authentication required.");
                }
                if ("READONLY".equals(cmd)) {
                    replicaReadOnly.set(true);
                    return MockRedisServer.simpleOk();
                }
                if (replicaReadOnly.get() == false) {
                    return MockRedisServer.errorReply("MOVED 0 127.0.0.1:6379");
                }
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 777L }, new float[] { 0.1f });
            });

            servers.add(master);
            servers.add(replica);
            shards.add(
                new ClusterShard(new RedisEndpoint("127.0.0.1", master.port()), List.of(new RedisEndpoint("127.0.0.1", replica.port())))
            );

            // Username without password must be rejected eagerly
            try (SecureString userOnly = new SecureString("vector_reader".toCharArray())) {
                expectThrows(
                    IllegalArgumentException.class,
                    () -> new AsyncRedisKnnClient(
                        executor,
                        "127.0.0.1",
                        master.port(),
                        List.of(),
                        userOnly,
                        null,
                        TimeValue.timeValueSeconds(2),
                        2,
                        true,
                        TimeValue.timeValueSeconds(30),
                        true,
                        RedisReadFrom.REPLICA_PREFERRED
                    )
                );
            }

            // Wrong password fails cleanly on CLUSTER SLOTS
            try (
                SecureString user = new SecureString("vector_reader".toCharArray());
                SecureString badPass = new SecureString("wrong".toCharArray());
                AsyncRedisKnnClient badClient = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    master.port(),
                    List.of(),
                    user,
                    badPass,
                    TimeValue.timeValueSeconds(2),
                    2,
                    true,
                    TimeValue.timeValueSeconds(30),
                    false,
                    RedisReadFrom.REPLICA_PREFERRED
                )
            ) {
                Exception err = searchExpectFailure(badClient, 5);
                assertTrue(err.getMessage().contains("WRONGPASS"));
            }

            // Valid ACL auth succeeds across CLUSTER SLOTS + replica READONLY + FT.SEARCH, then rotates password live
            try (
                SecureString user = new SecureString("vector_reader".toCharArray());
                SecureString passV1 = new SecureString("pass-v1".toCharArray());
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    master.port(),
                    List.of(),
                    user,
                    passV1,
                    TimeValue.timeValueSeconds(2),
                    2,
                    true,
                    TimeValue.timeValueSeconds(30),
                    false,
                    RedisReadFrom.REPLICA_PREFERRED
                )
            ) {
                RedisHitList hits1 = searchSync(client, 5);
                assertThat(hits1.size(), equalTo(1));
                assertThat(hits1.ids()[0], equalTo(777L));

                // Rotate Redis password & reset per-node auth state; reload credentials on client
                expectedPass.set("pass-v2");
                seedAuthed.set(false);
                replicaAuthed.set(false);
                replicaReadOnly.set(false);
                try (
                    SecureString user2 = new SecureString("vector_reader".toCharArray());
                    SecureString passV2 = new SecureString("pass-v2".toCharArray())
                ) {
                    client.updateCredentials(user2, passV2);
                }

                RedisHitList hits2 = searchSync(client, 5);
                assertThat(hits2.size(), equalTo(1));
                assertThat(hits2.ids()[0], equalTo(777L));
                assertTrue(seedAuthed.get());
                assertTrue(replicaAuthed.get());
                assertTrue(replicaReadOnly.get());
            }
        } finally {
            closeAll(servers);
            terminate(executor);
        }
    }

    public void testUserQueryErrorDoesNotTriggerClusterSlotsRefreshStorm() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        AtomicInteger clusterSlotsCalls = new AtomicInteger();
        AtomicReference<RedisEndpoint> masterEp = new AtomicReference<>();
        try (MockRedisServer master = new MockRedisServer(args -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            if ("CLUSTER".equals(cmd)) {
                clusterSlotsCalls.incrementAndGet();
                return MockRedisServer.encodeClusterSlotsReply(List.of(masterEp.get()), false);
            }
            return MockRedisServer.errorReply("ERR Syntax error at offset 0");
        })) {
            masterEp.set(new RedisEndpoint("127.0.0.1", master.port()));
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    master.port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(2),
                    2,
                    true,
                    TimeValue.timeValueSeconds(60),
                    false
                )
            ) {
                for (int i = 0; i < 5; i++) {
                    Exception err = searchExpectFailure(client, 5);
                    assertTrue(err.getMessage().contains("Syntax error"));
                }
                assertThat("Generic query ERR must not trigger repeated CLUSTER SLOTS refreshes", clusterSlotsCalls.get(), equalTo(1));
            }
        } finally {
            terminate(executor);
        }
    }

    public void testClusterCoordinatorModeRoundRobinsSingleFtSearchAndDynamicToggle() throws Exception {
        final int numMasters = 3;
        List<MockRedisServer> masters = new ArrayList<>(numMasters);
        List<RedisEndpoint> endpoints = new ArrayList<>(numMasters);
        AtomicInteger clusterSlotsCalls = new AtomicInteger();
        AtomicInteger[] ftSearchCalls = new AtomicInteger[numMasters];
        ExecutorService executor = Executors.newFixedThreadPool(4);

        try {
            for (int m = 0; m < numMasters; m++) {
                final int idx = m;
                ftSearchCalls[idx] = new AtomicInteger();
                MockRedisServer server = new MockRedisServer(args -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("CLUSTER".equals(cmd)) {
                        clusterSlotsCalls.incrementAndGet();
                        return MockRedisServer.encodeClusterSlotsReply(endpoints, true);
                    }
                    ftSearchCalls[idx].incrementAndGet();
                    // Simulate Redis 8+ native cluster search returning global top-k from any coordinator
                    return MockRedisServer.encodeFtSearchReply(
                        "ext_id",
                        new long[] { 10L, 20L, 30L },
                        new float[] { 0.1f, 0.2f, 0.3f }
                    );
                });
                masters.add(server);
                endpoints.add(new RedisEndpoint("127.0.0.1", server.port()));
            }

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "127.0.0.1",
                    endpoints.get(0).port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    2,
                    128,
                    true,
                    TimeValue.timeValueSeconds(60),
                    false,
                    RedisReadFrom.MASTER,
                    RedisClusterSearchMode.COORDINATOR,
                    false,
                    "",
                    List.of(),
                    List.of(),
                    null,
                    null
                )
            ) {
                assertThat(client.clusterSearchMode(), equalTo(RedisClusterSearchMode.COORDINATOR));

                // 9 queries -> exact 1 FT.SEARCH per query, evenly round-robined (3 per master, zero N^2 amplification)
                for (int q = 0; q < 9; q++) {
                    RedisHitList hits = searchSync(client, 2);
                    assertThat(hits.size(), equalTo(2));
                    RedisHitList sorted = HitGatherer.sortByScoreDesc(hits);
                    assertArrayEquals(new long[] { 10L, 20L }, sorted.ids());
                }
                assertThat(clusterSlotsCalls.get(), equalTo(1));
                for (int m = 0; m < numMasters; m++) {
                    assertThat("master " + m + " should coordinate 3 of 9 queries", ftSearchCalls[m].get(), equalTo(3));
                }

                // Dynamic switch to SCATTER -> 1 query fans out to all 3 masters
                client.updateClusterSearchMode(RedisClusterSearchMode.SCATTER);
                assertThat(client.clusterSearchMode(), equalTo(RedisClusterSearchMode.SCATTER));
                searchSync(client, 2);
                for (int m = 0; m < numMasters; m++) {
                    assertThat("scatter mode should hit every master", ftSearchCalls[m].get(), equalTo(4));
                }

                // Dynamic switch back to COORDINATOR -> 1 query hits only 1 master
                client.updateClusterSearchMode(RedisClusterSearchMode.COORDINATOR);
                searchSync(client, 2);
                int total = ftSearchCalls[0].get() + ftSearchCalls[1].get() + ftSearchCalls[2].get();
                assertThat("coordinator mode should send exactly 1 FT.SEARCH", total, equalTo(13));
            }
        } finally {
            closeAll(masters);
            terminate(executor);
        }
    }

    public void testClusterCoordinatorModeFailoverAndNoRetryOnQueryError() throws Exception {
        final int numMasters = 3;
        List<MockRedisServer> masters = new ArrayList<>(numMasters);
        List<RedisEndpoint> endpoints = new ArrayList<>(numMasters);
        AtomicInteger clusterSlotsCalls = new AtomicInteger();
        AtomicInteger[] ftSearchCalls = new AtomicInteger[numMasters];
        ExecutorService executor = Executors.newFixedThreadPool(4);

        try {
            for (int m = 0; m < numMasters; m++) {
                final int idx = m;
                ftSearchCalls[idx] = new AtomicInteger();
                MockRedisServer server = new MockRedisServer(args -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("CLUSTER".equals(cmd)) {
                        clusterSlotsCalls.incrementAndGet();
                        return MockRedisServer.encodeClusterSlotsReply(endpoints, true);
                    }
                    ftSearchCalls[idx].incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 100L + idx }, new float[] { 0.1f });
                });
                masters.add(server);
                endpoints.add(new RedisEndpoint("127.0.0.1", server.port()));
            }

            // Master 0 returns transient CLUSTERDOWN -> coordinator mode should fail over to Master 1 transparently!
            masters.get(0).setHandler(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("CLUSTER".equals(cmd)) {
                    clusterSlotsCalls.incrementAndGet();
                    return MockRedisServer.encodeClusterSlotsReply(endpoints, true);
                }
                ftSearchCalls[0].incrementAndGet();
                return MockRedisServer.errorReply("CLUSTERDOWN The cluster is down");
            });

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "127.0.0.1",
                    endpoints.get(0).port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    2,
                    128,
                    true,
                    TimeValue.timeValueSeconds(60),
                    false,
                    RedisReadFrom.MASTER,
                    RedisClusterSearchMode.COORDINATOR,
                    false,
                    "",
                    List.of(),
                    List.of(),
                    null,
                    null
                )
            ) {
                RedisHitList hits = searchSync(client, 5);
                assertThat(hits.size(), equalTo(1));
                assertThat("should fail over from master 0 to master 1", hits.ids()[0], equalTo(101L));
                assertThat(ftSearchCalls[0].get(), equalTo(1));
                assertThat(ftSearchCalls[1].get(), equalTo(1));
                assertThat(ftSearchCalls[2].get(), equalTo(0));

                // Deterministic user query error on next round-robin target (master 1) must NOT fail over to master 2
                masters.get(1).setHandler(args -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("CLUSTER".equals(cmd)) {
                        clusterSlotsCalls.incrementAndGet();
                        return MockRedisServer.encodeClusterSlotsReply(endpoints, true);
                    }
                    ftSearchCalls[1].incrementAndGet();
                    return MockRedisServer.errorReply("Unknown index name");
                });
                Exception err = searchExpectFailure(client, 5);
                assertTrue(err.getMessage().contains("Unknown index name"));
                assertThat("must not retry non-topology error on master 2", ftSearchCalls[2].get(), equalTo(0));
            }
        } finally {
            closeAll(masters);
            terminate(executor);
        }
    }

    public void testClusterCoordinatorModeHonorsReadFromReplicaPreferred() throws Exception {
        final int numShards = 3;
        List<MockRedisServer> masters = new ArrayList<>(numShards);
        List<MockRedisServer> replicas = new ArrayList<>(numShards);
        List<ClusterShard> shards = new ArrayList<>(numShards);
        AtomicInteger masterSearchCalls = new AtomicInteger();
        AtomicInteger[] replicaSearchCalls = new AtomicInteger[numShards];
        ExecutorService executor = Executors.newFixedThreadPool(4);

        try {
            for (int s = 0; s < numShards; s++) {
                final int idx = s;
                replicaSearchCalls[idx] = new AtomicInteger();
                MockRedisServer master = new MockRedisServer(args -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("CLUSTER".equals(cmd)) {
                        return MockRedisServer.encodeClusterShardsReply(shards);
                    }
                    masterSearchCalls.incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 900L + idx }, new float[] { 0.5f });
                });
                MockRedisServer replica = new MockRedisServer((ctx, args) -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("READONLY".equals(cmd)) {
                        ctx.readOnly = true;
                        return MockRedisServer.simpleOk();
                    }
                    if (ctx.readOnly == false) {
                        return MockRedisServer.errorReply("MOVED 0 127.0.0.1:6379");
                    }
                    replicaSearchCalls[idx].incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 500L + idx }, new float[] { 0.1f });
                });
                masters.add(master);
                replicas.add(replica);
                shards.add(
                    new ClusterShard(new RedisEndpoint("127.0.0.1", master.port()), List.of(new RedisEndpoint("127.0.0.1", replica.port())))
                );
            }

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "127.0.0.1",
                    shards.get(0).master().port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    2,
                    128,
                    true,
                    TimeValue.timeValueSeconds(60),
                    false,
                    RedisReadFrom.REPLICA_PREFERRED,
                    RedisClusterSearchMode.COORDINATOR,
                    false,
                    "",
                    List.of(),
                    List.of(),
                    null,
                    null
                )
            ) {
                for (int q = 0; q < 6; q++) {
                    RedisHitList hits = searchSync(client, 5);
                    assertThat(hits.size(), equalTo(1));
                }
                assertThat("masters must not receive FT.SEARCH when replicas exist", masterSearchCalls.get(), equalTo(0));
                for (int s = 0; s < numShards; s++) {
                    assertThat("replica " + s + " should coordinate 2 of 6 queries", replicaSearchCalls[s].get(), equalTo(2));
                }
            }
        } finally {
            closeAll(replicas);
            closeAll(masters);
            terminate(executor);
        }
    }

    public void testStaticMultiNodeCoordinatorModeRoundRobinAndFailover() throws Exception {
        final int numNodes = 3;
        List<MockRedisServer> nodes = new ArrayList<>(numNodes);
        List<String> specs = new ArrayList<>(numNodes);
        AtomicInteger[] calls = new AtomicInteger[numNodes];
        ExecutorService executor = Executors.newFixedThreadPool(4);

        try {
            for (int i = 0; i < numNodes; i++) {
                final int idx = i;
                calls[idx] = new AtomicInteger();
                MockRedisServer server = new MockRedisServer(args -> {
                    calls[idx].incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 700L + idx }, new float[] { 0.2f });
                });
                nodes.add(server);
                specs.add("127.0.0.1:" + server.port());
            }

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "127.0.0.1",
                    6379,
                    specs,
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    2,
                    128,
                    false,
                    TimeValue.timeValueSeconds(30),
                    false,
                    RedisReadFrom.MASTER,
                    RedisClusterSearchMode.COORDINATOR,
                    false,
                    "",
                    List.of(),
                    List.of(),
                    null,
                    null
                )
            ) {
                for (int q = 0; q < 6; q++) {
                    RedisHitList hits = searchSync(client, 5);
                    assertThat(hits.size(), equalTo(1));
                }
                for (int i = 0; i < numNodes; i++) {
                    assertThat(calls[i].get(), equalTo(2));
                }

                // Close node 0 -> next query starting at node 0 fails over to node 1 seamlessly
                nodes.get(0).close();
                RedisHitList failoverHits = searchSync(client, 5);
                assertThat(failoverHits.size(), equalTo(1));
                assertThat(failoverHits.ids()[0], equalTo(701L));
            }
        } finally {
            closeAll(nodes);
            terminate(executor);
        }
    }

    public void testClusterSearchModeSettingValidation() {
        assertThat(RedisClusterSearchMode.fromString("scatter"), equalTo(RedisClusterSearchMode.SCATTER));
        assertThat(RedisClusterSearchMode.fromString("COORDINATOR"), equalTo(RedisClusterSearchMode.COORDINATOR));
        expectThrows(IllegalArgumentException.class, () -> RedisClusterSearchMode.fromString(null));
        expectThrows(IllegalArgumentException.class, () -> RedisClusterSearchMode.fromString("invalid"));
        assertThat(RedisKnnSettings.CLUSTER_SEARCH_MODE.get(Settings.EMPTY), equalTo(RedisClusterSearchMode.SCATTER));
        assertThat(
            RedisKnnSettings.CLUSTER_SEARCH_MODE.get(Settings.builder().put("redis_knn.cluster.search_mode", "coordinator").build()),
            equalTo(RedisClusterSearchMode.COORDINATOR)
        );
    }

    public void testSingleflightDiscoveryPreservesPerUserThreadContextIsolation() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        AtomicReference<RedisEndpoint> masterEp = new AtomicReference<>();
        CountDownLatch discoveryStarted = new CountDownLatch(1);
        CountDownLatch releaseDiscovery = new CountDownLatch(1);

        try (MockRedisServer master = new MockRedisServer(args -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            if ("CLUSTER".equals(cmd)) {
                discoveryStarted.countDown();
                try {
                    releaseDiscovery.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return MockRedisServer.encodeClusterSlotsReply(List.of(masterEp.get()), false);
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 42L }, new float[] { 0.1f });
        })) {
            masterEp.set(new RedisEndpoint("127.0.0.1", master.port()));
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    threadContext,
                    "127.0.0.1",
                    master.port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    2,
                    128,
                    true,
                    TimeValue.timeValueSeconds(60),
                    false,
                    RedisReadFrom.MASTER,
                    RedisClusterSearchMode.COORDINATOR,
                    false,
                    "",
                    List.of(),
                    List.of(),
                    null,
                    null
                )
            ) {
                CountDownLatch done = new CountDownLatch(2);
                AtomicReference<String> aliceObservedUser = new AtomicReference<>();
                AtomicReference<String> bobObservedUser = new AtomicReference<>();
                AtomicReference<Throwable> err = new AtomicReference<>();

                // User A triggers cold CLUSTER SLOTS discovery
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    threadContext.putHeader("x-user", "alice");
                    client.searchKnn("idx", "emb", new float[] { 0.1f }, "ext_id", 5, "*", DistanceMetric.COSINE, new ActionListener<>() {
                        @Override
                        public void onResponse(RedisHitList hits) {
                            aliceObservedUser.set(threadContext.getHeader("x-user"));
                            threadContext.addResponseHeader("X-Test-Owner", "alice");
                            done.countDown();
                        }

                        @Override
                        public void onFailure(Exception e) {
                            err.compareAndSet(null, e);
                            done.countDown();
                        }
                    });
                }

                assertTrue("discovery must start", discoveryStarted.await(5, TimeUnit.SECONDS));

                // User B coalesces onto the in-flight singleflight discoveryWaiters list
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    threadContext.putHeader("x-user", "bob");
                    client.searchKnn("idx", "emb", new float[] { 0.1f }, "ext_id", 5, "*", DistanceMetric.COSINE, new ActionListener<>() {
                        @Override
                        public void onResponse(RedisHitList hits) {
                            bobObservedUser.set(threadContext.getHeader("x-user"));
                            if (threadContext.getResponseHeaders().containsKey("X-Test-Owner")) {
                                err.compareAndSet(null, new AssertionError("Leaked Alice's response header into Bob!"));
                            }
                            done.countDown();
                        }

                        @Override
                        public void onFailure(Exception e) {
                            err.compareAndSet(null, e);
                            done.countDown();
                        }
                    });
                }

                releaseDiscovery.countDown();
                assertTrue("both concurrent callers must complete", done.await(5, TimeUnit.SECONDS));
                if (err.get() != null) {
                    throw new AssertionError("ThreadContext isolation failed", err.get());
                }
                assertThat(aliceObservedUser.get(), equalTo("alice"));
                assertThat(bobObservedUser.get(), equalTo("bob"));
            }
        } finally {
            releaseDiscovery.countDown();
            terminate(executor);
        }
    }

    public void testClusterCoordinatorModeFailsOverOnHungNode() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<MockRedisServer> masters = new ArrayList<>(2);
        List<RedisEndpoint> endpoints = new ArrayList<>(2);
        AtomicInteger hungSearches = new AtomicInteger();
        AtomicInteger healthySearches = new AtomicInteger();

        try {
            // Master 0 responds to CLUSTER SLOTS but hangs forever on FT.SEARCH (simulating blackholed/hung coordinator)
            MockRedisServer hungMaster = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("CLUSTER".equals(cmd)) {
                    return MockRedisServer.encodeClusterSlotsReply(endpoints, true);
                }
                hungSearches.incrementAndGet();
                try {
                    Thread.sleep(5_000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 999L }, new float[] { 0.9f });
            });
            MockRedisServer healthyMaster = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("CLUSTER".equals(cmd)) {
                    return MockRedisServer.encodeClusterSlotsReply(endpoints, true);
                }
                healthySearches.incrementAndGet();
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 777L }, new float[] { 0.05f });
            });
            masters.add(hungMaster);
            masters.add(healthyMaster);
            endpoints.add(new RedisEndpoint("127.0.0.1", hungMaster.port()));
            endpoints.add(new RedisEndpoint("127.0.0.1", healthyMaster.port()));

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "127.0.0.1",
                    endpoints.get(0).port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueMillis(250),
                    4,
                    2,
                    128,
                    true,
                    TimeValue.timeValueSeconds(60),
                    false,
                    RedisReadFrom.MASTER,
                    RedisClusterSearchMode.COORDINATOR,
                    false,
                    "",
                    List.of(),
                    List.of(),
                    null,
                    null
                )
            ) {
                RedisHitList hits = searchSync(client, 5);
                assertThat(hits.size(), equalTo(1));
                assertThat("must fail over from hung master 0 to healthy master 1", hits.ids()[0], equalTo(777L));
                assertThat(hungSearches.get(), equalTo(1));
                assertThat(healthySearches.get(), equalTo(1));
            }
        } finally {
            closeAll(masters);
            terminate(executor);
        }
    }

    public void testClusterCoordinatorModeEvenShardsReadFromAnyHitsAllReplicasNoAliasing() throws Exception {
        final int numShards = 2; // Even shard count previously caused lockstep modulo aliasing with 1 replica/shard
        List<MockRedisServer> masters = new ArrayList<>(numShards);
        List<MockRedisServer> replicas = new ArrayList<>(numShards);
        List<ClusterShard> shards = new ArrayList<>(numShards);
        AtomicInteger[] masterCalls = new AtomicInteger[] { new AtomicInteger(), new AtomicInteger() };
        AtomicInteger[] replicaCalls = new AtomicInteger[] { new AtomicInteger(), new AtomicInteger() };
        ExecutorService executor = Executors.newFixedThreadPool(4);

        try {
            for (int s = 0; s < numShards; s++) {
                final int idx = s;
                MockRedisServer master = new MockRedisServer(args -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("CLUSTER".equals(cmd)) {
                        return MockRedisServer.encodeClusterShardsReply(shards);
                    }
                    masterCalls[idx].incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 100L + idx }, new float[] { 0.1f });
                });
                MockRedisServer replica = new MockRedisServer((ctx, args) -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("READONLY".equals(cmd)) {
                        ctx.readOnly = true;
                        return MockRedisServer.simpleOk();
                    }
                    if (ctx.readOnly == false) {
                        return MockRedisServer.errorReply("MOVED 0 127.0.0.1:6379");
                    }
                    replicaCalls[idx].incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 200L + idx }, new float[] { 0.1f });
                });
                masters.add(master);
                replicas.add(replica);
                shards.add(
                    new ClusterShard(new RedisEndpoint("127.0.0.1", master.port()), List.of(new RedisEndpoint("127.0.0.1", replica.port())))
                );
            }

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "127.0.0.1",
                    shards.get(0).master().port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    2,
                    128,
                    true,
                    TimeValue.timeValueSeconds(60),
                    false,
                    RedisReadFrom.ANY,
                    RedisClusterSearchMode.COORDINATOR,
                    false,
                    "",
                    List.of(),
                    List.of(),
                    null,
                    null
                )
            ) {
                for (int q = 0; q < 8; q++) {
                    RedisHitList hits = searchSync(client, 5);
                    assertThat(hits.size(), equalTo(1));
                }
                for (int s = 0; s < numShards; s++) {
                    assertThat("master " + s + " must coordinate 2 of 8 queries", masterCalls[s].get(), equalTo(2));
                    assertThat("replica " + s + " must coordinate 2 of 8 queries", replicaCalls[s].get(), equalTo(2));
                }
            }
        } finally {
            closeAll(replicas);
            closeAll(masters);
            terminate(executor);
        }
    }

    public void testConnectionHandshakeTimeoutNotWedgedUnderContinuousTraffic() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        AtomicBoolean stallAuth = new AtomicBoolean(true);

        try (
            MockRedisServer server = new MockRedisServer((ctx, args) -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("AUTH".equals(cmd)) {
                    if (stallAuth.get()) {
                        try {
                            Thread.sleep(5_000L);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    ctx.authenticated = true;
                    return MockRedisServer.simpleOk();
                }
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 555L }, new float[] { 0.1f });
            });
            SecureString pass = new SecureString("secret".toCharArray());
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                null,
                "127.0.0.1",
                server.port(),
                List.of(),
                null,
                pass,
                TimeValue.timeValueMillis(80),
                2,
                1,
                128,
                false,
                TimeValue.timeValueSeconds(30),
                false,
                RedisReadFrom.MASTER,
                RedisClusterSearchMode.SCATTER,
                false,
                "",
                List.of(),
                List.of(),
                null,
                null
            )
        ) {
            // Submit overlapping traffic while AUTH handshake is hung so pendingWrite never becomes empty.
            CountDownLatch firstDone = new CountDownLatch(1);
            CountDownLatch secondDone = new CountDownLatch(1);
            AtomicReference<Exception> firstErr = new AtomicReference<>();
            client.searchKnn("idx", "emb", new float[] { 0.1f }, "ext_id", 5, "*", DistanceMetric.COSINE, new ActionListener<>() {
                @Override
                public void onResponse(RedisHitList hits) {
                    firstDone.countDown();
                }

                @Override
                public void onFailure(Exception e) {
                    firstErr.set(e);
                    firstDone.countDown();
                }
            });
            Thread.sleep(25L);
            client.searchKnn("idx", "emb", new float[] { 0.1f }, "ext_id", 5, "*", DistanceMetric.COSINE, new ActionListener<>() {
                @Override
                public void onResponse(RedisHitList hits) {
                    secondDone.countDown();
                }

                @Override
                public void onFailure(Exception e) {
                    secondDone.countDown();
                }
            });

            assertTrue(firstDone.await(2, TimeUnit.SECONDS));
            assertTrue(secondDone.await(2, TimeUnit.SECONDS));
            assertNotNull("hung AUTH handshake must fail with timeout", firstErr.get());

            // Now un-stall AUTH and verify the channel reset cleanly and immediately succeeds on a new connection
            stallAuth.set(false);
            client.updateTimeout(TimeValue.timeValueSeconds(2));
            RedisHitList recovered = searchSync(client, 5);
            assertThat(recovered.size(), equalTo(1));
            assertThat(recovered.ids()[0], equalTo(555L));
        } finally {
            terminate(executor);
        }
    }

    public void testParseIpLiteralStrictAndTopologyErrorClassification() {
        assertNotNull(RedisEventLoop.parseIpLiteral("127.0.0.1"));
        assertNotNull(RedisEventLoop.parseIpLiteral("::1"));
        assertNotNull(RedisEventLoop.parseIpLiteral("2001:db8::1"));
        assertNotNull(RedisEventLoop.parseIpLiteral("::ffff:127.0.0.1"));
        assertThat(RedisEventLoop.parseIpLiteral("127.0.0.1"), equalTo(InetAddress.getLoopbackAddress()));

        // Malformed IPv6/IPv4 strings and hostnames must return null so selector thread never calls blocking DNS
        assertNull(RedisEventLoop.parseIpLiteral(":::"));
        assertNull(RedisEventLoop.parseIpLiteral("dead:beef"));
        assertNull(RedisEventLoop.parseIpLiteral("1:2:3:4:5:6:7:8:9"));
        assertNull(RedisEventLoop.parseIpLiteral("10.0.0.999"));
        assertNull(RedisEventLoop.parseIpLiteral("010.0.0.1"));
        assertNull(RedisEventLoop.parseIpLiteral("fe80::1%eth0"));
        assertNull(RedisEventLoop.parseIpLiteral("::\uFF11"));
        assertNull(RedisEventLoop.parseIpLiteral("redis-1.internal"));

        // Prefix-based topology error classification
        assertTrue(AsyncRedisKnnClient.isTopologyTriggeringError(new Resp2Codec.RedisProtocolException("Redis returned error: MASTERDOWN Link down")));
        assertTrue(AsyncRedisKnnClient.isTopologyTriggeringError(new Resp2Codec.RedisProtocolException("Redis returned error: MOVED 123 10.0.0.2:6379")));
        assertFalse(
            "Substring in index name must not trigger spurious topology refresh",
            AsyncRedisKnnClient.isTopologyTriggeringError(
                new Resp2Codec.RedisProtocolException("Redis returned error: ERR Unknown index name my_loading_idx")
            )
        );
        assertFalse(AsyncRedisKnnClient.isTopologyTriggeringError(new RedisEventLoop.ClientClosedException("closed")));
        assertFalse(AsyncRedisKnnClient.isCoordinatorFailoverError(new RedisEventLoop.ClientClosedException("closed")));
        assertFalse(AsyncRedisKnnClient.isTopologyTriggeringError(new RedisEventLoop.PipelineSaturatedException("saturated")));
        assertTrue(AsyncRedisKnnClient.isCoordinatorFailoverError(new RedisEventLoop.PipelineSaturatedException("saturated")));
    }

    private static RedisHitList searchSync(AsyncRedisKnnClient client, int k) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<RedisHitList> result = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();
        client.searchKnn("vec_idx", "emb", new float[] { 0.1f, 0.2f }, "ext_id", k, "*", DistanceMetric.COSINE, new ActionListener<>() {
            @Override
            public void onResponse(RedisHitList hits) {
                result.set(hits);
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                error.set(e);
                latch.countDown();
            }
        });
        assertTrue("timed out waiting for scatter-gather callback", latch.await(5, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw error.get();
        }
        return result.get();
    }

    private static Exception searchExpectFailure(AsyncRedisKnnClient client, int k) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();
        client.searchKnn("vec_idx", "emb", new float[] { 0.1f, 0.2f }, "ext_id", k, "*", DistanceMetric.COSINE, new ActionListener<>() {
            @Override
            public void onResponse(RedisHitList hits) {
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                error.set(e);
                latch.countDown();
            }
        });
        assertTrue("timed out waiting for failure callback", latch.await(5, TimeUnit.SECONDS));
        assertNotNull("expected failure", error.get());
        return error.get();
    }

    private static void closeAll(List<MockRedisServer> servers) throws IOException {
        for (MockRedisServer s : servers) {
            s.close();
        }
    }
}
