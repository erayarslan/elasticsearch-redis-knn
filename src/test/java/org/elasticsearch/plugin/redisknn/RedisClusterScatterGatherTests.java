/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.plugin.redisknn;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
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
