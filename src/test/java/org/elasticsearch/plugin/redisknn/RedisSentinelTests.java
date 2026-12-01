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
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;

/**
 * Tests Redis Sentinel discovery, separate Sentinel vs data-node authentication,
 * replica reads without cluster {@code READONLY}, unhealthy replica filtering,
 * Sentinel failover, master failover, and multi-shard Sentinel scatter-gather.
 */
public class RedisSentinelTests extends ESTestCase {

    public void testSentinelMasterDiscoveryAndFailover() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<MockRedisServer> servers = new ArrayList<>();
        AtomicReference<RedisEndpoint> activeMasterRef = new AtomicReference<>();

        try {
            MockRedisServer oldMaster = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 101L }, new float[] { 0.2f })
            );
            MockRedisServer newMaster = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 202L }, new float[] { 0.1f })
            );
            servers.add(oldMaster);
            servers.add(newMaster);
            activeMasterRef.set(new RedisEndpoint("127.0.0.1", oldMaster.port()));

            MockRedisServer sentinel = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("SENTINEL".equals(cmd) && "GET-MASTER-ADDR-BY-NAME".equals(new String(args.get(1), StandardCharsets.US_ASCII))) {
                    String masterName = new String(args.get(2), StandardCharsets.UTF_8);
                    if ("mymaster".equals(masterName)) {
                        return MockRedisServer.encodeSentinelMasterAddrReply(activeMasterRef.get());
                    }
                    return "*-1\r\n".getBytes(StandardCharsets.US_ASCII);
                }
                return MockRedisServer.errorReply("ERR unexpected command");
            });
            servers.add(sentinel);

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(2),
                    4,
                    false,
                    TimeValue.timeValueSeconds(60),
                    true,
                    RedisReadFrom.MASTER,
                    true,
                    "mymaster",
                    List.of(),
                    List.of("127.0.0.1:" + sentinel.port()),
                    null,
                    null
                )
            ) {
                RedisHitList first = searchSync(client, 5);
                assertThat(first.size(), equalTo(1));
                assertThat(first.ids()[0], equalTo(101L));

                // Simulate failover: oldMaster goes down and Sentinel promotes newMaster
                oldMaster.close();
                activeMasterRef.set(new RedisEndpoint("127.0.0.1", newMaster.port()));

                // First call hits dead oldMaster -> fails and marks topology dirty
                expectSearchFailure(client, 5);

                // Next call re-queries Sentinel and routes to newMaster!
                RedisHitList afterFailover = searchSync(client, 5);
                assertThat(afterFailover.size(), equalTo(1));
                assertThat(afterFailover.ids()[0], equalTo(202L));
            }
        } finally {
            closeAll(servers);
            terminate(executor);
        }
    }

    public void testSentinelReplicaReadsSeparateAuthAndNoClusterReadOnly() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<MockRedisServer> servers = new ArrayList<>();
        AtomicBoolean sentinelAuthed = new AtomicBoolean(false);
        AtomicBoolean replicaAuthed = new AtomicBoolean(false);
        AtomicInteger unexpectedReadOnlyCalls = new AtomicInteger();
        AtomicInteger masterSearchCalls = new AtomicInteger();
        AtomicInteger healthyReplicaSearchCalls = new AtomicInteger();
        AtomicInteger downReplicaSearchCalls = new AtomicInteger();

        try {
            MockRedisServer master = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("AUTH".equals(cmd)) {
                    return MockRedisServer.simpleOk();
                }
                masterSearchCalls.incrementAndGet();
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1L }, new float[] { 0.5f });
            });

            MockRedisServer healthyReplica = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("AUTH".equals(cmd)) {
                    if (args.size() == 3
                        && "data_user".equals(new String(args.get(1), StandardCharsets.UTF_8))
                        && "data_pass".equals(new String(args.get(2), StandardCharsets.UTF_8))) {
                        replicaAuthed.set(true);
                        return MockRedisServer.simpleOk();
                    }
                    return MockRedisServer.errorReply("WRONGPASS invalid data credentials");
                }
                if (replicaAuthed.get() == false) {
                    return MockRedisServer.errorReply("NOAUTH Authentication required.");
                }
                if ("READONLY".equals(cmd)) {
                    unexpectedReadOnlyCalls.incrementAndGet();
                    return MockRedisServer.errorReply("ERR This instance has cluster support disabled");
                }
                healthyReplicaSearchCalls.incrementAndGet();
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 555L }, new float[] { 0.1f });
            });

            MockRedisServer downReplica = new MockRedisServer(args -> {
                downReplicaSearchCalls.incrementAndGet();
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 999L }, new float[] { 0.0f });
            });

            servers.add(master);
            servers.add(healthyReplica);
            servers.add(downReplica);

            RedisEndpoint masterEp = new RedisEndpoint("127.0.0.1", master.port());
            RedisEndpoint healthyRepEp = new RedisEndpoint("127.0.0.1", healthyReplica.port());
            RedisEndpoint downRepEp = new RedisEndpoint("127.0.0.1", downReplica.port());

            // Failing first sentinel (closes immediately on accept; zero port-reuse TOCTOU) + live second sentinel requiring its OWN
            // password
            MockRedisServer deadSentinel = new MockRedisServer(args -> MockRedisServer.simpleOk());
            deadSentinel.setCloseOnAccept(true);
            servers.add(deadSentinel);
            int deadSentinelPort = deadSentinel.port();

            MockRedisServer liveSentinel = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("AUTH".equals(cmd)) {
                    if (args.size() == 2 && "sentinel_secret".equals(new String(args.get(1), StandardCharsets.UTF_8))) {
                        sentinelAuthed.set(true);
                        return MockRedisServer.simpleOk();
                    }
                    return MockRedisServer.errorReply("WRONGPASS invalid sentinel password");
                }
                if (sentinelAuthed.get() == false) {
                    return MockRedisServer.errorReply("NOAUTH Authentication required.");
                }
                String sub = new String(args.get(1), StandardCharsets.US_ASCII);
                if ("GET-MASTER-ADDR-BY-NAME".equals(sub)) {
                    return MockRedisServer.encodeSentinelMasterAddrReply(masterEp);
                }
                if ("REPLICAS".equals(sub)) {
                    return MockRedisServer.encodeSentinelReplicasReply(
                        List.of(
                            new MockRedisServer.SentinelReplicaInfo(downRepEp, "s_down,slave,disconnected", "err"),
                            new MockRedisServer.SentinelReplicaInfo(healthyRepEp, "slave", "ok")
                        )
                    );
                }
                return MockRedisServer.errorReply("ERR unknown sentinel command");
            });
            servers.add(liveSentinel);

            try (
                SecureString dataUser = new SecureString("data_user".toCharArray());
                SecureString dataPass = new SecureString("data_pass".toCharArray());
                SecureString sentinelPass = new SecureString("sentinel_secret".toCharArray());
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    dataUser,
                    dataPass,
                    TimeValue.timeValueSeconds(3),
                    4,
                    false,
                    TimeValue.timeValueSeconds(60),
                    true,
                    RedisReadFrom.REPLICA_PREFERRED,
                    true,
                    "mymaster",
                    List.of(),
                    List.of("127.0.0.1:" + deadSentinelPort, "127.0.0.1:" + liveSentinel.port()),
                    null,
                    sentinelPass
                )
            ) {
                RedisHitList hits = searchSync(client, 5);
                assertThat(hits.size(), equalTo(1));
                assertThat(hits.ids()[0], equalTo(555L));
                assertTrue(sentinelAuthed.get());
                assertTrue(replicaAuthed.get());
                assertThat("Sentinel replicas must NEVER receive cluster READONLY", unexpectedReadOnlyCalls.get(), equalTo(0));
                assertThat("Master must not receive FT.SEARCH when healthy replica exists", masterSearchCalls.get(), equalTo(0));
                assertThat("s_down replica must never be queried", downReplicaSearchCalls.get(), equalTo(0));
                assertThat(healthyReplicaSearchCalls.get(), equalTo(1));
            }
        } finally {
            closeAll(servers);
            terminate(executor);
        }
    }

    public void testMultiShardSentinelScatterGatherAndMutualExclusionValidation() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<MockRedisServer> servers = new ArrayList<>();
        Map<String, RedisEndpoint> shardMasters = new ConcurrentHashMap<>();

        // Mutual exclusion check: cluster.enabled and sentinel.enabled cannot both be true
        expectThrows(
            IllegalArgumentException.class,
            () -> new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                6379,
                List.of(),
                null,
                null,
                TimeValue.timeValueSeconds(1),
                2,
                true,
                TimeValue.timeValueSeconds(30),
                true,
                RedisReadFrom.MASTER,
                true,
                "mymaster",
                List.of(),
                List.of(),
                null,
                null
            )
        );

        try {
            List<String> masterNames = List.of("shard-0", "shard-1", "shard-2", "shard-3");
            for (int i = 0; i < masterNames.size(); i++) {
                final long extId = 4000L + i;
                final float dist = (4 - i) * 0.1f; // shard-3 best (0.1 -> cosine 0.95)
                MockRedisServer shard = new MockRedisServer(
                    args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { extId }, new float[] { dist })
                );
                servers.add(shard);
                shardMasters.put(masterNames.get(i), new RedisEndpoint("127.0.0.1", shard.port()));
            }

            MockRedisServer sentinel = new MockRedisServer(args -> {
                String masterName = new String(args.get(2), StandardCharsets.UTF_8);
                RedisEndpoint ep = shardMasters.get(masterName);
                return MockRedisServer.encodeSentinelMasterAddrReply(ep);
            });
            servers.add(sentinel);

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    false,
                    TimeValue.timeValueSeconds(60),
                    true,
                    RedisReadFrom.MASTER,
                    true,
                    "",
                    masterNames,
                    List.of("127.0.0.1:" + sentinel.port()),
                    null,
                    null
                )
            ) {
                RedisHitList gathered = searchSync(client, 2);
                assertThat(gathered.size(), equalTo(2));
                RedisHitList sorted = HitGatherer.sortByScoreDesc(gathered);
                assertArrayEquals(new long[] { 4003L, 4002L }, sorted.ids());
            }
        } finally {
            closeAll(servers);
            terminate(executor);
        }
    }

    public void testSentinelAutoDiscoversAllShardsAndReplicasViaSentinelMasters() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<MockRedisServer> servers = new ArrayList<>();
        try {
            final int numShards = 3;
            List<MockRedisServer.SentinelMasterEntry> masterEntries = new ArrayList<>(numShards);
            Map<String, List<MockRedisServer.SentinelReplicaInfo>> replicasByMaster = new HashMap<>();
            AtomicInteger[] masterCalls = new AtomicInteger[numShards];
            AtomicInteger[] replicaCalls = new AtomicInteger[numShards];
            AtomicInteger sentinelMastersCalls = new AtomicInteger();

            for (int i = 0; i < numShards; i++) {
                final int shardIdx = i;
                final String name = "shard-" + i;
                masterCalls[i] = new AtomicInteger();
                replicaCalls[i] = new AtomicInteger();

                MockRedisServer master = new MockRedisServer(args -> {
                    masterCalls[shardIdx].incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 5000L + shardIdx }, new float[] { 0.4f });
                });
                MockRedisServer replica = new MockRedisServer(args -> {
                    replicaCalls[shardIdx].incrementAndGet();
                    // Shard 2 has best score (dist=0.1), shard 1 second (0.2), shard 0 third (0.3)
                    return MockRedisServer.encodeFtSearchReply(
                        "ext_id",
                        new long[] { 6000L + shardIdx },
                        new float[] { 0.3f - 0.1f * shardIdx }
                    );
                });
                servers.add(master);
                servers.add(replica);
                masterEntries.add(new MockRedisServer.SentinelMasterEntry(name, new RedisEndpoint("127.0.0.1", master.port()), "master"));
                replicasByMaster.put(
                    name,
                    List.of(new MockRedisServer.SentinelReplicaInfo(new RedisEndpoint("127.0.0.1", replica.port()), "slave", "ok"))
                );
            }

            MockRedisServer sentinel = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                String sub = args.size() > 1 ? new String(args.get(1), StandardCharsets.US_ASCII) : "";
                if ("SENTINEL".equals(cmd) && "MASTERS".equals(sub)) {
                    sentinelMastersCalls.incrementAndGet();
                    return MockRedisServer.encodeSentinelMastersReply(masterEntries);
                }
                if ("SENTINEL".equals(cmd) && "REPLICAS".equals(sub)) {
                    String masterName = new String(args.get(2), StandardCharsets.UTF_8);
                    return MockRedisServer.encodeSentinelReplicasReply(replicasByMaster.getOrDefault(masterName, List.of()));
                }
                return MockRedisServer.errorReply("ERR unexpected command: " + cmd + " " + sub);
            });
            servers.add(sentinel);

            // Both sentinel.master and sentinel.masters are empty -> triggers SENTINEL MASTERS auto-discovery!
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    2,
                    128,
                    false,
                    TimeValue.timeValueSeconds(60),
                    false,
                    RedisReadFrom.REPLICA_PREFERRED,
                    true,
                    "",
                    List.of(),
                    List.of("127.0.0.1:" + sentinel.port()),
                    null,
                    null
                )
            ) {
                RedisHitList gathered = searchSync(client, 2);
                assertThat(sentinelMastersCalls.get(), equalTo(1));
                assertThat(gathered.size(), equalTo(2));
                RedisHitList sorted = HitGatherer.sortByScoreDesc(gathered);
                assertArrayEquals(new long[] { 6002L, 6001L }, sorted.ids());
                for (int i = 0; i < numShards; i++) {
                    assertThat("master " + i + " must not be queried with replica_preferred", masterCalls[i].get(), equalTo(0));
                    assertThat("replica " + i + " must receive parallel FT.SEARCH", replicaCalls[i].get(), equalTo(1));
                }
            }
        } finally {
            closeAll(servers);
            terminate(executor);
        }
    }

    public void testSentinelAutoDiscoveryRotatesOffPartitionedSentinelAndShortTtlOnFailover() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<MockRedisServer> servers = new ArrayList<>();
        try {
            MockRedisServer shard0 = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 7001L }, new float[] { 0.3f })
            );
            MockRedisServer shard1Old = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 7002L }, new float[] { 0.2f })
            );
            MockRedisServer shard1New = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 7099L }, new float[] { 0.05f })
            );
            servers.addAll(List.of(shard0, shard1Old, shard1New));
            final int shard0Port = shard0.port();
            final int shard1OldPort = shard1Old.port();
            final int shard1NewPort = shard1New.port();

            // Sentinel 0 is partitioned and sees shard-1 as s_down; Sentinel 1 sees both healthy!
            AtomicBoolean failoverComplete = new AtomicBoolean(false);
            AtomicInteger sentinel0Calls = new AtomicInteger();
            AtomicInteger sentinel1Calls = new AtomicInteger();
            MockRedisServer sentinel0 = new MockRedisServer(args -> {
                sentinel0Calls.incrementAndGet();
                return MockRedisServer.encodeSentinelMastersReply(
                    List.of(
                        new MockRedisServer.SentinelMasterEntry("shard-0", new RedisEndpoint("127.0.0.1", shard0Port), "master"),
                        new MockRedisServer.SentinelMasterEntry(
                            "shard-1",
                            new RedisEndpoint("127.0.0.1", shard1OldPort),
                            "master,s_down"
                        )
                    )
                );
            });
            MockRedisServer sentinel1 = new MockRedisServer(args -> {
                sentinel1Calls.incrementAndGet();
                if (failoverComplete.get() == false) {
                    // Healthy shards, but shard-1 has failover_in_progress -> must cache with short 500ms TTL!
                    return MockRedisServer.encodeSentinelMastersReply(
                        List.of(
                            new MockRedisServer.SentinelMasterEntry("shard-0", new RedisEndpoint("127.0.0.1", shard0Port), "master"),
                            new MockRedisServer.SentinelMasterEntry(
                                "shard-1",
                                new RedisEndpoint("127.0.0.1", shard1OldPort),
                                "master,failover_in_progress"
                            )
                        )
                    );
                }
                return MockRedisServer.encodeSentinelMastersReply(
                    List.of(
                        new MockRedisServer.SentinelMasterEntry("shard-0", new RedisEndpoint("127.0.0.1", shard0Port), "master"),
                        new MockRedisServer.SentinelMasterEntry("shard-1", new RedisEndpoint("127.0.0.1", shard1NewPort), "master")
                    )
                );
            });
            servers.addAll(List.of(sentinel0, sentinel1));

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    2,
                    128,
                    false,
                    TimeValue.timeValueSeconds(60),
                    false, // allowPartialResults=false -> would fail if pinned to partitioned sentinel0!
                    RedisReadFrom.MASTER,
                    true,
                    "",
                    List.of(),
                    List.of("127.0.0.1:" + sentinel0.port(), "127.0.0.1:" + sentinel1.port()),
                    null,
                    null
                )
            ) {
                RedisHitList initial = searchSync(client, 5);
                assertThat("must rotate off partitioned sentinel0 to sentinel1", sentinel0Calls.get(), equalTo(1));
                assertThat("must query healthy sentinel1", sentinel1Calls.get(), equalTo(1));
                RedisHitList sortedInitial = HitGatherer.sortByScoreDesc(initial);
                assertArrayEquals(new long[] { 7002L, 7001L }, sortedInitial.ids());

                // Complete failover and wait past 500ms short TTL (much less than 60s normal TTL)
                failoverComplete.set(true);
                Thread.sleep(600L);
                RedisHitList refreshed = searchSync(client, 5);
                RedisHitList sortedRefreshed = HitGatherer.sortByScoreDesc(refreshed);
                assertArrayEquals(new long[] { 7099L, 7001L }, sortedRefreshed.ids());
            }

            // Also verify allowPartialResults=false fails cleanly when the ONLY Sentinel sees an unhealthy shard
            try (
                AsyncRedisKnnClient strictClient = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(2),
                    4,
                    2,
                    128,
                    false,
                    TimeValue.timeValueSeconds(60),
                    false,
                    RedisReadFrom.MASTER,
                    true,
                    "",
                    List.of(),
                    List.of("127.0.0.1:" + sentinel0.port()),
                    null,
                    null
                )
            ) {
                expectSearchFailure(strictClient, 5);
            }
        } finally {
            closeAll(servers);
            terminate(executor);
        }
    }

    public void testShardTargetedSentinelExecutionHonorsDeterministicOrderAndReplicaFallback() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<MockRedisServer> servers = new ArrayList<>();
        try {
            final int numShards = 3;
            AtomicInteger[] masterCalls = new AtomicInteger[numShards];
            AtomicInteger[] replicaCalls = new AtomicInteger[numShards];
            AtomicBoolean failReplica1 = new AtomicBoolean(false);
            AtomicBoolean shard1Down = new AtomicBoolean(false);
            int[] masterPorts = new int[numShards];
            int[] replicaPorts = new int[numShards];

            for (int i = 0; i < numShards; i++) {
                final int idx = i;
                masterCalls[i] = new AtomicInteger();
                replicaCalls[i] = new AtomicInteger();
                MockRedisServer master = new MockRedisServer(args -> {
                    masterCalls[idx].incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1000L + idx }, new float[] { 0.2f });
                });
                MockRedisServer replica = new MockRedisServer(args -> {
                    if (idx == 1 && failReplica1.get()) {
                        return MockRedisServer.errorReply("LOADING Redis is loading the dataset in memory");
                    }
                    replicaCalls[idx].incrementAndGet();
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 2000L + idx }, new float[] { 0.1f });
                });
                servers.add(master);
                servers.add(replica);
                masterPorts[i] = master.port();
                replicaPorts[i] = replica.port();
            }

            // Intentionally return SENTINEL MASTERS out of order (shard-2, shard-0, shard-1) to prove deterministic sorting!
            MockRedisServer sentinel = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                String sub = args.size() > 1 ? new String(args.get(1), StandardCharsets.US_ASCII) : "";
                if ("SENTINEL".equals(cmd) && "MASTERS".equals(sub)) {
                    String shard1Flags = shard1Down.get() ? "master,s_down" : "master";
                    return MockRedisServer.encodeSentinelMastersReply(
                        List.of(
                            new MockRedisServer.SentinelMasterEntry("shard-2", new RedisEndpoint("127.0.0.1", masterPorts[2]), "master"),
                            new MockRedisServer.SentinelMasterEntry("shard-0", new RedisEndpoint("127.0.0.1", masterPorts[0]), "master"),
                            new MockRedisServer.SentinelMasterEntry("shard-1", new RedisEndpoint("127.0.0.1", masterPorts[1]), shard1Flags)
                        )
                    );
                }
                if ("SENTINEL".equals(cmd) && "REPLICAS".equals(sub)) {
                    String name = new String(args.get(2), StandardCharsets.UTF_8);
                    int idx = Integer.parseInt(name.substring("shard-".length()));
                    return MockRedisServer.encodeSentinelReplicasReply(
                        List.of(new MockRedisServer.SentinelReplicaInfo(new RedisEndpoint("127.0.0.1", replicaPorts[idx]), "slave", "ok"))
                    );
                }
                return MockRedisServer.errorReply("ERR unexpected command");
            });
            servers.add(sentinel);

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    2,
                    128,
                    false,
                    TimeValue.timeValueMillis(200),
                    true, // allowPartialResults=true so shard-0 and shard-2 stay healthy when shard-1 is down
                    RedisReadFrom.REPLICA_PREFERRED,
                    true,
                    "",
                    List.of(),
                    List.of("127.0.0.1:" + sentinel.port()),
                    null,
                    null
                )
            ) {
                // 1. Targeted shard 0 queries ONLY shard-0 replica (zero scatter-gather!)
                RedisHitList hit0 = searchShardSync(client, 0, "vec_idx", 5);
                assertArrayEquals(new long[] { 2000L }, hit0.ids());
                assertThat(replicaCalls[0].get(), equalTo(1));
                assertThat(replicaCalls[1].get(), equalTo(0));
                assertThat(replicaCalls[2].get(), equalTo(0));
                assertThat(masterCalls[0].get() + masterCalls[1].get() + masterCalls[2].get(), equalTo(0));

                // 2. Targeted shard 2 queries ONLY shard-2 replica
                RedisHitList hit2 = searchShardSync(client, 2, "vec_idx", 5);
                assertArrayEquals(new long[] { 2002L }, hit2.ids());
                assertThat(replicaCalls[2].get(), equalTo(1));
                assertThat(replicaCalls[1].get(), equalTo(0));

                // 3. When shard-1 replica fails, REPLICA_PREFERRED falls back strictly to shard-1 master (never touching shard 0 or 2)
                failReplica1.set(true);
                RedisHitList hit1Fallback = searchShardSync(client, 1, "vec_idx", 5);
                assertArrayEquals(new long[] { 1001L }, hit1Fallback.ids());
                assertThat(masterCalls[1].get(), equalTo(1));
                assertThat(masterCalls[0].get(), equalTo(0));
                assertThat(masterCalls[2].get(), equalTo(0));

                // 4. When shard-1 goes s_down in Sentinel, shard-2 STILL maps to shard-2 (no index shift!) and shard-1 fails cleanly
                failReplica1.set(false);
                shard1Down.set(true);
                Thread.sleep(600L);
                RedisHitList stillShard2 = searchShardSync(client, 2, "vec_idx", 5);
                assertArrayEquals(new long[] { 2002L }, stillShard2.ids());
                expectShardSearchFailure(client, 1, "vec_idx", 5);
            }
        } finally {
            closeAll(servers);
            terminate(executor);
        }
    }

    private static RedisHitList searchShardSync(AsyncRedisKnnClient client, int shardId, String index, int k) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<RedisHitList> result = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();
        client.searchKnnForShard(
            shardId,
            index,
            "emb",
            new float[] { 0.1f, 0.2f },
            "ext_id",
            k,
            "*",
            DistanceMetric.COSINE,
            null,
            null,
            null,
            new ActionListener<>() {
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
            }
        );
        assertTrue("timed out waiting for shard search callback", latch.await(5, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw error.get();
        }
        return result.get();
    }

    private static void expectShardSearchFailure(AsyncRedisKnnClient client, int shardId, String index, int k) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();
        client.searchKnnForShard(
            shardId,
            index,
            "emb",
            new float[] { 0.1f, 0.2f },
            "ext_id",
            k,
            "*",
            DistanceMetric.COSINE,
            null,
            null,
            null,
            new ActionListener<>() {
                @Override
                public void onResponse(RedisHitList hits) {
                    latch.countDown();
                }

                @Override
                public void onFailure(Exception e) {
                    error.set(e);
                    latch.countDown();
                }
            }
        );
        assertTrue("timed out waiting for shard failure callback", latch.await(5, TimeUnit.SECONDS));
        assertNotNull("expected shard search failure", error.get());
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
        assertTrue("timed out waiting for sentinel search callback", latch.await(5, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw error.get();
        }
        return result.get();
    }

    private static void expectSearchFailure(AsyncRedisKnnClient client, int k) throws Exception {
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
        assertTrue("timed out waiting for sentinel failure callback", latch.await(5, TimeUnit.SECONDS));
        assertNotNull("expected search failure", error.get());
    }

    private static void closeAll(List<MockRedisServer> servers) throws IOException {
        for (MockRedisServer s : servers) {
            s.close();
        }
    }
}
