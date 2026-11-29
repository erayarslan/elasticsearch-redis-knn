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
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Verifies striped connection multiplexing, OS {@code writev} auto-pipelining,
 * singleflight cluster topology discovery, FIFO tombstone timeout isolation,
 * and pipeline backpressure.
 */
public class RedisMultiplexingAutoPipeliningTests extends ESTestCase {

    public void testSixtyFourConcurrentSearchesAutoPipelinedOverTwoChannels() throws Exception {
        final int concurrency = 64;
        final int channelsPerNode = 2;
        ExecutorService executor = Executors.newFixedThreadPool(2);

        try (
            // Echo back the query's index suffix as ext_id so any FIFO mismatch or cross-talk fails immediately!
            MockRedisServer server = new MockRedisServer(args -> {
                String idxName = new String(args.get(1), StandardCharsets.UTF_8); // "idx_<reqId>"
                long reqId = Long.parseLong(idxName.substring("idx_".length()));
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { reqId }, new float[] { 0.2f });
            });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                List.of(),
                null,
                null,
                TimeValue.timeValueSeconds(5),
                16,
                channelsPerNode,
                128,
                false,
                TimeValue.timeValueSeconds(30),
                true,
                RedisReadFrom.MASTER,
                false,
                "",
                List.of(),
                List.of(),
                null,
                null
            )
        ) {
            CountDownLatch latch = new CountDownLatch(concurrency);
            long[] receivedIds = new long[concurrency];
            AtomicReference<Exception> anyError = new AtomicReference<>();

            for (int i = 0; i < concurrency; i++) {
                final int reqId = i;
                client.searchKnn(
                    "idx_" + reqId,
                    "emb",
                    new float[] { 0.1f, 0.2f },
                    "ext_id",
                    5,
                    "*",
                    DistanceMetric.COSINE,
                    new ActionListener<>() {
                        @Override
                        public void onResponse(RedisHitList hits) {
                            receivedIds[reqId] = hits.size() == 1 ? hits.ids()[0] : -1L;
                            latch.countDown();
                        }

                        @Override
                        public void onFailure(Exception e) {
                            anyError.compareAndSet(null, e);
                            latch.countDown();
                        }
                    }
                );
            }

            assertTrue("timed out waiting for 64 auto-pipelined searches", latch.await(10, TimeUnit.SECONDS));
            assertNull("unexpected error: " + anyError.get(), anyError.get());
            for (int i = 0; i < concurrency; i++) {
                assertThat("FIFO reply mismatch for request " + i, receivedIds[i], equalTo((long) i));
            }
            assertThat(
                "64 concurrent searches must multiplex over at most " + channelsPerNode + " TCP connections",
                server.acceptedConnections(),
                lessThanOrEqualTo(channelsPerNode)
            );
        } finally {
            terminate(executor);
        }
    }

    public void testEightMasterConcurrentScatterGatherWithSingleflightDiscovery() throws Exception {
        final int numMasters = 8;
        final int concurrentSearches = 32;
        final int channelsPerNode = 2;
        List<MockRedisServer> masters = new ArrayList<>(numMasters);
        List<RedisEndpoint> endpoints = new ArrayList<>(numMasters);
        AtomicInteger clusterSlotsCount = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            for (int m = 0; m < numMasters; m++) {
                final int masterIdx = m;
                MockRedisServer server = new MockRedisServer(args -> {
                    String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                    if ("CLUSTER".equals(cmd)) {
                        clusterSlotsCount.incrementAndGet();
                        return MockRedisServer.encodeClusterSlotsReply(endpoints, false);
                    }
                    if ("MODULE".equals(cmd)) {
                        return MockRedisServer.encodeModuleListReply("search", 21012L);
                    }
                    String idxName = new String(args.get(1), StandardCharsets.UTF_8);
                    long reqId = Long.parseLong(idxName.substring("q_".length()));
                    long extId = reqId * 100L + masterIdx;
                    float dist = (numMasters - masterIdx) * 0.1f; // master 7 wins for every query
                    return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { extId }, new float[] { dist });
                });
                masters.add(server);
                endpoints.add(new RedisEndpoint("127.0.0.1", server.port()));
            }

            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    endpoints.get(0).port(),
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(5),
                    16,
                    channelsPerNode,
                    128,
                    true,
                    TimeValue.timeValueSeconds(60),
                    false,
                    RedisReadFrom.MASTER,
                    false,
                    "",
                    List.of(),
                    List.of(),
                    null,
                    null
                )
            ) {
                CountDownLatch latch = new CountDownLatch(concurrentSearches);
                long[] topIds = new long[concurrentSearches];
                AtomicReference<Exception> anyError = new AtomicReference<>();

                for (int i = 0; i < concurrentSearches; i++) {
                    final int reqId = i;
                    client.searchKnn(
                        "q_" + reqId,
                        "emb",
                        new float[] { 0.5f },
                        "ext_id",
                        3,
                        "*",
                        DistanceMetric.COSINE,
                        new ActionListener<>() {
                            @Override
                            public void onResponse(RedisHitList hits) {
                                RedisHitList sorted = HitGatherer.sortByScoreDesc(hits);
                                topIds[reqId] = sorted.size() == 3 ? sorted.ids()[0] : -1L;
                                latch.countDown();
                            }

                            @Override
                            public void onFailure(Exception e) {
                                anyError.compareAndSet(null, e);
                                latch.countDown();
                            }
                        }
                    );
                }

                assertTrue("timed out waiting for 32x8 scatter-gather", latch.await(10, TimeUnit.SECONDS));
                assertNull("unexpected error: " + anyError.get(), anyError.get());
                assertThat("Singleflight must coalesce cold discovery to 1 CLUSTER SLOTS call", clusterSlotsCount.get(), equalTo(1));

                for (int i = 0; i < concurrentSearches; i++) {
                    assertThat("top hit mismatch for search " + i, topIds[i], equalTo(i * 100L + 7));
                }
                for (int m = 0; m < numMasters; m++) {
                    assertThat(
                        "master " + m + " should use at most " + channelsPerNode + " multiplexed sockets",
                        masters.get(m).acceptedConnections(),
                        lessThanOrEqualTo(channelsPerNode)
                    );
                }
            }
        } finally {
            closeAll(masters);
            terminate(executor);
        }
    }

    public void testFifoTombstoneTimeoutIsolationKeepsPipelineAligned() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch slowReqArrived = new CountDownLatch(1);
        CountDownLatch releaseSlowReq = new CountDownLatch(1);
        try (MockRedisServer server = new MockRedisServer(args -> {
            String idx = new String(args.get(1), StandardCharsets.UTF_8);
            if ("slow_req".equals(idx)) {
                slowReqArrived.countDown();
                try {
                    releaseSlowReq.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 111L }, new float[] { 0.1f });
            }
            if ("fast_req_2".equals(idx)) {
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 222L }, new float[] { 0.1f });
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 333L }, new float[] { 0.1f });
        });
            // Single persistent multiplexed channel (channelsPerNode = 1); start with generous timeout for cold connect
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                List.of(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                1,
                1,
                32,
                false,
                TimeValue.timeValueSeconds(30),
                true,
                RedisReadFrom.MASTER,
                false,
                "",
                List.of(),
                List.of(),
                null,
                null
            )
        ) {
            // Warm the single connection first
            CountDownLatch warmLatch = new CountDownLatch(1);
            AtomicReference<RedisHitList> warmHits = new AtomicReference<>();
            AtomicReference<Exception> warmErr = new AtomicReference<>();
            client.searchKnn("warm", "emb", new float[] { 1.0f }, "ext_id", 1, "*", DistanceMetric.COSINE, ActionListener.wrap(h -> {
                warmHits.set(h);
                warmLatch.countDown();
            }, e -> {
                warmErr.set(e);
                warmLatch.countDown();
            }));
            assertTrue(warmLatch.await(3, TimeUnit.SECONDS));
            assertNull("Warmup request must not fail: " + warmErr.get(), warmErr.get());
            assertThat(warmHits.get().ids()[0], equalTo(333L));

            // Now tighten timeout to 70ms and send slow_req (server blocks until released -> times out as tombstone!)
            client.updateTimeout(TimeValue.timeValueMillis(70));
            CountDownLatch slowLatch = new CountDownLatch(1);
            AtomicReference<Exception> slowError = new AtomicReference<>();
            client.searchKnn(
                "slow_req",
                "emb",
                new float[] { 1.0f },
                "ext_id",
                1,
                "*",
                DistanceMetric.COSINE,
                ActionListener.wrap(h -> slowLatch.countDown(), e -> {
                    slowError.set(e);
                    slowLatch.countDown();
                })
            );
            assertTrue(slowReqArrived.await(3, TimeUnit.SECONDS));
            assertTrue(slowLatch.await(3, TimeUnit.SECONDS));
            assertThat(slowError.get(), instanceOf(TimeoutException.class));

            // Release slow_req's late reply (111L) and immediately send fast_req_2 on the SAME channel;
            // FIFO ordering guarantees 111L is discarded as a tombstone and fast_req_2 receives 222L!
            client.updateTimeout(TimeValue.timeValueSeconds(2));
            releaseSlowReq.countDown();
            CountDownLatch fastLatch = new CountDownLatch(1);
            AtomicReference<RedisHitList> fastHits = new AtomicReference<>();
            AtomicReference<Exception> fastErr = new AtomicReference<>();
            client.searchKnn("fast_req_2", "emb", new float[] { 1.0f }, "ext_id", 1, "*", DistanceMetric.COSINE, ActionListener.wrap(h -> {
                fastHits.set(h);
                fastLatch.countDown();
            }, e -> {
                fastErr.set(e);
                fastLatch.countDown();
            }));
            assertTrue(fastLatch.await(3, TimeUnit.SECONDS));
            assertNull(fastErr.get());
            assertThat(fastHits.get().ids()[0], equalTo(222L));
            assertThat("Pipeline stayed intact on the single TCP connection", server.acceptedConnections(), equalTo(1));
        } finally {
            releaseSlowReq.countDown();
            terminate(executor);
        }
    }

    public void testPipelineBackpressureRejectsExcessCommands() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch releaseServer = new CountDownLatch(1);

        try (MockRedisServer server = new MockRedisServer(args -> {
            try {
                releaseServer.await(3, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1L }, new float[] { 0.1f });
        });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                List.of(),
                null,
                null,
                TimeValue.timeValueSeconds(3),
                1,
                1,
                2, // maxInFlightPerChannel = 2
                false,
                TimeValue.timeValueSeconds(30),
                true,
                RedisReadFrom.MASTER,
                false,
                "",
                List.of(),
                List.of(),
                null,
                null
            )
        ) {
            CountDownLatch rejectedLatch = new CountDownLatch(1);
            AtomicInteger backpressureRejections = new AtomicInteger();
            CountDownLatch allDone = new CountDownLatch(6);

            for (int i = 0; i < 6; i++) {
                client.searchKnn(
                    "bp_" + i,
                    "emb",
                    new float[] { 1.0f },
                    "ext_id",
                    1,
                    "*",
                    DistanceMetric.COSINE,
                    ActionListener.wrap(h -> allDone.countDown(), e -> {
                        if (e.getMessage() != null && e.getMessage().contains("pipeline saturated")) {
                            backpressureRejections.incrementAndGet();
                            rejectedLatch.countDown();
                        }
                        allDone.countDown();
                    })
                );
            }

            assertTrue("expected immediate pipeline backpressure rejection", rejectedLatch.await(2, TimeUnit.SECONDS));
            assertThat(backpressureRejections.get(), greaterThan(0));
            releaseServer.countDown();
            assertTrue(allDone.await(5, TimeUnit.SECONDS));
        } finally {
            releaseServer.countDown();
            terminate(executor);
        }
    }

    public void testHostnameDnsCoalescingHandlesManyShardsWithoutSaturation() throws Exception {
        final int numShards = 6;
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<MockRedisServer> servers = new ArrayList<>(numShards);
        List<String> nodeSpecs = new ArrayList<>(numShards);
        try {
            for (int i = 0; i < numShards; i++) {
                final int shardIdx = i;
                MockRedisServer server = new MockRedisServer(
                    args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 100L + shardIdx }, new float[] { 0.1f + 0.01f * shardIdx })
                );
                servers.add(server);
                // Non-IP hostname forces async DNS lookup path + singleflight coalescing across all 6 shards
                nodeSpecs.add("localhost:" + server.port());
            }
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    null,
                    "localhost",
                    servers.get(0).port(),
                    nodeSpecs,
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    2,
                    128,
                    false,
                    TimeValue.timeValueSeconds(30),
                    false, // allowPartialResults=false -> every single shard must succeed with zero DNS saturation
                    RedisReadFrom.MASTER,
                    false,
                    "",
                    List.of(),
                    List.of(),
                    null,
                    null
                )
            ) {
                CountDownLatch latch = new CountDownLatch(1);
                AtomicReference<RedisHitList> hitsRef = new AtomicReference<>();
                AtomicReference<Exception> errRef = new AtomicReference<>();
                client.searchKnn("idx", "emb", new float[] { 1.0f }, "ext_id", numShards, "*", DistanceMetric.COSINE, ActionListener.wrap(h -> {
                    hitsRef.set(h);
                    latch.countDown();
                }, e -> {
                    errRef.set(e);
                    latch.countDown();
                }));
                assertTrue(latch.await(5, TimeUnit.SECONDS));
                assertNull("hostname DNS coalescing must not throw PipelineSaturatedException: " + errRef.get(), errRef.get());
                assertThat(hitsRef.get().size(), equalTo(numShards));
            }
        } finally {
            closeAll(servers);
            terminate(executor);
        }
    }

    public void testShortDeadlineRetryDoesNotAbortCoQueuedHandshake() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (
            MockRedisServer server = new MockRedisServer((ctx, args) -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("AUTH".equals(cmd)) {
                    try {
                        Thread.sleep(120L);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    ctx.authenticated = true;
                    return MockRedisServer.simpleOk();
                }
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 777L }, new float[] { 0.1f });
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
                TimeValue.timeValueMillis(40),
                1,
                1,
                128,
                false,
                TimeValue.timeValueSeconds(30),
                false,
                RedisReadFrom.MASTER,
                false,
                "",
                List.of(),
                List.of(),
                null,
                null
            )
        ) {
            // Request 1 starts TCP+AUTH with a tight 40ms timeout
            CountDownLatch shortDone = new CountDownLatch(1);
            AtomicReference<Exception> shortErr = new AtomicReference<>();
            client.searchKnn("idx", "emb", new float[] { 1.0f }, "ext_id", 1, "*", DistanceMetric.COSINE, ActionListener.wrap(
                h -> shortDone.countDown(),
                e -> {
                    shortErr.set(e);
                    shortDone.countDown();
                }
            ));
            // 10ms later, Request 2 joins the same in-progress handshake with a generous 2s budget
            Thread.sleep(10L);
            client.updateTimeout(TimeValue.timeValueSeconds(2));
            CountDownLatch longDone = new CountDownLatch(1);
            AtomicReference<RedisHitList> longHits = new AtomicReference<>();
            AtomicReference<Exception> longErr = new AtomicReference<>();
            client.searchKnn("idx", "emb", new float[] { 1.0f }, "ext_id", 1, "*", DistanceMetric.COSINE, ActionListener.wrap(
                h -> {
                    longHits.set(h);
                    longDone.countDown();
                },
                e -> {
                    longErr.set(e);
                    longDone.countDown();
                }
            ));

            assertTrue(shortDone.await(3, TimeUnit.SECONDS));
            assertTrue(longDone.await(3, TimeUnit.SECONDS));
            assertThat("tight-budget request must time out individually", shortErr.get(), instanceOf(TimeoutException.class));
            assertNull("co-queued normal-budget request must succeed without handshake abort: " + longErr.get(), longErr.get());
            assertThat(longHits.get().ids()[0], equalTo(777L));
            assertThat("handshake must not have been torn down prematurely", server.acceptedConnections(), equalTo(1));
        } finally {
            terminate(executor);
        }
    }

    public void testBoundedDnsWorkerCapPreventsCallbackStarvationAndPrunesExpiredQueuedLookups() throws Exception {
        // Verify worker-pool DNS concurrency cap leaves callback threads free across all pool sizes
        assertThat(RedisEventLoop.computeMaxConcurrentDnsHosts(1), equalTo(2));
        assertThat(RedisEventLoop.computeMaxConcurrentDnsHosts(3), equalTo(2));
        assertThat(RedisEventLoop.computeMaxConcurrentDnsHosts(16), equalTo(8));
        assertThat(RedisEventLoop.computeMaxConcurrentDnsHosts(128), equalTo(32));

        // 4 threads = 1 selector + 3 workers, maxConcurrentDnsHosts = 2 -> strictly 1 worker always free for callbacks!
        ExecutorService executor = Executors.newFixedThreadPool(4);
        CountDownLatch twoDnsBlocked = new CountDownLatch(2);
        CountDownLatch releaseDns = new CountDownLatch(1);
        AtomicInteger activeDns = new AtomicInteger();
        AtomicInteger peakDns = new AtomicInteger();
        Set<String> resolvedHosts = ConcurrentHashMap.newKeySet();

        try (
            MockRedisServer server = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 888L }, new float[] { 0.1f })
            );
            RedisEventLoop loop = new RedisEventLoop(
                executor,
                null,
                1,
                16,
                2,
                host -> {
                    int now = activeDns.incrementAndGet();
                    peakDns.accumulateAndGet(now, Math::max);
                    resolvedHosts.add(host);
                    try {
                        if ("host-a".equals(host) || "host-b".equals(host)) {
                            twoDnsBlocked.countDown();
                            releaseDns.await(5, TimeUnit.SECONDS);
                        }
                        return InetAddress.getLoopbackAddress();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("interrupted", e);
                    } finally {
                        activeDns.decrementAndGet();
                    }
                },
                role -> RedisEventLoop.AuthCredentials.NONE
            )
        ) {
            ByteBuffer pingCmd = Resp2Codec.encodeFtSearchCommand("idx", "emb", new float[] { 1.0f }, "ext_id", 1, "*");
            long longDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            long shortDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(40);

            CountDownLatch aDone = new CountDownLatch(1);
            CountDownLatch bDone = new CountDownLatch(1);
            CountDownLatch cDone = new CountDownLatch(1);
            CountDownLatch dDone = new CountDownLatch(1);
            AtomicReference<Exception> aErr = new AtomicReference<>();
            AtomicReference<Exception> bErr = new AtomicReference<>();
            AtomicReference<Exception> cErr = new AtomicReference<>();
            AtomicReference<Exception> dErr = new AtomicReference<>();

            // Fill both active DNS worker slots with host-a and host-b
            loop.send(
                new RedisEventLoop.PoolKey(new RedisEndpoint("host-a", server.port()), RedisEventLoop.ConnectionRole.DATA_MASTER),
                pingCmd.duplicate(),
                longDeadline,
                ActionListener.wrap(r -> aDone.countDown(), e -> {
                    aErr.set(e);
                    aDone.countDown();
                })
            );
            loop.send(
                new RedisEventLoop.PoolKey(new RedisEndpoint("host-b", server.port()), RedisEventLoop.ConnectionRole.DATA_MASTER),
                pingCmd.duplicate(),
                longDeadline,
                ActionListener.wrap(r -> bDone.countDown(), e -> {
                    bErr.set(e);
                    bDone.countDown();
                })
            );
            assertTrue("both active DNS slots should be occupied", twoDnsBlocked.await(3, TimeUnit.SECONDS));

            // Queue host-c (short 40ms deadline -> will expire while queued) and host-d (long deadline -> runs after release)
            loop.send(
                new RedisEventLoop.PoolKey(new RedisEndpoint("host-c", server.port()), RedisEventLoop.ConnectionRole.DATA_MASTER),
                pingCmd.duplicate(),
                shortDeadline,
                ActionListener.wrap(r -> cDone.countDown(), e -> {
                    cErr.set(e);
                    cDone.countDown();
                })
            );
            loop.send(
                new RedisEventLoop.PoolKey(new RedisEndpoint("host-d", server.port()), RedisEventLoop.ConnectionRole.DATA_MASTER),
                pingCmd.duplicate(),
                longDeadline,
                ActionListener.wrap(r -> dDone.countDown(), e -> {
                    dErr.set(e);
                    dDone.countDown();
                })
            );

            // While DNS is completely stalled, an IP-literal healthy shard MUST still complete immediately on the reserved worker!
            CountDownLatch healthyDone = new CountDownLatch(1);
            AtomicReference<Exception> healthyErr = new AtomicReference<>();
            loop.send(
                new RedisEventLoop.PoolKey(new RedisEndpoint("127.0.0.1", server.port()), RedisEventLoop.ConnectionRole.DATA_MASTER),
                pingCmd.duplicate(),
                longDeadline,
                ActionListener.wrap(r -> healthyDone.countDown(), e -> {
                    healthyErr.set(e);
                    healthyDone.countDown();
                })
            );
            assertTrue("healthy IP shard must not be starved during DNS stall", healthyDone.await(2, TimeUnit.SECONDS));
            assertNull(healthyErr.get());

            // host-c must time out cleanly on the reserved worker while DNS is still stalled!
            assertTrue("queued host-c must time out without waiting for stalled DNS", cDone.await(2, TimeUnit.SECONDS));
            assertThat(cErr.get(), instanceOf(TimeoutException.class));

            // Release DNS -> host-a, host-b, and queued host-d all succeed; expired host-c is pruned without invoking DNS!
            releaseDns.countDown();
            assertTrue(aDone.await(3, TimeUnit.SECONDS));
            assertTrue(bDone.await(3, TimeUnit.SECONDS));
            assertTrue(dDone.await(3, TimeUnit.SECONDS));
            assertNull(aErr.get());
            assertNull(bErr.get());
            assertNull(dErr.get());
            assertThat("active DNS concurrency must never exceed maxConcurrentDnsHosts=2", peakDns.get(), lessThanOrEqualTo(2));
            assertFalse("expired queued host-c must be pruned before invoking DNS", resolvedHosts.contains("host-c"));
            assertTrue("live queued host-d must drain and resolve", resolvedHosts.contains("host-d"));
        } finally {
            releaseDns.countDown();
            terminate(executor);
        }
    }

    private static void closeAll(List<MockRedisServer> servers) throws IOException {
        for (MockRedisServer s : servers) {
            s.close();
        }
    }
}
