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

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class AsyncRedisKnnClientTests extends ESTestCase {

    public void testSearchKnnAndConnectionReuse() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (MockRedisServer server = new MockRedisServer(args -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            assertThat(cmd, equalTo("FT.SEARCH"));
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 101L, 202L }, new float[] { 0.2f, 0.8f });
        });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                4
            )
        ) {
            RedisHitList first = searchSync(client, "vec_idx", "vec", new float[] { 0.1f, 0.2f }, "ext_id", 10, "*", DistanceMetric.COSINE);
            assertThat(first.size(), equalTo(2));
            assertThat(first.ids()[0], equalTo(101L));
            assertThat((double) first.scores()[0], closeTo(0.9, 1e-6));
            assertThat(first.ids()[1], equalTo(202L));
            assertThat((double) first.scores()[1], closeTo(0.6, 1e-6));

            // Second sequential request should reuse the pooled connection
            RedisHitList second = searchSync(client, "vec_idx", "vec", new float[] { 0.3f, 0.4f }, "ext_id", 10, "*", DistanceMetric.L2);
            assertThat(second.size(), equalTo(2));
            assertThat(server.acceptedConnections(), equalTo(1));
        } finally {
            executor.shutdownNow();
        }
    }

    public void testAclAuthentication() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (MockRedisServer server = new MockRedisServer(args -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            if ("AUTH".equals(cmd)) {
                String user = new String(args.get(1), StandardCharsets.UTF_8);
                String pass = new String(args.get(2), StandardCharsets.UTF_8);
                if ("redis-user".equals(user) && "redis-pass".equals(pass)) {
                    return MockRedisServer.simpleOk();
                }
                return MockRedisServer.errorReply("WRONGPASS invalid credentials");
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 7L }, new float[] { 0.0f });
        });
            SecureString user = new SecureString("redis-user".toCharArray());
            SecureString pass = new SecureString("redis-pass".toCharArray());
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                user,
                pass,
                TimeValue.timeValueSeconds(2),
                2
            )
        ) {
            RedisHitList hits = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
            assertThat(hits.size(), equalTo(1));
            assertThat(hits.ids()[0], equalTo(7L));
            assertThat(server.receivedCommands().size(), equalTo(2));
        } finally {
            executor.shutdownNow();
        }
    }

    public void testTimeoutEnforcementAgainstSlowServer() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (MockRedisServer server = new MockRedisServer(args -> {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1L }, new float[] { 0.1f });
        });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueMillis(50),
                2
            )
        ) {
            Exception ex = searchExpectFailure(client);
            assertThat(ex, instanceOf(TimeoutException.class));
        } finally {
            executor.shutdownNow();
        }
    }

    public void testStalePooledConnectionRecovery() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (
            MockRedisServer server = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 55L }, new float[] { 0.5f })
            );
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                2
            )
        ) {
            server.setCloseAfterReply(true);
            RedisHitList first = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
            assertThat(first.size(), equalTo(1));

            // Allow server socket close FIN to arrive, then send a second request; client should transparently reconnect
            Thread.sleep(50);
            server.setCloseAfterReply(false);
            RedisHitList second = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
            assertThat(second.size(), equalTo(1));
            assertThat(second.ids()[0], equalTo(55L));
        } finally {
            executor.shutdownNow();
        }
    }

    public void testProtocolErrorPropagated() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (
            MockRedisServer server = new MockRedisServer(args -> MockRedisServer.errorReply("ERR index not found"));
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                2
            )
        ) {
            Exception ex = searchExpectFailure(client);
            assertThat(ex, instanceOf(Resp2Codec.RedisProtocolException.class));
            assertTrue(ex.getMessage().contains("index not found"));
        } finally {
            executor.shutdownNow();
        }
    }

    private static RedisHitList searchSync(
        AsyncRedisKnnClient client,
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String filter,
        DistanceMetric metric
    ) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<RedisHitList> result = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();
        client.searchKnn(index, vectorField, vector, idField, k, filter, metric, new ActionListener<>() {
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
        assertTrue("timed out waiting for async Redis callback", latch.await(5, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw error.get();
        }
        return result.get();
    }

    private static Exception searchExpectFailure(AsyncRedisKnnClient client) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();
        client.searchKnn("idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, new ActionListener<>() {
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
        assertTrue("timed out waiting for async Redis failure callback", latch.await(5, TimeUnit.SECONDS));
        assertNotNull("expected failure exception", error.get());
        return error.get();
    }
}
