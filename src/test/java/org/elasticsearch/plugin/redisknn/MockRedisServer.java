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

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Embedded loopback RESP2 TCP server for testing {@link AsyncRedisKnnClient} and
 * end-to-end {@link RedisKnnPlugin} searches without an external Redis dependency.
 */
final class MockRedisServer implements Closeable {

    /**
     * Per-TCP-connection session state tracked independently for each accepted socket.
     */
    static final class ConnectionContext {
        boolean authenticated;
        boolean readOnly;
    }

    private final ServerSocketChannel serverChannel;
    private final ExecutorService workers;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicInteger acceptedConnections = new AtomicInteger(0);
    private final AtomicInteger threadCounter = new AtomicInteger(0);
    private final List<List<byte[]>> receivedCommands = new CopyOnWriteArrayList<>();
    private final Set<SocketChannel> activeClients = ConcurrentHashMap.newKeySet();

    private volatile BiFunction<ConnectionContext, List<byte[]>, byte[]> handler;
    private volatile boolean closeAfterReply = false;
    private volatile boolean closeOnAccept = false;
    private volatile Runnable onConnectionClosed;

    MockRedisServer(Function<List<byte[]>, byte[]> handler) throws IOException {
        this((ctx, args) -> handler.apply(args));
    }

    MockRedisServer(BiFunction<ConnectionContext, List<byte[]>, byte[]> handler) throws IOException {
        this.handler = handler;
        this.serverChannel = ServerSocketChannel.open();
        this.serverChannel.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
        this.workers = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "mock-redis-worker-" + threadCounter.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        this.workers.submit(this::acceptLoop);
    }

    int port() throws IOException {
        return ((InetSocketAddress) serverChannel.getLocalAddress()).getPort();
    }

    void setHandler(Function<List<byte[]>, byte[]> handler) {
        this.handler = (ctx, args) -> handler.apply(args);
    }

    void setConnectionHandler(BiFunction<ConnectionContext, List<byte[]>, byte[]> handler) {
        this.handler = handler;
    }

    void setCloseAfterReply(boolean closeAfterReply) {
        this.closeAfterReply = closeAfterReply;
    }

    void setCloseOnAccept(boolean closeOnAccept) {
        this.closeOnAccept = closeOnAccept;
    }

    void setOnConnectionClosed(Runnable onConnectionClosed) {
        this.onConnectionClosed = onConnectionClosed;
    }

    int acceptedConnections() {
        return acceptedConnections.get();
    }

    List<List<byte[]>> receivedCommands() {
        return receivedCommands;
    }

    private void acceptLoop() {
        while (running.get()) {
            try {
                SocketChannel client = serverChannel.accept();
                acceptedConnections.incrementAndGet();
                if (closeOnAccept) {
                    closeQuietly(client);
                    continue;
                }
                activeClients.add(client);
                if (running.get() == false) {
                    activeClients.remove(client);
                    closeQuietly(client);
                    return;
                }
                workers.submit(() -> handleConnection(client));
            } catch (IOException e) {
                if (running.get() == false) {
                    return;
                }
            }
        }
    }

    private void handleConnection(SocketChannel client) {
        ConnectionContext ctx = new ConnectionContext();
        try (SocketChannel ch = client) {
            Resp2Codec.IncrementalDecoder decoder = new Resp2Codec.IncrementalDecoder();
            ByteBuffer readBuf = ByteBuffer.allocate(16 * 1024);
            while (running.get() && ch.isOpen()) {
                readBuf.clear();
                int n = ch.read(readBuf);
                if (n < 0) {
                    return;
                }
                readBuf.flip();
                decoder.append(readBuf);

                Object decoded;
                while ((decoded = decoder.tryDecode()) != Resp2Codec.INCOMPLETE) {
                    if (!(decoded instanceof List<?> rawList)) {
                        return;
                    }
                    List<byte[]> args = new ArrayList<>(rawList.size());
                    for (Object o : rawList) {
                        if (o instanceof byte[] b) {
                            args.add(b);
                        } else if (o instanceof String s) {
                            args.add(s.getBytes(StandardCharsets.UTF_8));
                        } else {
                            args.add(new byte[0]);
                        }
                    }
                    receivedCommands.add(args);
                    byte[] reply = handler.apply(ctx, args);
                    if (reply != null && reply.length > 0) {
                        ByteBuffer out = ByteBuffer.wrap(reply);
                        while (out.hasRemaining()) {
                            ch.write(out);
                        }
                    }
                    if (closeAfterReply) {
                        return;
                    }
                }
            }
        } catch (IOException ignored) {
            // client closed or server shutting down
        } finally {
            activeClients.remove(client);
            Runnable cb = this.onConnectionClosed;
            if (cb != null) {
                cb.run();
            }
        }
    }

    @Override
    public void close() throws IOException {
        if (running.compareAndSet(true, false)) {
            closeQuietly(serverChannel);
            for (SocketChannel ch : activeClients) {
                closeQuietly(ch);
            }
            activeClients.clear();
            workers.shutdownNow();
            try {
                workers.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void closeQuietly(Closeable c) {
        if (c != null) {
            try {
                c.close();
            } catch (IOException ignored) {}
        }
    }

    /**
     * Helper to build a RESP2 {@code FT.SEARCH} array reply for {@code (ext_id, distance)} pairs.
     */
    static byte[] encodeFtSearchReply(String idField, long[] ids, float[] distances) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int totalElements = 1 + ids.length * 2;
        writeLine(out, "*" + totalElements);
        writeLine(out, ":" + ids.length);
        for (int i = 0; i < ids.length; i++) {
            writeBulk(out, "doc:" + ids[i]);
            writeLine(out, "*4");
            writeBulk(out, idField);
            writeBulk(out, Long.toString(ids[i]));
            writeBulk(out, Resp2Codec.VECTOR_DISTANCE_FIELD);
            writeBulk(out, Float.toString(distances[i]));
        }
        return out.toByteArray();
    }

    static byte[] simpleOk() {
        return "+OK\r\n".getBytes(StandardCharsets.US_ASCII);
    }

    static byte[] errorReply(String message) {
        return ("-" + message + "\r\n").getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Helper to build a RESP2 {@code CLUSTER SLOTS} reply distributing 16384 hash slots
     * evenly across the given master endpoints, optionally including fake replica entries.
     */
    static byte[] encodeClusterSlotsReply(List<RedisEndpoint> masters, boolean includeReplicas) {
        List<ClusterShard> shards = new ArrayList<>(masters.size());
        for (RedisEndpoint m : masters) {
            int replicaPort = m.port() <= 55535 ? m.port() + 10000 : m.port() - 10000;
            List<RedisEndpoint> replicas = includeReplicas ? List.of(new RedisEndpoint("127.0.0.1", replicaPort)) : List.of();
            shards.add(new ClusterShard(m, replicas));
        }
        return encodeClusterShardsReply(shards);
    }

    /**
     * Helper to build a RESP2 {@code CLUSTER SLOTS} reply for explicit {@link ClusterShard}
     * definitions (master + real replica endpoints).
     */
    static byte[] encodeClusterShardsReply(List<ClusterShard> shards) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int n = shards.size();
        int slotsPerShard = 16384 / n;
        writeLine(out, "*" + n);
        for (int i = 0; i < n; i++) {
            int startSlot = i * slotsPerShard;
            int endSlot = (i == n - 1) ? 16383 : (startSlot + slotsPerShard - 1);
            ClusterShard shard = shards.get(i);
            writeLine(out, "*" + (3 + shard.replicas().size()));
            writeLine(out, ":" + startSlot);
            writeLine(out, ":" + endSlot);
            writeLine(out, "*3");
            writeBulk(out, shard.master().host());
            writeLine(out, ":" + shard.master().port());
            writeBulk(out, "master-node-" + i);
            for (int r = 0; r < shard.replicas().size(); r++) {
                RedisEndpoint rep = shard.replicas().get(r);
                writeLine(out, "*3");
                writeBulk(out, rep.host());
                writeLine(out, ":" + rep.port());
                writeBulk(out, "replica-node-" + i + "-" + r);
            }
        }
        return out.toByteArray();
    }

    /**
     * Helper to build a RESP2 {@code SENTINEL GET-MASTER-ADDR-BY-NAME} reply ({@code [host, port]}).
     */
    static byte[] encodeSentinelMasterAddrReply(RedisEndpoint master) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeLine(out, "*2");
        writeBulk(out, master.host());
        writeBulk(out, Integer.toString(master.port()));
        return out.toByteArray();
    }

    /**
     * Helper to build a RESP2 {@code SENTINEL REPLICAS} reply with explicit per-replica flags and link status.
     */
    static byte[] encodeSentinelReplicasReply(List<SentinelReplicaInfo> replicas) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeLine(out, "*" + replicas.size());
        for (SentinelReplicaInfo rep : replicas) {
            writeLine(out, "*8");
            writeBulk(out, "ip");
            writeBulk(out, rep.endpoint().host());
            writeBulk(out, "port");
            writeBulk(out, Integer.toString(rep.endpoint().port()));
            writeBulk(out, "flags");
            writeBulk(out, rep.flags());
            writeBulk(out, "master-link-status");
            writeBulk(out, rep.masterLinkStatus());
        }
        return out.toByteArray();
    }

    record SentinelReplicaInfo(RedisEndpoint endpoint, String flags, String masterLinkStatus) {}

    record SentinelMasterEntry(String name, RedisEndpoint endpoint, String flags) {}

    /**
     * Helper to build a RESP2 {@code SENTINEL MASTERS} reply with explicit per-master flags.
     */
    static byte[] encodeSentinelMastersReply(List<SentinelMasterEntry> masters) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeLine(out, "*" + masters.size());
        for (SentinelMasterEntry m : masters) {
            writeLine(out, "*8");
            writeBulk(out, "name");
            writeBulk(out, m.name());
            writeBulk(out, "ip");
            writeBulk(out, m.endpoint().host());
            writeBulk(out, "port");
            writeBulk(out, Integer.toString(m.endpoint().port()));
            writeBulk(out, "flags");
            writeBulk(out, m.flags());
        }
        return out.toByteArray();
    }

    /**
     * Helper to build a RESP2 {@code MODULE LIST} reply containing a single module name and version.
     */
    static byte[] encodeModuleListReply(String moduleName, long version) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeLine(out, "*1");
        writeLine(out, "*4");
        writeBulk(out, "name");
        writeBulk(out, moduleName);
        writeBulk(out, "ver");
        writeLine(out, ":" + version);
        return out.toByteArray();
    }

    private static void writeLine(ByteArrayOutputStream out, String s) {
        out.writeBytes(s.getBytes(StandardCharsets.UTF_8));
        out.write('\r');
        out.write('\n');
    }

    private static void writeBulk(ByteArrayOutputStream out, String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        writeLine(out, "$" + bytes.length);
        out.writeBytes(bytes);
        out.write('\r');
        out.write('\n');
    }
}
