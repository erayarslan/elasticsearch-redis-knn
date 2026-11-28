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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/**
 * Single-selector NIO event loop implementing striped connection multiplexing and
 * automatic {@code writev} pipelining over persistent RESP2 TCP connections.
 * <p>
 * Runs on Elasticsearch's managed {@code redis_knn} executor (requiring no {@code manage_threads}
 * entitlement and zero third-party dependencies). Concurrent requests targeting the same Redis
 * node are automatically coalesced into batched {@link SocketChannel#write(ByteBuffer[], int, int)}
 * syscalls and matched to FIFO RESP2 replies, with tombstone isolation so an individual request
 * timeout never disrupts other in-flight requests sharing the pipeline.
 */
final class RedisEventLoop implements Closeable {

    private static final Logger logger = LogManager.getLogger(RedisEventLoop.class);

    private static final int MAX_WRITEV_BATCH = 32;
    private static final long MIN_STALLED_CONN_RESET_NANOS = TimeUnit.SECONDS.toNanos(2);

    enum ConnectionRole {
        /** Redis Cluster master, Sentinel master, or standalone/static node. */
        DATA_MASTER(false),
        /** Redis Cluster replica: requires {@code READONLY} handshake once per connection. */
        DATA_REPLICA(true),
        /** Redis Sentinel replica (non-cluster): must NOT send cluster {@code READONLY}. */
        SENTINEL_REPLICA(false),
        /** Redis Sentinel control-plane node using Sentinel credentials. */
        SENTINEL(false);

        private final boolean requiresReadOnly;

        ConnectionRole(boolean requiresReadOnly) {
            this.requiresReadOnly = requiresReadOnly;
        }

        boolean requiresReadOnly() {
            return requiresReadOnly;
        }
    }

    record PoolKey(RedisEndpoint endpoint, ConnectionRole role) {}

    static final class AuthCredentials {
        static final AuthCredentials NONE = new AuthCredentials(null, null);

        @Nullable
        private final byte[] username;
        @Nullable
        private final byte[] password;

        AuthCredentials(@Nullable byte[] username, @Nullable byte[] password) {
            this.username = username;
            this.password = password;
        }

        boolean isEnabled() {
            return password != null && password.length > 0;
        }

        @Nullable
        byte[] username() {
            return username;
        }

        @Nullable
        byte[] password() {
            return password;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof AuthCredentials other)) {
                return false;
            }
            return Arrays.equals(username, other.username) && Arrays.equals(password, other.password);
        }

        @Override
        public int hashCode() {
            return 31 * Arrays.hashCode(username) + Arrays.hashCode(password);
        }
    }

    private final Executor executor;
    private final int channelsPerNode;
    private final int maxInFlightPerChannel;
    private final Function<ConnectionRole, AuthCredentials> credentialsProvider;

    private final ConcurrentLinkedQueue<Runnable> controlTasks = new ConcurrentLinkedQueue<>();
    private final Map<PoolKey, ConnectionStripe> stripes = new HashMap<>();

    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final CountDownLatch stoppedLatch = new CountDownLatch(1);

    private volatile Selector selector;

    RedisEventLoop(
        Executor executor,
        int channelsPerNode,
        int maxInFlightPerChannel,
        Function<ConnectionRole, AuthCredentials> credentialsProvider
    ) {
        this.executor = Objects.requireNonNull(executor, "executor must not be null");
        this.channelsPerNode = Math.max(1, channelsPerNode);
        this.maxInFlightPerChannel = Math.max(1, maxInFlightPerChannel);
        this.credentialsProvider = Objects.requireNonNull(credentialsProvider, "credentialsProvider must not be null");
    }

    /**
     * Submits a RESP2 command for asynchronous multiplexed execution against {@code target}.
     */
    void send(PoolKey target, ByteBuffer commandBytes, long deadlineNanos, ActionListener<Object> listener) {
        if (closed.get()) {
            listener.onFailure(new IOException("Redis KNN client is closed"));
            return;
        }
        if (ensureStarted(listener) == false) {
            return;
        }
        PendingCommand cmd = new PendingCommand(commandBytes, deadlineNanos, listener);
        controlTasks.add(() -> enqueueCommandOnLoop(target, cmd));
        wakeup();
    }

    /**
     * Resets and closes all pooled connections (e.g. after data-node credential rotation).
     */
    void resetAllConnections(String reason) {
        if (started.get() == false || closed.get()) {
            return;
        }
        controlTasks.add(() -> {
            IOException cause = new IOException(reason);
            for (ConnectionStripe stripe : stripes.values()) {
                stripe.resetAll(cause);
            }
        });
        wakeup();
    }

    /**
     * Resets all connections belonging to a specific {@link ConnectionRole} (e.g. Sentinel auth rotation).
     */
    void resetRoleConnections(ConnectionRole role, String reason) {
        if (started.get() == false || closed.get()) {
            return;
        }
        controlTasks.add(() -> {
            IOException cause = new IOException(reason);
            for (var entry : stripes.entrySet()) {
                if (entry.getKey().role() == role) {
                    entry.getValue().resetAll(cause);
                }
            }
        });
        wakeup();
    }

    /**
     * Evicts and closes connections whose {@link PoolKey} is not in {@code activeKeys}.
     */
    void evictUnused(Set<PoolKey> activeKeys) {
        if (started.get() == false || closed.get()) {
            return;
        }
        Set<PoolKey> keep = Set.copyOf(activeKeys);
        controlTasks.add(() -> {
            Iterator<Map.Entry<PoolKey, ConnectionStripe>> it = stripes.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<PoolKey, ConnectionStripe> entry = it.next();
                if (keep.contains(entry.getKey()) == false) {
                    entry.getValue().closeAll(new IOException("Redis endpoint removed from active topology"));
                    it.remove();
                }
            }
        });
        wakeup();
    }

    private boolean ensureStarted(ActionListener<Object> listener) {
        if (started.get()) {
            return true;
        }
        if (started.compareAndSet(false, true)) {
            try {
                this.selector = Selector.open();
            } catch (IOException e) {
                started.set(false);
                listener.onFailure(e);
                return false;
            }
            try {
                executor.execute(this::runLoop);
            } catch (RuntimeException e) {
                closeQuietly(this.selector);
                this.selector = null;
                started.set(false);
                listener.onFailure(e);
                return false;
            }
        }
        return true;
    }

    private void wakeup() {
        Selector s = this.selector;
        if (s != null) {
            s.wakeup();
        }
    }

    private void enqueueCommandOnLoop(PoolKey target, PendingCommand cmd) {
        if (closed.get()) {
            cmd.fail(new IOException("Redis KNN client is closed"));
            return;
        }
        if (System.nanoTime() >= cmd.deadlineNanos) {
            cmd.fail(new TimeoutException("Timed out before sending command to Redis [" + target.endpoint() + "]"));
            return;
        }
        ConnectionStripe stripe = stripes.computeIfAbsent(target, k -> new ConnectionStripe(k, channelsPerNode, maxInFlightPerChannel));
        MultiplexedConnection conn = stripe.selectLeastLoaded();
        if (conn == null) {
            cmd.fail(
                new IOException(
                    "Redis pipeline saturated for [" + target.endpoint() + "] (max_in_flight_per_channel=" + maxInFlightPerChannel + ")"
                )
            );
            return;
        }
        conn.submit(cmd);
    }

    private void runLoop() {
        final Selector sel = this.selector;
        try {
            while (closed.get() == false) {
                drainControlTasks();
                long now = System.nanoTime();
                long nextDeadline = sweepTimeoutsAndFindNextDeadline(now);

                if (closed.get()) {
                    break;
                }

                // Wait until either I/O readiness, controlTasks wakeup, or nearest command deadline
                if (controlTasks.isEmpty()) {
                    if (nextDeadline == Long.MAX_VALUE) {
                        sel.select(250L);
                    } else {
                        long waitNanos = nextDeadline - System.nanoTime();
                        if (waitNanos > 0L) {
                            long waitMillis = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(waitNanos));
                            sel.select(Math.min(waitMillis, 250L));
                        } else {
                            sel.selectNow();
                        }
                    }
                } else {
                    sel.selectNow();
                }

                drainControlTasks();

                Iterator<SelectionKey> it = sel.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    MultiplexedConnection conn = (MultiplexedConnection) key.attachment();
                    if (conn != null) {
                        conn.handleSelectedKey(key);
                    }
                }
            }
        } catch (Throwable t) {
            if (closed.get() == false) {
                logger.warn("Unexpected error in Redis NIO event loop", t);
            }
        } finally {
            IOException closeErr = new IOException("Redis KNN client is closed");
            Runnable task;
            while ((task = controlTasks.poll()) != null) {
                try {
                    task.run();
                } catch (Exception ignored) {}
            }
            for (ConnectionStripe stripe : stripes.values()) {
                stripe.closeAll(closeErr);
            }
            stripes.clear();
            closeQuietly(sel);
            stoppedLatch.countDown();
        }
    }

    private void drainControlTasks() {
        Runnable task;
        while ((task = controlTasks.poll()) != null) {
            try {
                task.run();
            } catch (Exception e) {
                logger.debug("Ignoring error in Redis event loop control task", e);
            }
        }
    }

    private long sweepTimeoutsAndFindNextDeadline(long nowNanos) {
        long earliest = Long.MAX_VALUE;
        for (ConnectionStripe stripe : stripes.values()) {
            long stripeEarliest = stripe.sweepTimeouts(nowNanos);
            if (stripeEarliest < earliest) {
                earliest = stripeEarliest;
            }
        }
        return earliest;
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            if (started.get()) {
                wakeup();
                try {
                    stoppedLatch.await(2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private static void closeQuietly(@Nullable Closeable c) {
        if (c != null) {
            try {
                c.close();
            } catch (IOException ignored) {}
        }
    }

    private static boolean isConnectionFatalRedisError(String message) {
        if (message == null) {
            return false;
        }
        String upper = message.toUpperCase(Locale.ROOT);
        return upper.startsWith("NOAUTH")
            || upper.startsWith("WRONGPASS")
            || upper.startsWith("MOVED ")
            || upper.startsWith("ASK ")
            || upper.startsWith("CLUSTERDOWN")
            || upper.startsWith("LOADING")
            || upper.startsWith("READONLY");
    }

    /**
     * Manages a fixed stripe of {@link MultiplexedConnection}s for one {@link PoolKey}.
     * Lazily activates additional stripe slots only when concurrent commands overlap,
     * preserving single-connection efficiency for low-concurrency workloads while
     * eliminating head-of-line blocking under high concurrency.
     */
    private final class ConnectionStripe {
        private final MultiplexedConnection[] connections;
        private final int maxInFlightPerChannel;
        private int rrCursor;

        ConnectionStripe(PoolKey key, int count, int maxInFlightPerChannel) {
            this.connections = new MultiplexedConnection[count];
            this.maxInFlightPerChannel = maxInFlightPerChannel;
            for (int i = 0; i < count; i++) {
                this.connections[i] = new MultiplexedConnection(key);
            }
        }

        @Nullable
        MultiplexedConnection selectLeastLoaded() {
            MultiplexedConnection bestReadyIdle = null;
            MultiplexedConnection bestOpen = null;
            int bestOpenLoad = Integer.MAX_VALUE;
            MultiplexedConnection firstDisconnected = null;

            int len = connections.length;
            int start = rrCursor++;
            for (int i = 0; i < len; i++) {
                MultiplexedConnection conn = connections[Math.floorMod(start + i, len)];
                int load = conn.currentLoad();
                if (conn.isDisconnected()) {
                    if (firstDisconnected == null) {
                        firstDisconnected = conn;
                    }
                    continue;
                }
                if (load == 0 && conn.isReady()) {
                    bestReadyIdle = conn;
                    break;
                }
                if (load < maxInFlightPerChannel && load < bestOpenLoad) {
                    bestOpenLoad = load;
                    bestOpen = conn;
                }
            }
            if (bestReadyIdle != null) {
                return bestReadyIdle;
            }
            // If all open channels already have in-flight work and we have an unused stripe slot, open it to reduce HOL blocking
            if (firstDisconnected != null) {
                return firstDisconnected;
            }
            return bestOpen;
        }

        long sweepTimeouts(long nowNanos) {
            long earliest = Long.MAX_VALUE;
            for (MultiplexedConnection conn : connections) {
                long next = conn.sweepTimeouts(nowNanos);
                if (next < earliest) {
                    earliest = next;
                }
            }
            return earliest;
        }

        void resetAll(IOException cause) {
            for (MultiplexedConnection conn : connections) {
                conn.resetConnection(cause, false);
            }
        }

        void closeAll(IOException cause) {
            for (MultiplexedConnection conn : connections) {
                conn.closePermanently(cause);
            }
        }
    }

    private enum ConnState {
        DISCONNECTED,
        CONNECTING,
        HANDSHAKING_AUTH,
        HANDSHAKING_READONLY,
        READY,
        CLOSED
    }

    /**
     * Persistent, auto-pipelining RESP2 TCP connection owned exclusively by the event-loop thread.
     */
    private final class MultiplexedConnection {
        private final PoolKey key;
        private final ArrayDeque<PendingCommand> pendingWrite = new ArrayDeque<>();
        private final ArrayDeque<PendingCommand> inFlight = new ArrayDeque<>();
        private final ByteBuffer readBuffer = ByteBuffer.allocate(32 * 1024);
        private final Resp2Codec.IncrementalDecoder decoder = new Resp2Codec.IncrementalDecoder(32 * 1024);
        private final ByteBuffer[] writevBatch = new ByteBuffer[MAX_WRITEV_BATCH];

        private ConnState state = ConnState.DISCONNECTED;
        private SocketChannel channel;
        private SelectionKey selectionKey;
        private ByteBuffer handshakeWriteBuf;
        private AuthCredentials activeCredentials = AuthCredentials.NONE;
        private boolean hasWrittenCurrentHead;
        private boolean receivedAnyReplySinceConnect;

        MultiplexedConnection(PoolKey key) {
            this.key = key;
        }

        boolean isDisconnected() {
            return state == ConnState.DISCONNECTED;
        }

        boolean isReady() {
            return state == ConnState.READY;
        }

        int currentLoad() {
            return pendingWrite.size() + inFlight.size();
        }

        void submit(PendingCommand cmd) {
            if (state == ConnState.CLOSED) {
                cmd.fail(new IOException("Redis connection closed"));
                return;
            }
            pendingWrite.addLast(cmd);
            if (state == ConnState.DISCONNECTED) {
                connect();
            } else if (state == ConnState.READY) {
                flushWrites();
            }
        }

        @SuppressForbidden(reason = "Non-blocking NIO TCP connection to external Redis server")
        private void connect() {
            SocketChannel ch = null;
            try {
                ch = SocketChannel.open();
                ch.configureBlocking(false);
                ch.setOption(StandardSocketOptions.TCP_NODELAY, true);
                ch.setOption(StandardSocketOptions.SO_KEEPALIVE, true);
                RedisEndpoint ep = key.endpoint();
                InetSocketAddress address = new InetSocketAddress(InetAddress.getByName(ep.host()), ep.port());
                boolean connected = ch.connect(address);
                this.channel = ch;
                ch = null;
                this.decoder.reset();
                this.readBuffer.clear();
                this.handshakeWriteBuf = null;
                this.hasWrittenCurrentHead = false;
                this.receivedAnyReplySinceConnect = false;
                this.activeCredentials = credentialsProvider.apply(key.role());

                if (connected) {
                    onConnected();
                } else {
                    this.state = ConnState.CONNECTING;
                    this.selectionKey = this.channel.register(selector, SelectionKey.OP_CONNECT, this);
                }
            } catch (IOException | RuntimeException e) {
                closeQuietly(ch);
                resetConnection(e instanceof IOException ioe ? ioe : new IOException(e), false);
            }
        }

        private void onConnected() {
            try {
                if (activeCredentials.isEnabled()) {
                    this.state = ConnState.HANDSHAKING_AUTH;
                    this.handshakeWriteBuf = Resp2Codec.encodeAuthCommand(activeCredentials.username(), activeCredentials.password());
                    flushHandshakeWrite();
                } else if (key.role().requiresReadOnly()) {
                    this.state = ConnState.HANDSHAKING_READONLY;
                    this.handshakeWriteBuf = Resp2Codec.encodeReadOnlyCommand();
                    flushHandshakeWrite();
                } else {
                    enterReadyState();
                }
            } catch (IOException e) {
                resetConnection(e, false);
            }
        }

        private void enterReadyState() throws IOException {
            this.state = ConnState.READY;
            this.handshakeWriteBuf = null;
            updateInterestOps(SelectionKey.OP_READ);
            flushWrites();
        }

        void handleSelectedKey(SelectionKey selKey) {
            if (selKey.isValid() == false || state == ConnState.DISCONNECTED || state == ConnState.CLOSED) {
                return;
            }
            try {
                if (state == ConnState.CONNECTING) {
                    if (selKey.isConnectable() && channel.finishConnect()) {
                        onConnected();
                    }
                    return;
                }
                if (selKey.isValid() && selKey.isWritable()) {
                    if (state == ConnState.HANDSHAKING_AUTH || state == ConnState.HANDSHAKING_READONLY) {
                        flushHandshakeWrite();
                    } else if (state == ConnState.READY) {
                        flushWrites();
                    }
                }
                if (selKey.isValid() && selKey.isReadable()) {
                    drainReads();
                }
            } catch (IOException e) {
                boolean allowStaleRetry = receivedAnyReplySinceConnect && inFlight.size() <= 1 && hasWrittenCurrentHead == false;
                resetConnection(e, allowStaleRetry);
            } catch (Exception e) {
                resetConnection(new IOException("Redis connection error on [" + key.endpoint() + "]", e), false);
            }
        }

        @SuppressForbidden(reason = "Non-blocking SocketChannel handshake write driven by Selector")
        private void flushHandshakeWrite() throws IOException {
            while (handshakeWriteBuf != null && handshakeWriteBuf.hasRemaining()) {
                int written = channel.write(handshakeWriteBuf);
                if (written == 0) {
                    updateInterestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE);
                    return;
                }
            }
            updateInterestOps(SelectionKey.OP_READ);
            drainReads();
        }

        /**
         * Auto-pipelines pending commands onto the socket in a single {@code writev} syscall.
         */
        @SuppressForbidden(reason = "Non-blocking auto-pipelined GatheringByteChannel writev driven by Selector")
        private void flushWrites() {
            if (state != ConnState.READY || channel == null) {
                return;
            }
            try {
                long now = System.nanoTime();
                while (pendingWrite.isEmpty() == false) {
                    // Drop any unwritten expired commands at head without touching the wire
                    while (hasWrittenCurrentHead == false && pendingWrite.isEmpty() == false) {
                        PendingCommand head = pendingWrite.peekFirst();
                        if (now >= head.deadlineNanos) {
                            pendingWrite.pollFirst();
                            head.fail(new TimeoutException("Timed out waiting to write to Redis [" + key.endpoint() + "]"));
                        } else {
                            break;
                        }
                    }
                    if (pendingWrite.isEmpty()) {
                        break;
                    }

                    int batchCount = 0;
                    for (PendingCommand cmd : pendingWrite) {
                        if (batchCount >= MAX_WRITEV_BATCH) {
                            break;
                        }
                        if (batchCount > 0 && now >= cmd.deadlineNanos) {
                            // Stop batch before an expired command so it is dropped once it reaches head
                            break;
                        }
                        writevBatch[batchCount++] = cmd.writeBuffer;
                    }

                    long bytesWritten = channel.write(writevBatch, 0, batchCount);
                    // Clear array references for GC
                    Arrays.fill(writevBatch, 0, batchCount, null);

                    if (bytesWritten == 0L) {
                        updateInterestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE);
                        return;
                    }

                    // Advance completed commands from pendingWrite -> inFlight in strict FIFO order
                    while (pendingWrite.isEmpty() == false) {
                        PendingCommand head = pendingWrite.peekFirst();
                        if (head.writeBuffer.hasRemaining() == false) {
                            pendingWrite.pollFirst();
                            hasWrittenCurrentHead = false;
                            inFlight.addLast(head);
                        } else {
                            hasWrittenCurrentHead = head.writeBuffer.position() > 0;
                            updateInterestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE);
                            return;
                        }
                    }
                }
                updateInterestOps(SelectionKey.OP_READ);
            } catch (IOException e) {
                boolean allowStaleRetry = receivedAnyReplySinceConnect && inFlight.size() <= 1;
                resetConnection(e, allowStaleRetry);
            }
        }

        @SuppressForbidden(reason = "Non-blocking SocketChannel read driven by Selector")
        private void drainReads() throws IOException {
            while (state != ConnState.DISCONNECTED && state != ConnState.CLOSED && channel != null) {
                readBuffer.clear();
                int bytesRead = channel.read(readBuffer);
                if (bytesRead < 0) {
                    throw new EOFException("Redis connection closed unexpectedly [" + key.endpoint() + "]");
                }
                if (bytesRead == 0) {
                    break;
                }
                readBuffer.flip();
                decoder.append(readBuffer);

                Object decoded;
                while ((decoded = decoder.tryDecode()) != Resp2Codec.INCOMPLETE) {
                    if (handleDecodedFrame(decoded) == false) {
                        return;
                    }
                }
            }
        }

        private boolean handleDecodedFrame(Object decoded) throws IOException {
            if (state == ConnState.HANDSHAKING_AUTH) {
                if (decoded instanceof Resp2Codec.RespError err) {
                    throw new Resp2Codec.RedisProtocolException("Redis AUTH failed: " + err.message());
                }
                if ("OK".equals(decoded) == false) {
                    throw new Resp2Codec.RedisProtocolException("Unexpected Redis AUTH reply: [" + decoded + "]");
                }
                if (key.role().requiresReadOnly()) {
                    this.state = ConnState.HANDSHAKING_READONLY;
                    this.handshakeWriteBuf = Resp2Codec.encodeReadOnlyCommand();
                    flushHandshakeWrite();
                    return false;
                }
                enterReadyState();
                return true;
            }
            if (state == ConnState.HANDSHAKING_READONLY) {
                if (decoded instanceof Resp2Codec.RespError err) {
                    throw new Resp2Codec.RedisProtocolException("Redis READONLY failed: " + err.message());
                }
                if ("OK".equals(decoded) == false) {
                    throw new Resp2Codec.RedisProtocolException("Unexpected Redis READONLY reply: [" + decoded + "]");
                }
                enterReadyState();
                return true;
            }

            receivedAnyReplySinceConnect = true;
            PendingCommand cmd = inFlight.pollFirst();
            if (cmd == null) {
                throw new Resp2Codec.RedisProtocolException("Unexpected unsolicited RESP2 frame from [" + key.endpoint() + "]");
            }
            if (decoded instanceof Resp2Codec.RespError err) {
                Resp2Codec.RedisProtocolException protocolEx = new Resp2Codec.RedisProtocolException(
                    "Redis returned error: " + err.message()
                );
                cmd.fail(protocolEx);
                if (isConnectionFatalRedisError(err.message())) {
                    resetConnection(protocolEx, false);
                    return false;
                }
                return true;
            }
            // If cmd already timed out, cmd.complete is a safe no-op (tombstone reply cleanly discarded)
            cmd.complete(decoded);
            return true;
        }

        long sweepTimeouts(long nowNanos) {
            if (state == ConnState.DISCONNECTED || state == ConnState.CLOSED) {
                return Long.MAX_VALUE;
            }
            long earliest = Long.MAX_VALUE;

            // 1. Fail expired in-flight commands immediately, keeping tombstones so FIFO stream stays aligned
            PendingCommand headInFlight = inFlight.peekFirst();
            if (headInFlight != null) {
                long stalledDuration = nowNanos - headInFlight.deadlineNanos;
                if (stalledDuration >= MIN_STALLED_CONN_RESET_NANOS) {
                    // Oldest pipelined reply is severely stalled -> socket is likely dead/blackholed
                    resetConnection(new TimeoutException("Redis connection stalled on [" + key.endpoint() + "]"), false);
                    return Long.MAX_VALUE;
                }
            }
            for (PendingCommand cmd : inFlight) {
                if (cmd.isDone() == false) {
                    if (nowNanos >= cmd.deadlineNanos) {
                        cmd.fail(new TimeoutException("Timed out waiting for Redis node [" + key.endpoint() + "]"));
                    } else if (cmd.deadlineNanos < earliest) {
                        earliest = cmd.deadlineNanos;
                    }
                }
            }

            // 2. Drop unwritten expired commands from pendingWrite
            boolean isFirst = true;
            Iterator<PendingCommand> it = pendingWrite.iterator();
            while (it.hasNext()) {
                PendingCommand cmd = it.next();
                if (nowNanos >= cmd.deadlineNanos) {
                    if (isFirst && hasWrittenCurrentHead) {
                        // Partially written head cannot be silently removed without breaking wire framing -> reset socket
                        resetConnection(new TimeoutException("Timed out writing to Redis node [" + key.endpoint() + "]"), false);
                        return Long.MAX_VALUE;
                    }
                    it.remove();
                    cmd.fail(new TimeoutException("Timed out waiting for Redis node [" + key.endpoint() + "]"));
                } else if (cmd.deadlineNanos < earliest) {
                    earliest = cmd.deadlineNanos;
                }
                isFirst = false;
            }

            // 3. If connecting/handshaking and no live commands remain, close the stalled handshake
            if ((state == ConnState.CONNECTING || state == ConnState.HANDSHAKING_AUTH || state == ConnState.HANDSHAKING_READONLY)
                && pendingWrite.isEmpty()) {
                resetConnection(new TimeoutException("Timed out handshaking with Redis node [" + key.endpoint() + "]"), false);
                return Long.MAX_VALUE;
            }
            return earliest;
        }

        private void updateInterestOps(int ops) throws IOException {
            if (channel == null || channel.isOpen() == false) {
                return;
            }
            if (selectionKey == null || selectionKey.isValid() == false) {
                selectionKey = channel.register(selector, ops, this);
            } else {
                selectionKey.interestOps(ops);
            }
        }

        private void resetConnection(Exception cause, boolean retryStaleOnce) {
            closeSocketOnly();
            this.state = ConnState.DISCONNECTED;
            this.handshakeWriteBuf = null;
            this.hasWrittenCurrentHead = false;
            this.receivedAnyReplySinceConnect = false;
            this.decoder.reset();

            long now = System.nanoTime();
            ArrayDeque<PendingCommand> toRetry = null;

            PendingCommand cmd;
            while ((cmd = inFlight.pollFirst()) != null) {
                if (retryStaleOnce && cmd.retried == false && cmd.isDone() == false && now < cmd.deadlineNanos) {
                    cmd.prepareRetry();
                    if (toRetry == null) {
                        toRetry = new ArrayDeque<>();
                    }
                    toRetry.addLast(cmd);
                } else {
                    cmd.fail(cause);
                }
            }

            if (toRetry != null) {
                // Prepend retried commands ahead of any untouched pendingWrite commands and reconnect
                while (toRetry.isEmpty() == false) {
                    pendingWrite.addFirst(toRetry.pollLast());
                }
                connect();
                return;
            }

            while ((cmd = pendingWrite.pollFirst()) != null) {
                cmd.fail(cause);
            }
        }

        private void closePermanently(Exception cause) {
            closeSocketOnly();
            this.state = ConnState.CLOSED;
            PendingCommand cmd;
            while ((cmd = inFlight.pollFirst()) != null) {
                cmd.fail(cause);
            }
            while ((cmd = pendingWrite.pollFirst()) != null) {
                cmd.fail(cause);
            }
        }

        private void closeSocketOnly() {
            if (selectionKey != null) {
                selectionKey.cancel();
                selectionKey = null;
            }
            if (channel != null) {
                closeQuietly(channel);
                channel = null;
            }
        }
    }

    private static final class PendingCommand {
        private final ByteBuffer originalBuffer;
        private final long deadlineNanos;
        private final ActionListener<Object> listener;
        private final AtomicBoolean completed = new AtomicBoolean(false);

        ByteBuffer writeBuffer;
        boolean retried;

        PendingCommand(ByteBuffer commandBytes, long deadlineNanos, ActionListener<Object> listener) {
            this.originalBuffer = commandBytes;
            this.writeBuffer = commandBytes.duplicate();
            this.deadlineNanos = deadlineNanos;
            this.listener = listener;
        }

        void prepareRetry() {
            this.retried = true;
            this.writeBuffer = originalBuffer.duplicate();
        }

        boolean isDone() {
            return completed.get();
        }

        void complete(Object value) {
            if (completed.compareAndSet(false, true)) {
                try {
                    listener.onResponse(value);
                } catch (Exception e) {
                    logger.debug("Ignoring listener exception during Redis response completion", e);
                }
            }
        }

        void fail(Exception error) {
            if (completed.compareAndSet(false, true)) {
                try {
                    listener.onFailure(error);
                } catch (Exception e) {
                    logger.debug("Ignoring listener exception during Redis failure completion", e);
                }
            }
        }
    }
}
