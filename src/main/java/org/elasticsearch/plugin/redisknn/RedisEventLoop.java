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
import org.elasticsearch.common.util.concurrent.ThreadContext;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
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
import java.util.function.Supplier;

/**
 * Single-selector NIO event loop implementing striped connection multiplexing and
 * automatic {@code writev} pipelining over persistent RESP2 TCP connections.
 * <p>
 * Runs on Elasticsearch's managed {@code redis_knn} executor under a clean stashed
 * {@link ThreadContext} (preventing cross-user context leakage), offloads non-literal DNS
 * lookups and listener completions onto the worker pool with each caller's restored
 * {@link ThreadContext}, and isolates individual request timeouts with FIFO tombstones.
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

        void clear() {
            if (username != null) {
                Arrays.fill(username, (byte) 0);
            }
            if (password != null) {
                Arrays.fill(password, (byte) 0);
            }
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

    private enum LifecycleState {
        NEW,
        RUNNING,
        CLOSED
    }

    private final Executor executor;
    @Nullable
    private final ThreadContext threadContext;
    private final int channelsPerNode;
    private final int maxInFlightPerChannel;
    private final Function<ConnectionRole, AuthCredentials> credentialsProvider;

    private final ConcurrentLinkedQueue<Runnable> controlTasks = new ConcurrentLinkedQueue<>();
    private final Map<PoolKey, ConnectionStripe> stripes = new HashMap<>();
    private final List<ConnectionStripe> drainingStripes = new ArrayList<>();

    private final Object lifecycleLock = new Object();
    private volatile LifecycleState lifecycle = LifecycleState.NEW;
    private volatile Selector selector;
    private volatile Thread loopThread;
    private final CountDownLatch stoppedLatch = new CountDownLatch(1);

    RedisEventLoop(
        Executor executor,
        int channelsPerNode,
        int maxInFlightPerChannel,
        Function<ConnectionRole, AuthCredentials> credentialsProvider
    ) {
        this(executor, null, channelsPerNode, maxInFlightPerChannel, credentialsProvider);
    }

    RedisEventLoop(
        Executor executor,
        @Nullable ThreadContext threadContext,
        int channelsPerNode,
        int maxInFlightPerChannel,
        Function<ConnectionRole, AuthCredentials> credentialsProvider
    ) {
        this.executor = Objects.requireNonNull(executor, "executor must not be null");
        this.threadContext = threadContext;
        this.channelsPerNode = Math.max(1, channelsPerNode);
        this.maxInFlightPerChannel = Math.max(1, maxInFlightPerChannel);
        this.credentialsProvider = Objects.requireNonNull(credentialsProvider, "credentialsProvider must not be null");
    }

    /**
     * Submits a RESP2 command for asynchronous multiplexed execution against {@code target}.
     */
    void send(PoolKey target, ByteBuffer commandBytes, long deadlineNanos, ActionListener<Object> listener) {
        if (lifecycle == LifecycleState.CLOSED) {
            listener.onFailure(new IOException("Redis KNN client is closed"));
            return;
        }
        if (ensureStarted(listener) == false) {
            return;
        }
        Supplier<ThreadContext.StoredContext> restorableContext = threadContext != null ? threadContext.newRestorableContext(true) : null;
        PendingCommand cmd = new PendingCommand(commandBytes, deadlineNanos, listener, executor, restorableContext);
        controlTasks.add(() -> enqueueCommandOnLoop(target, cmd));
        if (lifecycle == LifecycleState.CLOSED) {
            // Never drain shared controlTasks off-loop while runLoop() may still be cleaning up;
            // failing cmd directly is idempotent via PendingCommand.completed AtomicBoolean.
            cmd.fail(new IOException("Redis KNN client is closed"));
            return;
        }
        wakeup();
    }

    /**
     * Resets and closes all data-plane connections (all roles except {@link ConnectionRole#SENTINEL}).
     */
    void resetDataConnections(String reason) {
        if (lifecycle != LifecycleState.RUNNING) {
            return;
        }
        controlTasks.add(() -> {
            if (lifecycle == LifecycleState.CLOSED) {
                return;
            }
            IOException cause = new IOException(reason);
            for (var entry : stripes.entrySet()) {
                if (entry.getKey().role() != ConnectionRole.SENTINEL) {
                    entry.getValue().resetAll(cause);
                }
            }
        });
        wakeup();
    }

    /**
     * Resets all connections belonging to a specific {@link ConnectionRole} (e.g. Sentinel auth rotation).
     */
    void resetRoleConnections(ConnectionRole role, String reason) {
        if (lifecycle != LifecycleState.RUNNING) {
            return;
        }
        controlTasks.add(() -> {
            if (lifecycle == LifecycleState.CLOSED) {
                return;
            }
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
     * Evicts connections whose {@link PoolKey} is not in {@code activeKeys}.
     * Stripes with active in-flight requests drain gracefully until idle before closing.
     */
    void evictUnused(Set<PoolKey> activeKeys) {
        if (lifecycle != LifecycleState.RUNNING) {
            return;
        }
        Set<PoolKey> keep = Set.copyOf(activeKeys);
        controlTasks.add(() -> {
            if (lifecycle == LifecycleState.CLOSED) {
                return;
            }
            Iterator<Map.Entry<PoolKey, ConnectionStripe>> it = stripes.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<PoolKey, ConnectionStripe> entry = it.next();
                if (keep.contains(entry.getKey()) == false) {
                    ConnectionStripe stripe = entry.getValue();
                    it.remove();
                    if (stripe.totalLoad() == 0) {
                        stripe.closeAll(new IOException("Redis endpoint removed from active topology"));
                    } else {
                        drainingStripes.add(stripe);
                    }
                }
            }
        });
        wakeup();
    }

    private boolean ensureStarted(ActionListener<Object> listener) {
        LifecycleState current = this.lifecycle;
        if (current == LifecycleState.RUNNING) {
            return true;
        }
        if (current == LifecycleState.CLOSED) {
            listener.onFailure(new IOException("Redis KNN client is closed"));
            return false;
        }
        Exception startError = null;
        synchronized (lifecycleLock) {
            if (this.lifecycle == LifecycleState.RUNNING) {
                return true;
            }
            if (this.lifecycle == LifecycleState.CLOSED) {
                startError = new IOException("Redis KNN client is closed");
            } else {
                Selector opened = null;
                try {
                    opened = Selector.open();
                    final Selector activeSelector = opened;
                    this.selector = activeSelector;
                    this.lifecycle = LifecycleState.RUNNING;
                    executeClean(() -> runLoop(activeSelector));
                    return true;
                } catch (IOException | RuntimeException e) {
                    this.lifecycle = LifecycleState.NEW;
                    this.selector = null;
                    closeQuietly(opened);
                    startError = e;
                }
            }
        }
        listener.onFailure(startError);
        return false;
    }

    private void executeClean(Runnable task) {
        if (threadContext != null) {
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                executor.execute(task);
            }
        } else {
            executor.execute(task);
        }
    }

    private void wakeup() {
        Selector s = this.selector;
        if (s != null) {
            s.wakeup();
        }
    }

    private void enqueueCommandOnLoop(PoolKey target, PendingCommand cmd) {
        if (lifecycle == LifecycleState.CLOSED) {
            cmd.fail(new IOException("Redis KNN client is closed"));
            return;
        }
        if (isExpired(System.nanoTime(), cmd.deadlineNanos)) {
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

    private void runLoop(Selector sel) {
        this.loopThread = Thread.currentThread();
        try {
            while (lifecycle == LifecycleState.RUNNING && Thread.currentThread().isInterrupted() == false) {
                drainControlTasks();
                long now = System.nanoTime();
                long minDelayNanos = sweepTimeoutsAndFindMinDelay(now);

                if (lifecycle != LifecycleState.RUNNING) {
                    break;
                }

                if (controlTasks.isEmpty()) {
                    if (minDelayNanos == Long.MAX_VALUE) {
                        sel.select(250L);
                    } else if (minDelayNanos > 0L) {
                        long waitMillis = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(minDelayNanos));
                        sel.select(Math.min(waitMillis, 250L));
                    } else {
                        sel.selectNow();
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
            if (lifecycle != LifecycleState.CLOSED) {
                logger.warn("Unexpected error in Redis NIO event loop", t);
            }
        } finally {
            try {
                synchronized (lifecycleLock) {
                    this.lifecycle = LifecycleState.CLOSED;
                    this.selector = null;
                }
                IOException closeErr = new IOException("Redis KNN client is closed");
                drainControlTasksOnClose();
                for (ConnectionStripe stripe : stripes.values()) {
                    try {
                        stripe.closeAll(closeErr);
                    } catch (Throwable ignored) {}
                }
                stripes.clear();
                for (ConnectionStripe stripe : drainingStripes) {
                    try {
                        stripe.closeAll(closeErr);
                    } catch (Throwable ignored) {}
                }
                drainingStripes.clear();
            } finally {
                closeQuietly(sel);
                this.loopThread = null;
                stoppedLatch.countDown();
                // Final drain in case a racing send() enqueued just before lifecycle transitioned to CLOSED.
                drainControlTasksOnClose();
            }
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

    private void drainControlTasksOnClose() {
        Runnable task;
        while ((task = controlTasks.poll()) != null) {
            try {
                task.run();
            } catch (Exception ignored) {}
        }
    }

    private long sweepTimeoutsAndFindMinDelay(long nowNanos) {
        long minDelay = Long.MAX_VALUE;
        for (ConnectionStripe stripe : stripes.values()) {
            long delay = stripe.sweepTimeouts(nowNanos);
            if (delay < minDelay) {
                minDelay = delay;
            }
        }
        Iterator<ConnectionStripe> drainIt = drainingStripes.iterator();
        while (drainIt.hasNext()) {
            ConnectionStripe stripe = drainIt.next();
            long delay = stripe.sweepTimeouts(nowNanos);
            if (stripe.totalLoad() == 0) {
                stripe.closeAll(new IOException("Redis endpoint removed from active topology"));
                drainIt.remove();
            } else if (delay < minDelay) {
                minDelay = delay;
            }
        }
        return minDelay;
    }

    @Override
    public void close() {
        boolean wasRunning;
        synchronized (lifecycleLock) {
            if (this.lifecycle == LifecycleState.CLOSED) {
                return;
            }
            wasRunning = this.lifecycle == LifecycleState.RUNNING;
            this.lifecycle = LifecycleState.CLOSED;
        }
        boolean loopStopped = true;
        if (wasRunning) {
            wakeup();
            if (Thread.currentThread() != this.loopThread) {
                try {
                    loopStopped = stoppedLatch.await(2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    loopStopped = stoppedLatch.getCount() == 0;
                }
            } else {
                loopStopped = false;
            }
        } else {
            stoppedLatch.countDown();
        }
        if (loopStopped) {
            drainControlTasksOnClose();
        }
    }

    static boolean isExpired(long nowNanos, long deadlineNanos) {
        return (nowNanos - deadlineNanos) >= 0L;
    }

    private static boolean isIpLiteral(String host) {
        if (host.indexOf(':') >= 0) {
            for (int i = 0; i < host.length(); i++) {
                char c = host.charAt(i);
                if (c != ':' && c != '.' && (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F')) {
                    return false;
                }
            }
            return true;
        }
        // Strict IPv4 dotted-quad check (4 decimal octets in [0, 255]) so invalid numeric strings
        // like "10.0.0.999" never fall back to blocking DNS on the selector thread.
        int octets = 0;
        int val = 0;
        int digits = 0;
        for (int i = 0; i < host.length(); i++) {
            char c = host.charAt(i);
            if (c == '.') {
                if (digits == 0 || val > 255) {
                    return false;
                }
                octets++;
                val = 0;
                digits = 0;
            } else if (c >= '0' && c <= '9') {
                val = val * 10 + (c - '0');
                digits++;
                if (digits > 3 || val > 255) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return octets == 3 && digits > 0 && val <= 255;
    }

    private static void closeQuietly(@Nullable Closeable c) {
        if (c != null) {
            try {
                c.close();
            } catch (IOException ignored) {}
        }
    }

    /**
     * Only session-state errors (lost auth or replica read-only state) require resetting the
     * TCP channel. Cluster redirects ({@code MOVED}/{@code ASK}) and transient cluster errors
     * ({@code CLUSTERDOWN}/{@code LOADING}) are properly framed RESP2 replies and must not
     * tear down unrelated pipelined commands on the same channel.
     */
    private static boolean isConnectionFatalRedisError(String message) {
        if (message == null) {
            return false;
        }
        String upper = message.toUpperCase(Locale.ROOT);
        return upper.startsWith("NOAUTH") || upper.startsWith("WRONGPASS") || upper.startsWith("READONLY");
    }

    /**
     * Manages a fixed stripe of {@link MultiplexedConnection}s for one {@link PoolKey}.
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

        int totalLoad() {
            int sum = 0;
            for (MultiplexedConnection conn : connections) {
                sum += conn.currentLoad();
            }
            return sum;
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
            if (firstDisconnected != null) {
                return firstDisconnected;
            }
            return bestOpen;
        }

        long sweepTimeouts(long nowNanos) {
            long minDelay = Long.MAX_VALUE;
            for (MultiplexedConnection conn : connections) {
                long delay = conn.sweepTimeouts(nowNanos);
                if (delay < minDelay) {
                    minDelay = delay;
                }
            }
            return minDelay;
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
        RESOLVING,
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
        private long connectAttemptId;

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

        private void connect() {
            RedisEndpoint ep = key.endpoint();
            final long attemptId = ++this.connectAttemptId;
            if (isIpLiteral(ep.host())) {
                try {
                    InetSocketAddress addr = new InetSocketAddress(InetAddress.getByName(ep.host()), ep.port());
                    connectWithAddress(addr);
                } catch (IOException | RuntimeException e) {
                    resetConnection(e instanceof IOException ioe ? ioe : new IOException(e), false);
                }
                return;
            }

            // Offload potentially blocking DNS resolution off the single NIO selector thread.
            this.state = ConnState.RESOLVING;
            try {
                executeClean(() -> {
                    InetAddress resolved = null;
                    IOException dnsErr = null;
                    try {
                        resolved = InetAddress.getByName(ep.host());
                    } catch (IOException e) {
                        dnsErr = e;
                    } catch (RuntimeException e) {
                        dnsErr = new IOException("DNS resolution failed for [" + ep.host() + "]", e);
                    }
                    final InetAddress finalAddr = resolved;
                    final IOException finalErr = dnsErr;
                    controlTasks.add(() -> onDnsResolved(attemptId, finalAddr, ep.port(), finalErr));
                    wakeup();
                });
            } catch (RuntimeException e) {
                resetConnection(new IOException("Failed to schedule DNS resolution for [" + ep.host() + "]", e), false);
            }
        }

        private void onDnsResolved(long attemptId, @Nullable InetAddress resolved, int port, @Nullable IOException dnsErr) {
            if (lifecycle == LifecycleState.CLOSED || attemptId != this.connectAttemptId || this.state != ConnState.RESOLVING) {
                return;
            }
            if (dnsErr != null || resolved == null) {
                resetConnection(dnsErr != null ? dnsErr : new IOException("Failed to resolve host [" + key.endpoint().host() + "]"), false);
                return;
            }
            if (pendingWrite.isEmpty()) {
                this.state = ConnState.DISCONNECTED;
                return;
            }
            connectWithAddress(new InetSocketAddress(resolved, port));
        }

        @SuppressForbidden(reason = "Non-blocking NIO TCP connection to external Redis server")
        private void connectWithAddress(InetSocketAddress address) {
            SocketChannel ch = null;
            try {
                Selector sel = selector;
                if (sel == null || lifecycle != LifecycleState.RUNNING) {
                    resetConnection(new IOException("Redis KNN client is closed"), false);
                    return;
                }
                ch = SocketChannel.open();
                ch.configureBlocking(false);
                ch.setOption(StandardSocketOptions.TCP_NODELAY, true);
                ch.setOption(StandardSocketOptions.SO_KEEPALIVE, true);
                boolean connected = ch.connect(address);
                this.channel = ch;
                ch = null;
                this.decoder.reset();
                this.readBuffer.clear();
                clearHandshakeBuffer();
                this.hasWrittenCurrentHead = false;
                this.receivedAnyReplySinceConnect = false;
                this.activeCredentials = credentialsProvider.apply(key.role());

                if (connected) {
                    onConnected();
                } else {
                    this.state = ConnState.CONNECTING;
                    this.selectionKey = this.channel.register(sel, SelectionKey.OP_CONNECT, this);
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
            clearHandshakeBuffer();
            updateInterestOps(SelectionKey.OP_READ);
            flushWrites();
        }

        private void clearHandshakeBuffer() {
            if (this.handshakeWriteBuf != null) {
                if (this.handshakeWriteBuf.hasArray()) {
                    Arrays.fill(this.handshakeWriteBuf.array(), (byte) 0);
                }
                this.handshakeWriteBuf = null;
            }
        }

        void handleSelectedKey(SelectionKey selKey) {
            if (selKey.isValid() == false || state == ConnState.DISCONNECTED || state == ConnState.RESOLVING || state == ConnState.CLOSED) {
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
                boolean allowStaleRetry = receivedAnyReplySinceConnect
                    && inFlight.size() <= 1
                    && hasWrittenCurrentHead == false
                    && (e instanceof Resp2Codec.RedisProtocolException) == false;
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
            clearHandshakeBuffer();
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
                        if (isExpired(now, head.deadlineNanos)) {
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
                        if (batchCount > 0 && isExpired(now, cmd.deadlineNanos)) {
                            break;
                        }
                        writevBatch[batchCount++] = cmd.writeBuffer;
                    }

                    long bytesWritten;
                    try {
                        bytesWritten = channel.write(writevBatch, 0, batchCount);
                    } finally {
                        Arrays.fill(writevBatch, 0, batchCount, null);
                    }

                    if (bytesWritten == 0L) {
                        updateInterestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE);
                        return;
                    }

                    int flushedInBatch = 0;
                    while (flushedInBatch < batchCount && pendingWrite.isEmpty() == false) {
                        PendingCommand head = pendingWrite.peekFirst();
                        if (head.writeBuffer.hasRemaining() == false) {
                            pendingWrite.pollFirst();
                            hasWrittenCurrentHead = false;
                            inFlight.addLast(head);
                            flushedInBatch++;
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
            while (state != ConnState.DISCONNECTED && state != ConnState.RESOLVING && state != ConnState.CLOSED && channel != null) {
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
            cmd.complete(decoded);
            return true;
        }

        long sweepTimeouts(long nowNanos) {
            if (state == ConnState.DISCONNECTED || state == ConnState.CLOSED) {
                return Long.MAX_VALUE;
            }
            long minDelay = Long.MAX_VALUE;

            // 1. Fail expired in-flight commands immediately, keeping tombstones so FIFO stream stays aligned
            PendingCommand headInFlight = inFlight.peekFirst();
            if (headInFlight != null) {
                long stalledDuration = nowNanos - headInFlight.deadlineNanos;
                if (stalledDuration >= MIN_STALLED_CONN_RESET_NANOS) {
                    resetConnection(new TimeoutException("Redis connection stalled on [" + key.endpoint() + "]"), false);
                    return Long.MAX_VALUE;
                }
            }
            for (PendingCommand cmd : inFlight) {
                if (cmd.isDone() == false) {
                    long delay = cmd.deadlineNanos - nowNanos;
                    if (delay <= 0L) {
                        cmd.fail(new TimeoutException("Timed out waiting for Redis node [" + key.endpoint() + "]"));
                    } else if (delay < minDelay) {
                        minDelay = delay;
                    }
                }
            }

            // 2. Drop unwritten expired commands from pendingWrite
            boolean isFirst = true;
            Iterator<PendingCommand> it = pendingWrite.iterator();
            while (it.hasNext()) {
                PendingCommand cmd = it.next();
                long delay = cmd.deadlineNanos - nowNanos;
                if (delay <= 0L) {
                    if (isFirst && hasWrittenCurrentHead) {
                        resetConnection(new TimeoutException("Timed out writing to Redis node [" + key.endpoint() + "]"), false);
                        return Long.MAX_VALUE;
                    }
                    it.remove();
                    cmd.fail(new TimeoutException("Timed out waiting for Redis node [" + key.endpoint() + "]"));
                } else if (delay < minDelay) {
                    minDelay = delay;
                }
                isFirst = false;
            }

            // 3. If resolving/connecting/handshaking and no live commands remain, abandon the stalled attempt
            if ((state == ConnState.RESOLVING
                || state == ConnState.CONNECTING
                || state == ConnState.HANDSHAKING_AUTH
                || state == ConnState.HANDSHAKING_READONLY) && pendingWrite.isEmpty()) {
                resetConnection(new TimeoutException("Timed out connecting to Redis node [" + key.endpoint() + "]"), false);
                return Long.MAX_VALUE;
            }
            return minDelay;
        }

        private void updateInterestOps(int ops) throws IOException {
            Selector sel = selector;
            if (sel == null || channel == null || channel.isOpen() == false) {
                return;
            }
            if (selectionKey == null || selectionKey.isValid() == false) {
                selectionKey = channel.register(sel, ops, this);
            } else {
                selectionKey.interestOps(ops);
            }
        }

        private void resetConnection(Exception cause, boolean retryStaleOnce) {
            this.connectAttemptId++;
            closeSocketOnly();
            this.state = ConnState.DISCONNECTED;
            clearHandshakeBuffer();
            this.hasWrittenCurrentHead = false;
            this.receivedAnyReplySinceConnect = false;
            this.decoder.reset();

            long now = System.nanoTime();
            ArrayDeque<PendingCommand> retriable = null;

            PendingCommand cmd;
            while ((cmd = inFlight.pollFirst()) != null) {
                if (retryStaleOnce && cmd.retried == false && cmd.isDone() == false && isExpired(now, cmd.deadlineNanos) == false) {
                    cmd.prepareRetry();
                    if (retriable == null) {
                        retriable = new ArrayDeque<>();
                    }
                    retriable.addLast(cmd);
                } else {
                    cmd.fail(cause);
                }
            }

            if (retryStaleOnce) {
                // Rewind any partially written or untouched pendingWrite commands so the fresh socket
                // never transmits mid-frame garbage, and so idle stale sockets retry cleanly once.
                ArrayDeque<PendingCommand> nextPending = new ArrayDeque<>();
                while ((cmd = pendingWrite.pollFirst()) != null) {
                    if (cmd.retried == false && cmd.isDone() == false && isExpired(now, cmd.deadlineNanos) == false) {
                        cmd.prepareRetry();
                        nextPending.addLast(cmd);
                    } else {
                        cmd.fail(cause);
                    }
                }
                if (retriable != null) {
                    while (retriable.isEmpty() == false) {
                        nextPending.addFirst(retriable.pollLast());
                    }
                }
                if (nextPending.isEmpty() == false) {
                    pendingWrite.addAll(nextPending);
                    connect();
                    return;
                }
                return;
            }

            while ((cmd = pendingWrite.pollFirst()) != null) {
                cmd.fail(cause);
            }
        }

        private void closePermanently(Exception cause) {
            this.connectAttemptId++;
            closeSocketOnly();
            clearHandshakeBuffer();
            this.decoder.reset();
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
        private final Executor callbackExecutor;
        @Nullable
        private final Supplier<ThreadContext.StoredContext> restorableContext;
        private final AtomicBoolean completed = new AtomicBoolean(false);

        ByteBuffer writeBuffer;
        boolean retried;

        PendingCommand(
            ByteBuffer commandBytes,
            long deadlineNanos,
            ActionListener<Object> listener,
            Executor callbackExecutor,
            @Nullable Supplier<ThreadContext.StoredContext> restorableContext
        ) {
            this.originalBuffer = commandBytes;
            this.writeBuffer = commandBytes.duplicate();
            this.deadlineNanos = deadlineNanos;
            this.listener = listener;
            this.callbackExecutor = callbackExecutor;
            this.restorableContext = restorableContext;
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
                dispatchCallback(() -> invokeResponse(value));
            }
        }

        void fail(Exception error) {
            if (completed.compareAndSet(false, true)) {
                dispatchCallback(() -> invokeFailure(error));
            }
        }

        private void dispatchCallback(Runnable callback) {
            try {
                callbackExecutor.execute(callback);
            } catch (RuntimeException rejected) {
                // Guarantee listener liveness even when the executor is shutting down or saturated.
                callback.run();
            }
        }

        private void invokeResponse(Object value) {
            if (restorableContext != null) {
                try (ThreadContext.StoredContext ignored = restorableContext.get()) {
                    listener.onResponse(value);
                } catch (Exception e) {
                    logger.warn("Unexpected listener exception during Redis response completion", e);
                }
            } else {
                try {
                    listener.onResponse(value);
                } catch (Exception e) {
                    logger.warn("Unexpected listener exception during Redis response completion", e);
                }
            }
        }

        private void invokeFailure(Exception error) {
            if (restorableContext != null) {
                try (ThreadContext.StoredContext ignored = restorableContext.get()) {
                    listener.onFailure(error);
                } catch (Exception e) {
                    logger.warn("Unexpected listener exception during Redis failure completion", e);
                }
            } else {
                try {
                    listener.onFailure(error);
                } catch (Exception e) {
                    logger.warn("Unexpected listener exception during Redis failure completion", e);
                }
            }
        }
    }
}
