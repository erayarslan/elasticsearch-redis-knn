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

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Lightweight, zero-dependency RESP2 wire encoder/decoder and RediSearch {@code FT.SEARCH}
 * response parser.
 */
public final class Resp2Codec {

    private static final Logger logger = LogManager.getLogger(Resp2Codec.class);

    public static final String VECTOR_DISTANCE_FIELD = "__vec_dist";
    private static final byte[] CRLF = new byte[] { '\r', '\n' };
    private static final int MAX_NESTING_DEPTH = 16;
    private static final int MAX_LINE_BYTES = 64 * 1024;
    private static final int MAX_BULK_STRING_BYTES = 16 * 1024 * 1024;
    private static final int MAX_FRAME_BYTES = 32 * 1024 * 1024;
    private static final int MAX_ARRAY_ELEMENTS = 1_000_000;

    /** Sentinel returned by {@link IncrementalDecoder#tryDecode()} when more bytes are required. */
    public static final Object INCOMPLETE = new Object();

    private Resp2Codec() {}

    /**
     * Represents a RESP2 {@code -ERR ...} error reply.
     */
    public record RespError(String message) {}

    /**
     * Exception thrown when Redis returns a RESP2 error or malformed wire framing.
     */
    public static final class RedisProtocolException extends IOException {
        public RedisProtocolException(String message) {
            super(message);
        }

        public RedisProtocolException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * Encodes a {@code float[]} embedding as little-endian IEEE-754 bytes for RediSearch KNN.
     */
    public static byte[] encodeFloatVectorLittleEndian(float[] vector) {
        ByteBuffer buf = ByteBuffer.allocate(vector.length * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (float v : vector) {
            buf.putFloat(v);
        }
        return buf.array();
    }

    /**
     * Encodes a RESP2 command array from raw byte arguments.
     */
    public static ByteBuffer encodeCommand(byte[]... args) {
        int estimatedSize = 16;
        for (byte[] arg : args) {
            estimatedSize += arg.length + 16;
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(estimatedSize);
        writeAscii(out, "*" + args.length);
        out.writeBytes(CRLF);
        for (byte[] arg : args) {
            writeAscii(out, "$" + arg.length);
            out.writeBytes(CRLF);
            out.writeBytes(arg);
            out.writeBytes(CRLF);
        }
        return ByteBuffer.wrap(out.toByteArray());
    }

    /**
     * Encodes a Redis {@code AUTH} command (ACL {@code AUTH username password} or legacy {@code AUTH password}).
     */
    public static ByteBuffer encodeAuthCommand(byte[] usernameBytes, byte[] passwordBytes) {
        if (usernameBytes != null && usernameBytes.length > 0) {
            return encodeCommand(ascii("AUTH"), usernameBytes, passwordBytes);
        }
        return encodeCommand(ascii("AUTH"), passwordBytes);
    }

    /**
     * Encodes a Redis {@code READONLY} command required before executing read queries on a
     * Redis Cluster replica connection.
     */
    public static ByteBuffer encodeReadOnlyCommand() {
        return encodeCommand(ascii("READONLY"));
    }

    /**
     * Encodes {@code SENTINEL GET-MASTER-ADDR-BY-NAME <masterName>}.
     */
    public static ByteBuffer encodeSentinelGetMasterAddrByNameCommand(String masterName) {
        return encodeCommand(ascii("SENTINEL"), ascii("GET-MASTER-ADDR-BY-NAME"), utf8(masterName));
    }

    /**
     * Encodes {@code SENTINEL REPLICAS <masterName>} to discover healthy replicas for a Sentinel master.
     */
    public static ByteBuffer encodeSentinelReplicasCommand(String masterName) {
        return encodeCommand(ascii("SENTINEL"), ascii("REPLICAS"), utf8(masterName));
    }

    /**
     * Parses a RESP2 {@code SENTINEL GET-MASTER-ADDR-BY-NAME} reply ({@code [host, port]}).
     */
    public static RedisEndpoint parseSentinelMasterAddrResponse(Object resp, String sentinelHost) throws RedisProtocolException {
        if (resp instanceof RespError error) {
            throw new RedisProtocolException("Redis SENTINEL GET-MASTER-ADDR-BY-NAME error: " + error.message());
        }
        if (resp == null) {
            throw new RedisProtocolException("Redis Sentinel returned null (unknown master name)");
        }
        if (!(resp instanceof List<?> pair) || pair.size() < 2) {
            throw new RedisProtocolException(
                "Expected 2-element RESP2 array for SENTINEL GET-MASTER-ADDR-BY-NAME, got [" + typeOf(resp) + "]"
            );
        }
        String host = normalizeReportedHost(asUtf8String(pair.get(0)), sentinelHost);
        String portStr = asUtf8String(pair.get(1));
        if (portStr == null) {
            throw new RedisProtocolException("Missing port in SENTINEL GET-MASTER-ADDR-BY-NAME reply");
        }
        final int port;
        try {
            port = Integer.parseInt(portStr);
        } catch (NumberFormatException e) {
            throw new RedisProtocolException("Invalid port [" + portStr + "] in SENTINEL GET-MASTER-ADDR-BY-NAME reply", e);
        }
        try {
            return new RedisEndpoint(host, port);
        } catch (IllegalArgumentException e) {
            throw new RedisProtocolException("Invalid master endpoint from Sentinel: " + e.getMessage(), e);
        }
    }

    /**
     * Parses a RESP2 {@code SENTINEL REPLICAS} reply into healthy, online replica {@link RedisEndpoint}s.
     * Replicas flagged with {@code s_down}, {@code o_down}, or {@code disconnected}, or whose
     * {@code master-link-status} is not {@code ok}, are excluded.
     */
    public static List<RedisEndpoint> parseSentinelReplicasResponse(Object resp, String sentinelHost) throws RedisProtocolException {
        if (resp instanceof RespError error) {
            throw new RedisProtocolException("Redis SENTINEL REPLICAS error: " + error.message());
        }
        if (resp == null) {
            return List.of();
        }
        if (!(resp instanceof List<?> replicaEntries)) {
            throw new RedisProtocolException("Expected RESP2 array for SENTINEL REPLICAS reply, got [" + typeOf(resp) + "]");
        }
        LinkedHashSet<RedisEndpoint> healthyReplicas = new LinkedHashSet<>();
        for (Object entryObj : replicaEntries) {
            if (!(entryObj instanceof List<?> fields)) {
                continue;
            }
            String ip = null;
            String portStr = null;
            String flags = null;
            String masterLinkStatus = null;
            String roleReported = null;
            for (int i = 0; i + 1 < fields.size(); i += 2) {
                String key = asUtf8String(fields.get(i));
                if (key == null) {
                    continue;
                }
                switch (key) {
                    case "ip" -> ip = asUtf8String(fields.get(i + 1));
                    case "port" -> portStr = asUtf8String(fields.get(i + 1));
                    case "flags" -> flags = asUtf8String(fields.get(i + 1));
                    case "master-link-status" -> masterLinkStatus = asUtf8String(fields.get(i + 1));
                    case "role-reported" -> roleReported = asUtf8String(fields.get(i + 1));
                    default -> {
                    }
                }
            }
            if (isUnhealthySentinelReplica(flags, masterLinkStatus, roleReported)) {
                continue;
            }
            ip = normalizeReportedHost(ip, sentinelHost);
            if (portStr == null) {
                continue;
            }
            try {
                int port = Integer.parseInt(portStr);
                healthyReplicas.add(new RedisEndpoint(ip, port));
            } catch (IllegalArgumentException e) {
                logger.debug("Skipping malformed Sentinel replica [{}:{}]: {}", ip, portStr, e.getMessage());
            }
        }
        return List.copyOf(new ArrayList<>(healthyReplicas));
    }

    private static boolean isUnhealthySentinelReplica(String flags, String masterLinkStatus, String roleReported) {
        if (flags != null) {
            for (String flag : flags.split(",")) {
                String trimmed = flag.trim().toLowerCase(Locale.ROOT);
                if ("s_down".equals(trimmed)
                    || "o_down".equals(trimmed)
                    || "disconnected".equals(trimmed)
                    || "failover_in_progress".equals(trimmed)
                    || "promoted".equals(trimmed)
                    || "reconf_sent".equals(trimmed)
                    || "reconf_inprog".equals(trimmed)
                    || "master".equals(trimmed)) {
                    return true;
                }
            }
        }
        if (masterLinkStatus != null && "ok".equalsIgnoreCase(masterLinkStatus.trim()) == false) {
            return true;
        }
        if (roleReported != null && "slave".equalsIgnoreCase(roleReported.trim()) == false) {
            return true;
        }
        return false;
    }

    private static String normalizeReportedHost(String host, String fallbackHost) {
        if (host == null) {
            return fallbackHost;
        }
        String trimmed = host.trim();
        if (trimmed.startsWith("[") && trimmed.endsWith("]") && trimmed.length() > 2) {
            trimmed = trimmed.substring(1, trimmed.length() - 1).trim();
        }
        if (trimmed.isEmpty() || "0.0.0.0".equals(trimmed) || "::".equals(trimmed) || "0:0:0:0:0:0:0:0".equals(trimmed)) {
            return fallbackHost;
        }
        return trimmed;
    }

    /**
     * Encodes a Redis {@code CLUSTER SLOTS} command for discovering open-source Redis Cluster shards.
     */
    public static ByteBuffer encodeClusterSlotsCommand() {
        return encodeCommand(ascii("CLUSTER"), ascii("SLOTS"));
    }

    /**
     * Parses a RESP2 {@code CLUSTER SLOTS} reply into deduplicated {@link ClusterShard} entries
     * (one per unique master, with all replicas belonging to that master merged and deduplicated).
     * Per Redis Cluster specification, an empty host string or {@code 0.0.0.0} falls back to {@code seedHost}.
     */
    public static List<ClusterShard> parseClusterSlotsResponse(Object resp, String seedHost) throws RedisProtocolException {
        if (resp instanceof RespError error) {
            throw new RedisProtocolException("Redis CLUSTER SLOTS error: " + error.message());
        }
        if (!(resp instanceof List<?> slotEntries)) {
            throw new RedisProtocolException("Expected RESP2 array for CLUSTER SLOTS reply, got [" + typeOf(resp) + "]");
        }
        LinkedHashMap<RedisEndpoint, LinkedHashSet<RedisEndpoint>> shardMap = new LinkedHashMap<>();
        for (Object entryObj : slotEntries) {
            if (!(entryObj instanceof List<?> entry) || entry.size() < 3) {
                throw new RedisProtocolException("Malformed CLUSTER SLOTS entry: expected array of length >= 3");
            }
            RedisEndpoint master = parseSlotNodeEndpoint(entry.get(2), seedHost, "master");
            LinkedHashSet<RedisEndpoint> replicas = shardMap.computeIfAbsent(master, k -> new LinkedHashSet<>());
            for (int i = 3; i < entry.size(); i++) {
                try {
                    RedisEndpoint replica = parseSlotNodeEndpoint(entry.get(i), seedHost, "replica");
                    if (replica.equals(master) == false) {
                        replicas.add(replica);
                    }
                } catch (RedisProtocolException e) {
                    logger.debug("Skipping malformed replica entry in CLUSTER SLOTS for master [{}]: {}", master, e.getMessage());
                }
            }
        }
        if (shardMap.isEmpty()) {
            throw new RedisProtocolException("CLUSTER SLOTS returned no master nodes");
        }
        List<ClusterShard> shards = new ArrayList<>(shardMap.size());
        for (Map.Entry<RedisEndpoint, LinkedHashSet<RedisEndpoint>> e : shardMap.entrySet()) {
            shards.add(new ClusterShard(e.getKey(), new ArrayList<>(e.getValue())));
        }
        return List.copyOf(shards);
    }

    private static RedisEndpoint parseSlotNodeEndpoint(Object nodeObj, String seedHost, String role) throws RedisProtocolException {
        if (!(nodeObj instanceof List<?> nodeInfo) || nodeInfo.size() < 2) {
            throw new RedisProtocolException("Malformed " + role + " info in CLUSTER SLOTS entry");
        }
        String host = normalizeReportedHost(asUtf8String(nodeInfo.get(0)), seedHost);
        Object portObj = nodeInfo.get(1);
        final int port;
        if (portObj instanceof Long portLong) {
            if (portLong < 1L || portLong > 65535L) {
                throw new RedisProtocolException("Invalid " + role + " port [" + portLong + "] in CLUSTER SLOTS entry");
            }
            port = portLong.intValue();
        } else {
            String portStr = asUtf8String(portObj);
            if (portStr == null) {
                throw new RedisProtocolException("Missing " + role + " port in CLUSTER SLOTS entry");
            }
            try {
                port = Integer.parseInt(portStr);
            } catch (NumberFormatException e) {
                throw new RedisProtocolException("Invalid " + role + " port [" + portStr + "] in CLUSTER SLOTS entry", e);
            }
        }
        try {
            return new RedisEndpoint(host, port);
        } catch (IllegalArgumentException e) {
            throw new RedisProtocolException("Invalid " + role + " endpoint in CLUSTER SLOTS entry: " + e.getMessage(), e);
        }
    }

    /**
     * Encodes a RediSearch KNN {@code FT.SEARCH} command:
     * <pre>
     * FT.SEARCH &lt;index&gt; "(&lt;redis_filter&gt;)=&gt;[KNN &lt;k&gt; @&lt;vector_field&gt; $vec AS __vec_dist]"
     *   PARAMS 2 vec &lt;binary_bytes&gt;
     *   RETURN 2 &lt;id_field&gt; __vec_dist
     *   SORTBY __vec_dist ASC
     *   LIMIT 0 &lt;k&gt;
     *   DIALECT 2
     * </pre>
     */
    public static ByteBuffer encodeFtSearchCommand(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter
    ) {
        String effectiveFilter = (redisFilter == null || redisFilter.isBlank()) ? "*" : redisFilter;
        String queryExpr = "(" + effectiveFilter + ")=>[KNN " + k + " @" + vectorField + " $vec AS " + VECTOR_DISTANCE_FIELD + "]";
        byte[] vectorBytes = encodeFloatVectorLittleEndian(vector);
        return encodeCommand(
            ascii("FT.SEARCH"),
            utf8(index),
            utf8(queryExpr),
            ascii("PARAMS"),
            ascii("2"),
            ascii("vec"),
            vectorBytes,
            ascii("RETURN"),
            ascii("2"),
            utf8(idField),
            ascii(VECTOR_DISTANCE_FIELD),
            ascii("SORTBY"),
            ascii(VECTOR_DISTANCE_FIELD),
            ascii("ASC"),
            ascii("LIMIT"),
            ascii("0"),
            ascii(Integer.toString(k)),
            ascii("DIALECT"),
            ascii("2")
        );
    }

    /**
     * Parses a decoded RESP2 reply from {@code FT.SEARCH} into a {@link RedisHitList}.
     * Entries with missing, negative, or non-numeric {@code id_field}, or non-finite {@code __vec_dist}
     * are skipped and logged.
     */
    public static RedisHitList parseFtSearchResponse(Object resp, String idField, DistanceMetric metric) throws RedisProtocolException {
        return parseFtSearchResponse(resp, idField, metric, Integer.MAX_VALUE);
    }

    /**
     * Parses a decoded RESP2 reply from {@code FT.SEARCH} into a {@link RedisHitList}, capping
     * retained hits to {@code maxHits} to guard against oversized replies.
     */
    public static RedisHitList parseFtSearchResponse(Object resp, String idField, DistanceMetric metric, int maxHits)
        throws RedisProtocolException {
        if (resp instanceof RespError error) {
            throw new RedisProtocolException("Redis returned error: " + error.message());
        }
        if (!(resp instanceof List<?> array)) {
            throw new RedisProtocolException("Expected RESP2 array for FT.SEARCH reply, got [" + typeOf(resp) + "]");
        }
        if (array.isEmpty()) {
            return RedisHitList.EMPTY;
        }
        if (!(array.get(0) instanceof Long)) {
            throw new RedisProtocolException("Expected integer total hit count as first element of FT.SEARCH reply");
        }
        if (array.size() == 1 || maxHits <= 0) {
            return RedisHitList.EMPTY;
        }
        if (((array.size() - 1) & 1) != 0) {
            throw new RedisProtocolException(
                "Truncated FT.SEARCH reply: expected odd array length [total, key1, fields1, ...], got [" + array.size() + "]"
            );
        }
        int expectedHits = Math.min((array.size() - 1) / 2, maxHits);
        long[] ids = new long[expectedHits];
        float[] scores = new float[expectedHits];
        int count = 0;
        int skippedCount = 0;
        String firstSkipReason = null;

        for (int i = 1; i + 1 < array.size() && count < maxHits; i += 2) {
            Object fieldsObj = array.get(i + 1);
            if (!(fieldsObj instanceof List<?> fields)) {
                skippedCount++;
                if (firstSkipReason == null) {
                    firstSkipReason = "expected field array at index [" + i + "] but got [" + typeOf(fieldsObj) + "]";
                }
                continue;
            }
            String idStr = null;
            String distStr = null;
            for (int j = 0; j + 1 < fields.size(); j += 2) {
                String fieldName = asUtf8String(fields.get(j));
                if (fieldName == null) {
                    continue;
                }
                if (idField.equals(fieldName)) {
                    idStr = asUtf8String(fields.get(j + 1));
                } else if (VECTOR_DISTANCE_FIELD.equals(fieldName)) {
                    distStr = asUtf8String(fields.get(j + 1));
                }
            }
            if (idStr == null || distStr == null) {
                skippedCount++;
                if (firstSkipReason == null) {
                    firstSkipReason = "missing [" + idField + "] or [" + VECTOR_DISTANCE_FIELD + "]";
                }
                continue;
            }
            final long extId;
            try {
                extId = Long.parseLong(idStr);
            } catch (NumberFormatException e) {
                skippedCount++;
                if (firstSkipReason == null) {
                    firstSkipReason = "non-numeric [" + idField + "] value";
                }
                continue;
            }
            if (extId < 0L) {
                skippedCount++;
                if (firstSkipReason == null) {
                    firstSkipReason = "negative [" + idField + "] value [" + extId + "]";
                }
                continue;
            }
            final float dist;
            try {
                dist = Float.parseFloat(distStr);
            } catch (NumberFormatException e) {
                skippedCount++;
                if (firstSkipReason == null) {
                    firstSkipReason = "invalid distance for ext_id [" + extId + "]";
                }
                continue;
            }
            if (Float.isFinite(dist) == false) {
                skippedCount++;
                if (firstSkipReason == null) {
                    firstSkipReason = "non-finite distance [" + dist + "] for ext_id [" + extId + "]";
                }
                continue;
            }
            float score = metric.distanceToScore(dist);
            if (count == ids.length) {
                int newCap = Math.max(8, ids.length * 2);
                ids = Arrays.copyOf(ids, newCap);
                scores = Arrays.copyOf(scores, newCap);
            }
            ids[count] = extId;
            scores[count] = score;
            count++;
        }
        if (skippedCount > 0) {
            logger.warn("Skipped [{}] malformed FT.SEARCH hit(s) on field [{}] (first reason: {})", skippedCount, idField, firstSkipReason);
        }
        return count == 0 ? RedisHitList.EMPTY : new RedisHitList(ids, scores, count);
    }

    private static String asUtf8String(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        if (value instanceof String s) {
            return s;
        }
        return value.toString();
    }

    private static String typeOf(Object obj) {
        return obj == null ? "null" : obj.getClass().getSimpleName();
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static void writeAscii(ByteArrayOutputStream out, String s) {
        out.writeBytes(s.getBytes(StandardCharsets.US_ASCII));
    }

    /**
     * Stateful, single-pass O(N) incremental RESP2 decoder supporting arbitrary TCP chunk boundaries
     * with cumulative frame size, nesting depth, and element count caps.
     */
    public static final class IncrementalDecoder {

        private static final class ArrayFrame {
            final List<Object> items;
            final int expectedCount;

            ArrayFrame(int expectedCount) {
                this.items = new ArrayList<>(Math.min(expectedCount, 1024));
                this.expectedCount = expectedCount;
            }
        }

        private final int initialCapacity;
        private byte[] buf;
        private int readPos;
        private int writePos;
        private int lineScanPos;

        private final ArrayDeque<ArrayFrame> stack = new ArrayDeque<>();
        private int pendingBulkLen = -1;
        private long currentFrameBytes;
        private int currentFrameElements;

        public IncrementalDecoder() {
            this(8192);
        }

        public IncrementalDecoder(int initialCapacity) {
            this.initialCapacity = Math.max(256, initialCapacity);
            this.buf = new byte[this.initialCapacity];
        }

        /**
         * Appends readable bytes from {@code src} into the internal buffer.
         */
        public void append(ByteBuffer src) throws RedisProtocolException {
            int len = src.remaining();
            if (len == 0) {
                return;
            }
            ensureWritable(len);
            src.get(buf, writePos, len);
            writePos += len;
        }

        /**
         * Appends raw bytes into the internal buffer.
         */
        public void append(byte[] data, int offset, int length) throws RedisProtocolException {
            if (length == 0) {
                return;
            }
            ensureWritable(length);
            System.arraycopy(data, offset, buf, writePos, length);
            writePos += length;
        }

        /**
         * Resets the decoder buffer and parser state, shrinking oversized buffers back to initial capacity.
         */
        public void reset() {
            readPos = 0;
            writePos = 0;
            lineScanPos = 0;
            stack.clear();
            pendingBulkLen = -1;
            currentFrameBytes = 0L;
            currentFrameElements = 0;
            if (buf.length > initialCapacity * 4) {
                buf = new byte[initialCapacity];
            }
        }

        /**
         * Attempts to decode one complete RESP2 frame in linear time across arbitrary TCP chunks.
         *
         * @return the decoded object ({@link String}, {@link RespError}, {@link Long}, {@code byte[]},
         *         {@link List}, or {@code null} for RESP2 null bulk/array), or {@link #INCOMPLETE} if
         *         more bytes are required.
         */
        public Object tryDecode() throws RedisProtocolException {
            while (true) {
                final Object value;
                if (pendingBulkLen >= 0) {
                    if (writePos - readPos < pendingBulkLen + 2) {
                        compactIfHalfConsumed();
                        return INCOMPLETE;
                    }
                    if (buf[readPos + pendingBulkLen] != '\r' || buf[readPos + pendingBulkLen + 1] != '\n') {
                        throw new RedisProtocolException("Missing CRLF terminator after RESP2 bulk string");
                    }
                    value = Arrays.copyOfRange(buf, readPos, readPos + pendingBulkLen);
                    readPos += pendingBulkLen + 2;
                    pendingBulkLen = -1;
                } else {
                    if (readPos >= writePos) {
                        compactIfEmpty();
                        return INCOMPLETE;
                    }
                    byte prefix = buf[readPos];
                    int lineStart = readPos + 1;
                    int searchFrom = Math.max(lineStart, lineScanPos);
                    int crlfIdx = findCrlf(searchFrom);
                    if (crlfIdx < 0) {
                        if (writePos - readPos > MAX_LINE_BYTES) {
                            throw new RedisProtocolException("RESP2 line exceeded maximum length [" + MAX_LINE_BYTES + "]");
                        }
                        lineScanPos = Math.max(lineStart, writePos - 1);
                        compactIfHalfConsumed();
                        return INCOMPLETE;
                    }
                    lineScanPos = 0;
                    int headerBytes = (crlfIdx + 2) - readPos;
                    if (headerBytes > MAX_LINE_BYTES) {
                        throw new RedisProtocolException("RESP2 line exceeded maximum length [" + MAX_LINE_BYTES + "]");
                    }
                    accountFrameBytes(headerBytes);
                    switch (prefix) {
                        case '+' -> {
                            value = new String(buf, lineStart, crlfIdx - lineStart, StandardCharsets.UTF_8);
                            readPos = crlfIdx + 2;
                        }
                        case '-' -> {
                            value = new RespError(new String(buf, lineStart, crlfIdx - lineStart, StandardCharsets.UTF_8));
                            readPos = crlfIdx + 2;
                        }
                        case ':' -> {
                            value = parseLong(lineStart, crlfIdx);
                            readPos = crlfIdx + 2;
                        }
                        case '$' -> {
                            long lenLong = parseLong(lineStart, crlfIdx);
                            readPos = crlfIdx + 2;
                            if (lenLong == -1L) {
                                value = null;
                            } else {
                                if (lenLong < 0L || lenLong > MAX_BULK_STRING_BYTES) {
                                    throw new RedisProtocolException("Invalid RESP2 bulk string length [" + lenLong + "]");
                                }
                                int len = (int) lenLong;
                                accountFrameBytes((long) len + 2L);
                                if (writePos - readPos < len + 2) {
                                    pendingBulkLen = len;
                                    compactIfHalfConsumed();
                                    return INCOMPLETE;
                                }
                                if (buf[readPos + len] != '\r' || buf[readPos + len + 1] != '\n') {
                                    throw new RedisProtocolException("Missing CRLF terminator after RESP2 bulk string");
                                }
                                value = Arrays.copyOfRange(buf, readPos, readPos + len);
                                readPos += len + 2;
                            }
                        }
                        case '*' -> {
                            long countLong = parseLong(lineStart, crlfIdx);
                            readPos = crlfIdx + 2;
                            if (countLong == -1L) {
                                value = null;
                            } else {
                                if (countLong < 0L || countLong > MAX_ARRAY_ELEMENTS) {
                                    throw new RedisProtocolException("Invalid RESP2 array length [" + countLong + "]");
                                }
                                int count = (int) countLong;
                                if (count == 0) {
                                    value = Collections.emptyList();
                                } else {
                                    if (stack.size() + 1 > MAX_NESTING_DEPTH) {
                                        throw new RedisProtocolException("RESP2 nesting depth exceeded limit [" + MAX_NESTING_DEPTH + "]");
                                    }
                                    accountElement();
                                    stack.push(new ArrayFrame(count));
                                    continue;
                                }
                            }
                        }
                        default -> throw new RedisProtocolException("Unexpected RESP2 type prefix byte [" + (char) prefix + "]");
                    }
                }

                accountElement();
                Object completed = value;
                while (stack.isEmpty() == false) {
                    ArrayFrame top = stack.peek();
                    top.items.add(completed);
                    if (top.items.size() < top.expectedCount) {
                        completed = INCOMPLETE;
                        break;
                    }
                    stack.pop();
                    completed = top.items;
                }
                if (completed != INCOMPLETE) {
                    finishTopLevelFrame();
                    return completed;
                }
            }
        }

        private void accountFrameBytes(long bytes) throws RedisProtocolException {
            currentFrameBytes += bytes;
            if (currentFrameBytes > MAX_FRAME_BYTES) {
                throw new RedisProtocolException("RESP2 frame exceeded maximum size [" + MAX_FRAME_BYTES + "] bytes");
            }
        }

        private void accountElement() throws RedisProtocolException {
            currentFrameElements++;
            if (currentFrameElements > MAX_ARRAY_ELEMENTS) {
                throw new RedisProtocolException("RESP2 frame exceeded maximum element count [" + MAX_ARRAY_ELEMENTS + "]");
            }
        }

        private void finishTopLevelFrame() {
            currentFrameBytes = 0L;
            currentFrameElements = 0;
            lineScanPos = 0;
            if (readPos == writePos) {
                readPos = 0;
                writePos = 0;
                if (buf.length > initialCapacity * 4) {
                    buf = new byte[initialCapacity];
                }
            } else if (readPos > buf.length / 2) {
                compact();
            }
        }

        private void compactIfEmpty() {
            if (readPos == writePos) {
                readPos = 0;
                writePos = 0;
                lineScanPos = 0;
            }
        }

        private void compactIfHalfConsumed() {
            if (readPos == writePos) {
                readPos = 0;
                writePos = 0;
                lineScanPos = 0;
            } else if (readPos > buf.length / 2) {
                compact();
            }
        }

        private int findCrlf(int from) {
            for (int i = from; i + 1 < writePos; i++) {
                if (buf[i] == '\r' && buf[i + 1] == '\n') {
                    return i;
                }
            }
            return -1;
        }

        private long parseLong(int start, int end) throws RedisProtocolException {
            if (start >= end) {
                throw new RedisProtocolException("Empty integer in RESP2 frame");
            }
            String s = new String(buf, start, end - start, StandardCharsets.US_ASCII);
            try {
                return Long.parseLong(s);
            } catch (NumberFormatException e) {
                throw new RedisProtocolException("Invalid integer [" + s + "] in RESP2 frame", e);
            }
        }

        private void ensureWritable(int needed) throws RedisProtocolException {
            if (buf.length - writePos >= needed) {
                return;
            }
            compact();
            if (buf.length - writePos >= needed) {
                return;
            }
            long required = (long) writePos + needed;
            if (required > MAX_FRAME_BYTES) {
                throw new RedisProtocolException("RESP2 buffer exceeded maximum size [" + MAX_FRAME_BYTES + "] bytes");
            }
            long doubled = (long) buf.length * 2L;
            int newSize = (int) Math.min(MAX_FRAME_BYTES, Math.max(doubled, required));
            buf = Arrays.copyOf(buf, newSize);
        }

        private void compact() {
            if (readPos == 0) {
                return;
            }
            int remaining = writePos - readPos;
            if (remaining > 0) {
                System.arraycopy(buf, readPos, buf, 0, remaining);
            }
            lineScanPos = Math.max(0, lineScanPos - readPos);
            readPos = 0;
            writePos = remaining;
        }
    }
}
