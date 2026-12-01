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

import org.elasticsearch.core.Nullable;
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
    private static final byte[] VECTOR_DISTANCE_BYTES = VECTOR_DISTANCE_FIELD.getBytes(StandardCharsets.US_ASCII);
    private static final byte[] CRLF = new byte[] { '\r', '\n' };
    private static final byte[] RESP_HEADER_19_FT_SEARCH = "*19\r\n$9\r\nFT.SEARCH\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESP_HEADER_18_FT_SEARCH = "*18\r\n$9\r\nFT.SEARCH\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESP_PARAMS_2_VEC = "$6\r\nPARAMS\r\n$1\r\n2\r\n$3\r\nvec\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESP_RETURN_1_DIST_SORTBY_LIMIT_0 =
        "$6\r\nRETURN\r\n$1\r\n1\r\n$10\r\n__vec_dist\r\n$6\r\nSORTBY\r\n$10\r\n__vec_dist\r\n$3\r\nASC\r\n$5\r\nLIMIT\r\n$1\r\n0\r\n"
            .getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESP_RETURN_2_PREFIX = "$6\r\nRETURN\r\n$1\r\n2\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESP_DIST_SORTBY_LIMIT_0 =
        "$10\r\n__vec_dist\r\n$6\r\nSORTBY\r\n$10\r\n__vec_dist\r\n$3\r\nASC\r\n$5\r\nLIMIT\r\n$1\r\n0\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESP_DIALECT_2 = "$7\r\nDIALECT\r\n$1\r\n2\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final double[] POW10 = new double[] {
        1e0,
        1e1,
        1e2,
        1e3,
        1e4,
        1e5,
        1e6,
        1e7,
        1e8,
        1e9,
        1e10,
        1e11,
        1e12,
        1e13,
        1e14,
        1e15,
        1e16,
        1e17,
        1e18 };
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
     * Specification for zero-copy streaming {@code FT.SEARCH} RESP2 decoding directly into {@link RedisHitList}.
     */
    public record FtSearchDecodeSpec(
        String idField,
        byte[] idFieldBytes,
        @Nullable byte[] keyIdPrefixBytes,
        DistanceMetric metric,
        int maxHits
    ) {
        public static FtSearchDecodeSpec of(
            String idField,
            @Nullable String keyIdPrefix,
            DistanceMetric metric,
            int maxHits
        ) {
            byte[] idBytes = idField.getBytes(StandardCharsets.UTF_8);
            byte[] prefixBytes = (keyIdPrefix != null && keyIdPrefix.isEmpty() == false)
                ? keyIdPrefix.getBytes(StandardCharsets.UTF_8)
                : null;
            return new FtSearchDecodeSpec(idField, idBytes, prefixBytes, metric, maxHits);
        }
    }

    /**
     * Internal sentinel representing a semantically malformed (but validly framed) {@code FT.SEARCH}
     * reply so the connection stays aligned while the individual command fails with {@link RedisProtocolException}.
     */
    record FtSearchProtocolFailure(String message) {}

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
     * Encodes {@code SENTINEL MASTERS} to auto-discover all monitored Redis shard masters.
     */
    public static ByteBuffer encodeSentinelMastersCommand() {
        return encodeCommand(ascii("SENTINEL"), ascii("MASTERS"));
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
     * A monitored master entry discovered via {@code SENTINEL MASTERS}.
     */
    public record SentinelMasterInfo(String name, RedisEndpoint endpoint) {}

    /**
     * A named shard slot discovered via {@code SENTINEL MASTERS}, preserving deterministic slot
     * indices even when individual shards are unhealthy ({@code endpoint == null}).
     */
    public record SentinelMasterSlot(String name, @Nullable RedisEndpoint endpoint) {}

    /**
     * Parsed outcome of {@code SENTINEL MASTERS}, separating healthy shards from unhealthy/down shards
     * and flagging whether any monitored master currently reports an active failover. Both
     * {@code healthyMasters} and {@code orderedSlots} are sorted deterministically by natural master
     * name order (e.g. {@code shard-2} before {@code shard-10}).
     */
    public record SentinelMastersResult(
        List<SentinelMasterInfo> healthyMasters,
        int unhealthyCount,
        @Nullable String firstUnhealthyName,
        boolean failoverInProgress,
        List<SentinelMasterSlot> orderedSlots
    ) {}

    /**
     * Parses a RESP2 {@code SENTINEL MASTERS} reply into healthy {@link SentinelMasterInfo} entries,
     * deduplicated by both master name and {@link RedisEndpoint} and sorted deterministically by
     * natural master name order.
     * Masters flagged {@code s_down}, {@code o_down}, {@code disconnected}, {@code slave}, or
     * {@code sentinel}, or whose {@code role-reported} is not {@code master}, as well as malformed
     * entries, are counted in {@link SentinelMastersResult#unhealthyCount()} so callers can enforce
     * {@code allow_partial_results}. Masters with {@code failover_in_progress} or {@code force_failover}
     * remain usable while setting {@link SentinelMastersResult#failoverInProgress()} so callers shorten
     * topology cache TTL until promotion completes.
     */
    public static SentinelMastersResult parseSentinelMastersResponse(Object resp, String sentinelHost) throws RedisProtocolException {
        if (resp instanceof RespError error) {
            throw new RedisProtocolException("Redis SENTINEL MASTERS error: " + error.message());
        }
        if (!(resp instanceof List<?> masterEntries)) {
            throw new RedisProtocolException("Expected RESP2 array for SENTINEL MASTERS reply, got [" + typeOf(resp) + "]");
        }
        if (masterEntries.isEmpty()) {
            throw new RedisProtocolException("Redis SENTINEL MASTERS returned no monitored masters");
        }
        LinkedHashMap<String, SentinelMasterInfo> healthyByName = new LinkedHashMap<>(masterEntries.size());
        LinkedHashMap<RedisEndpoint, SentinelMasterInfo> healthyByEndpoint = new LinkedHashMap<>(masterEntries.size());
        LinkedHashMap<String, SentinelMasterSlot> slotsByName = new LinkedHashMap<>(masterEntries.size());
        int unhealthyCount = 0;
        String firstUnhealthyName = null;
        boolean failoverInProgress = false;
        for (Object entryObj : masterEntries) {
            if (!(entryObj instanceof List<?> fields)) {
                unhealthyCount++;
                if (firstUnhealthyName == null) {
                    firstUnhealthyName = "<malformed>";
                }
                continue;
            }
            String name = null;
            String ip = null;
            String portStr = null;
            String flags = null;
            String roleReported = null;
            for (int i = 0; i + 1 < fields.size(); i += 2) {
                String key = asUtf8String(fields.get(i));
                if (key == null) {
                    continue;
                }
                switch (key) {
                    case "name" -> name = asUtf8String(fields.get(i + 1));
                    case "ip" -> ip = asUtf8String(fields.get(i + 1));
                    case "port" -> portStr = asUtf8String(fields.get(i + 1));
                    case "flags" -> flags = asUtf8String(fields.get(i + 1));
                    case "role-reported" -> roleReported = asUtf8String(fields.get(i + 1));
                    default -> {
                    }
                }
            }
            if (name == null || name.isBlank()) {
                unhealthyCount++;
                if (firstUnhealthyName == null) {
                    firstUnhealthyName = "<unnamed>";
                }
                continue;
            }
            if (isUnhealthySentinelMaster(flags, roleReported)) {
                unhealthyCount++;
                if (firstUnhealthyName == null) {
                    firstUnhealthyName = name;
                }
                slotsByName.putIfAbsent(name, new SentinelMasterSlot(name, null));
                continue;
            }
            if (isSentinelMasterFailoverInProgress(flags)) {
                failoverInProgress = true;
            }
            ip = normalizeReportedHost(ip, sentinelHost);
            if (portStr == null) {
                unhealthyCount++;
                if (firstUnhealthyName == null) {
                    firstUnhealthyName = name;
                }
                slotsByName.putIfAbsent(name, new SentinelMasterSlot(name, null));
                continue;
            }
            try {
                int port = Integer.parseInt(portStr);
                RedisEndpoint ep = new RedisEndpoint(ip, port);
                SentinelMasterInfo info = new SentinelMasterInfo(name, ep);
                if (healthyByName.containsKey(name) == false && healthyByEndpoint.containsKey(ep) == false) {
                    healthyByName.put(name, info);
                    healthyByEndpoint.put(ep, info);
                    slotsByName.put(name, new SentinelMasterSlot(name, ep));
                }
            } catch (IllegalArgumentException e) {
                logger.debug("Skipping malformed Sentinel master [{}] [{}:{}]: {}", name, ip, portStr, e.getMessage());
                unhealthyCount++;
                if (firstUnhealthyName == null) {
                    firstUnhealthyName = name;
                }
                slotsByName.putIfAbsent(name, new SentinelMasterSlot(name, null));
            }
        }
        if (healthyByEndpoint.isEmpty()) {
            throw new RedisProtocolException(
                "Redis SENTINEL MASTERS returned no healthy masters"
                    + (firstUnhealthyName != null ? " (first unhealthy: " + firstUnhealthyName + ")" : "")
            );
        }
        List<SentinelMasterSlot> sortedSlots = new ArrayList<>(slotsByName.values());
        sortedSlots.sort((a, b) -> compareMasterNamesNatural(a.name(), b.name()));
        List<SentinelMasterInfo> sortedHealthy = new ArrayList<>(healthyByEndpoint.size());
        for (SentinelMasterSlot slot : sortedSlots) {
            if (slot.endpoint() != null) {
                sortedHealthy.add(new SentinelMasterInfo(slot.name(), slot.endpoint()));
            }
        }
        return new SentinelMastersResult(
            List.copyOf(sortedHealthy),
            unhealthyCount,
            firstUnhealthyName,
            failoverInProgress,
            List.copyOf(sortedSlots)
        );
    }

    /**
     * Strict total-order natural string comparator so names like {@code shard-2} sort before
     * {@code shard-10} consistently across Sentinel instances and restarts.
     */
    static int compareMasterNamesNatural(String a, String b) {
        int ia = 0;
        int ib = 0;
        int lenA = a.length();
        int lenB = b.length();
        while (ia < lenA && ib < lenB) {
            char ca = a.charAt(ia);
            char cb = b.charAt(ib);
            if (isAsciiDigit(ca) && isAsciiDigit(cb)) {
                int startA = ia;
                int startB = ib;
                while (ia < lenA && isAsciiDigit(a.charAt(ia))) {
                    ia++;
                }
                while (ib < lenB && isAsciiDigit(b.charAt(ib))) {
                    ib++;
                }
                int nzA = startA;
                while (nzA < ia && a.charAt(nzA) == '0') {
                    nzA++;
                }
                int nzB = startB;
                while (nzB < ib && b.charAt(nzB) == '0') {
                    nzB++;
                }
                int sigLenA = ia - nzA;
                int sigLenB = ib - nzB;
                if (sigLenA != sigLenB) {
                    return Integer.compare(sigLenA, sigLenB);
                }
                for (int k = 0; k < sigLenA; k++) {
                    char da = a.charAt(nzA + k);
                    char db = b.charAt(nzB + k);
                    if (da != db) {
                        return Character.compare(da, db);
                    }
                }
                int rawLenA = ia - startA;
                int rawLenB = ib - startB;
                if (rawLenA != rawLenB) {
                    return Integer.compare(rawLenA, rawLenB);
                }
            } else {
                if (ca != cb) {
                    return Character.compare(ca, cb);
                }
                ia++;
                ib++;
            }
        }
        return Integer.compare(lenA - ia, lenB - ib);
    }

    private static boolean isAsciiDigit(char c) {
        return c >= '0' && c <= '9';
    }

    private static boolean isUnhealthySentinelMaster(@Nullable String flags, @Nullable String roleReported) {
        if (flags != null) {
            for (String flag : flags.split(",")) {
                String trimmed = flag.trim().toLowerCase(Locale.ROOT);
                if ("s_down".equals(trimmed)
                    || "o_down".equals(trimmed)
                    || "disconnected".equals(trimmed)
                    || "slave".equals(trimmed)
                    || "sentinel".equals(trimmed)) {
                    return true;
                }
            }
        }
        if (roleReported != null && "master".equalsIgnoreCase(roleReported.trim()) == false) {
            return true;
        }
        return false;
    }

    private static boolean isSentinelMasterFailoverInProgress(@Nullable String flags) {
        if (flags == null) {
            return false;
        }
        for (String flag : flags.split(",")) {
            String trimmed = flag.trim().toLowerCase(Locale.ROOT);
            if ("failover_in_progress".equals(trimmed) || "force_failover".equals(trimmed)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns {@code true} if a {@code MODULE LIST} reply or exception indicates ACL permission denial.
     */
    public static boolean isModuleListPermissionDenied(@Nullable Object replyOrError) {
        String msg = null;
        if (replyOrError instanceof RespError error) {
            msg = error.message();
        } else if (replyOrError instanceof RedisProtocolException ex) {
            msg = ex.getMessage();
            if (msg != null && msg.startsWith("Redis returned error: ")) {
                msg = msg.substring("Redis returned error: ".length());
            }
        }
        if (msg == null) {
            return false;
        }
        String upper = msg.trim().toUpperCase(Locale.ROOT);
        return upper.startsWith("NOPERM") || upper.contains("NO PERMISSION") || upper.contains("ACL");
    }

    /**
     * Encodes {@code MODULE LIST} to detect Redis 8+ built-in cluster search coordination.
     */
    public static ByteBuffer encodeModuleListCommand() {
        return encodeCommand(ascii("MODULE"), ascii("LIST"));
    }

    /**
     * Returns {@code true} if a {@code MODULE LIST} RESP2 reply reports the RediSearch {@code search}
     * module at version {@code >= 80000} (Redis 8.0+, which enforces built-in cluster search coordination
     * whenever {@code cluster-enabled yes} is active). Returns {@code false} gracefully on errors,
     * ACL restrictions, or older RediSearch 2.x versions.
     */
    public static boolean parseModuleListHasClusterSearchCoordinator(Object resp) {
        if (!(resp instanceof List<?> modules)) {
            return false;
        }
        for (Object modObj : modules) {
            if (!(modObj instanceof List<?> fields)) {
                continue;
            }
            String modName = null;
            long modVer = -1L;
            for (int i = 0; i + 1 < fields.size(); i += 2) {
                String key = asUtf8String(fields.get(i));
                if (key == null) {
                    continue;
                }
                if ("name".equalsIgnoreCase(key)) {
                    modName = asUtf8String(fields.get(i + 1));
                } else if ("ver".equalsIgnoreCase(key)) {
                    Object verObj = fields.get(i + 1);
                    if (verObj instanceof Long l) {
                        modVer = l;
                    } else {
                        String verStr = asUtf8String(verObj);
                        if (verStr != null) {
                            try {
                                modVer = Long.parseLong(verStr);
                            } catch (NumberFormatException ignored) {
                            }
                        }
                    }
                }
            }
            if ("search".equalsIgnoreCase(modName) && modVer >= 80_000L) {
                return true;
            }
        }
        return false;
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
        LinkedHashMap<RedisEndpoint, Long> minSlotByMaster = new LinkedHashMap<>();
        for (Object entryObj : slotEntries) {
            if (!(entryObj instanceof List<?> entry) || entry.size() < 3) {
                throw new RedisProtocolException("Malformed CLUSTER SLOTS entry: expected array of length >= 3");
            }
            long startSlot = entry.get(0) instanceof Long l ? l : Long.MAX_VALUE;
            RedisEndpoint master = parseSlotNodeEndpoint(entry.get(2), seedHost, "master");
            LinkedHashSet<RedisEndpoint> replicas = shardMap.computeIfAbsent(master, k -> new LinkedHashSet<>());
            minSlotByMaster.merge(master, startSlot, Math::min);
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
        List<Map.Entry<RedisEndpoint, LinkedHashSet<RedisEndpoint>>> entries = new ArrayList<>(shardMap.entrySet());
        entries.sort((a, b) -> {
            int cmp = Long.compare(
                minSlotByMaster.getOrDefault(a.getKey(), Long.MAX_VALUE),
                minSlotByMaster.getOrDefault(b.getKey(), Long.MAX_VALUE)
            );
            return cmp != 0 ? cmp : a.getKey().toString().compareTo(b.getKey().toString());
        });
        List<ClusterShard> shards = new ArrayList<>(entries.size());
        for (Map.Entry<RedisEndpoint, LinkedHashSet<RedisEndpoint>> e : entries) {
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
        return encodeFtSearchCommand(index, vectorField, vector, idField, k, redisFilter, null, null, null);
    }

    /**
     * Encodes a RediSearch KNN {@code FT.SEARCH} command directly into a single pre-sized RESP2
     * {@link ByteBuffer}, optionally extracting document IDs from Redis key prefixes
     * ({@code RETURN 1 __vec_dist}, avoiding per-hit hash lookups) and setting per-query
     * {@code EF_RUNTIME} and/or {@code HYBRID_POLICY}.
     */
    public static ByteBuffer encodeFtSearchCommand(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy
    ) {
        String effectiveFilter = (redisFilter == null || redisFilter.isBlank()) ? "*" : redisFilter;
        StringBuilder qsb = new StringBuilder(effectiveFilter.length() + vectorField.length() + 64);
        qsb.append('(')
            .append(effectiveFilter)
            .append(")=>[KNN ")
            .append(k)
            .append(" @")
            .append(vectorField)
            .append(" $vec");
        if (hybridPolicy != null) {
            qsb.append(" HYBRID_POLICY ").append(hybridPolicy.redisKeyword());
        }
        if (efRuntime != null) {
            qsb.append(" EF_RUNTIME ").append(efRuntime.intValue());
        }
        qsb.append(" AS ").append(VECTOR_DISTANCE_FIELD).append(']');

        byte[] indexBytes = utf8(index);
        byte[] queryBytes = utf8(qsb.toString());
        int vecByteLen = vector.length * Float.BYTES;
        boolean useKeyPrefix = keyIdPrefix != null && keyIdPrefix.isEmpty() == false;
        byte[] idFieldBytes = useKeyPrefix ? null : utf8(idField);
        int kDigits = asciiPositiveIntLength(k);

        int totalLen = (useKeyPrefix ? RESP_HEADER_18_FT_SEARCH.length : RESP_HEADER_19_FT_SEARCH.length)
            + bulkFrameLength(indexBytes.length)
            + bulkFrameLength(queryBytes.length)
            + RESP_PARAMS_2_VEC.length
            + bulkFrameLength(vecByteLen)
            + (useKeyPrefix
                ? RESP_RETURN_1_DIST_SORTBY_LIMIT_0.length
                : RESP_RETURN_2_PREFIX.length + bulkFrameLength(idFieldBytes.length) + RESP_DIST_SORTBY_LIMIT_0.length)
            + bulkFrameLength(kDigits)
            + RESP_DIALECT_2.length;

        byte[] out = new byte[totalLen];
        int pos = 0;
        pos = copyBytes(out, pos, useKeyPrefix ? RESP_HEADER_18_FT_SEARCH : RESP_HEADER_19_FT_SEARCH);
        pos = writeBulkBytes(out, pos, indexBytes);
        pos = writeBulkBytes(out, pos, queryBytes);
        pos = copyBytes(out, pos, RESP_PARAMS_2_VEC);
        pos = writeBulkHeader(out, pos, vecByteLen);
        for (int i = 0; i < vector.length; i++) {
            int bits = Float.floatToRawIntBits(vector[i]);
            out[pos++] = (byte) bits;
            out[pos++] = (byte) (bits >>> 8);
            out[pos++] = (byte) (bits >>> 16);
            out[pos++] = (byte) (bits >>> 24);
        }
        out[pos++] = '\r';
        out[pos++] = '\n';
        if (useKeyPrefix) {
            pos = copyBytes(out, pos, RESP_RETURN_1_DIST_SORTBY_LIMIT_0);
        } else {
            pos = copyBytes(out, pos, RESP_RETURN_2_PREFIX);
            pos = writeBulkBytes(out, pos, idFieldBytes);
            pos = copyBytes(out, pos, RESP_DIST_SORTBY_LIMIT_0);
        }
        pos = writeBulkHeader(out, pos, kDigits);
        pos = writePositiveIntAscii(out, pos, k, kDigits);
        out[pos++] = '\r';
        out[pos++] = '\n';
        pos = copyBytes(out, pos, RESP_DIALECT_2);
        assert pos == totalLen : "RESP2 encoded length mismatch: " + pos + " != " + totalLen;
        return ByteBuffer.wrap(out);
    }

    private static int asciiPositiveIntLength(int v) {
        if (v < 10) return 1;
        if (v < 100) return 2;
        if (v < 1000) return 3;
        if (v < 10000) return 4;
        if (v < 100000) return 5;
        if (v < 1000000) return 6;
        if (v < 10000000) return 7;
        if (v < 100000000) return 8;
        if (v < 1000000000) return 9;
        return 10;
    }

    private static int bulkFrameLength(int payloadLen) {
        return 1 + asciiPositiveIntLength(payloadLen) + 2 + payloadLen + 2;
    }

    private static int copyBytes(byte[] dst, int pos, byte[] src) {
        System.arraycopy(src, 0, dst, pos, src.length);
        return pos + src.length;
    }

    private static int writeBulkHeader(byte[] dst, int pos, int len) {
        dst[pos++] = '$';
        int digits = asciiPositiveIntLength(len);
        pos = writePositiveIntAscii(dst, pos, len, digits);
        dst[pos++] = '\r';
        dst[pos++] = '\n';
        return pos;
    }

    private static int writeBulkBytes(byte[] dst, int pos, byte[] payload) {
        pos = writeBulkHeader(dst, pos, payload.length);
        System.arraycopy(payload, 0, dst, pos, payload.length);
        pos += payload.length;
        dst[pos++] = '\r';
        dst[pos++] = '\n';
        return pos;
    }

    private static int writePositiveIntAscii(byte[] dst, int pos, int value, int digits) {
        int end = pos + digits;
        int cur = value;
        for (int i = end - 1; i >= pos; i--) {
            dst[i] = (byte) ('0' + (cur % 10));
            cur /= 10;
        }
        return end;
    }

    /**
     * Parses a decoded RESP2 reply from {@code FT.SEARCH} into a {@link RedisHitList}.
     * Entries with missing, negative, or non-numeric {@code id_field}, or non-finite {@code __vec_dist}
     * are skipped and logged.
     */
    public static RedisHitList parseFtSearchResponse(Object resp, String idField, DistanceMetric metric) throws RedisProtocolException {
        return parseFtSearchResponse(resp, idField, null, metric, Integer.MAX_VALUE);
    }

    /**
     * Parses a decoded RESP2 reply from {@code FT.SEARCH} into a {@link RedisHitList}, capping
     * retained hits to {@code maxHits} to guard against oversized replies.
     */
    public static RedisHitList parseFtSearchResponse(Object resp, String idField, DistanceMetric metric, int maxHits)
        throws RedisProtocolException {
        return parseFtSearchResponse(resp, idField, null, metric, maxHits);
    }

    /**
     * Parses a decoded RESP2 reply from {@code FT.SEARCH} into a {@link RedisHitList}, optionally
     * extracting {@code ext_id} from the Redis key after {@code keyIdPrefix} instead of the hash field.
     */
    public static RedisHitList parseFtSearchResponse(
        Object resp,
        String idField,
        @Nullable String keyIdPrefix,
        DistanceMetric metric,
        int maxHits
    ) throws RedisProtocolException {
        if (resp instanceof RedisHitList alreadyParsed) {
            return alreadyParsed;
        }
        if (resp instanceof FtSearchProtocolFailure failure) {
            throw new RedisProtocolException(failure.message());
        }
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
        boolean useKeyPrefix = keyIdPrefix != null && keyIdPrefix.isEmpty() == false;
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
            if (useKeyPrefix) {
                String docKey = asUtf8String(array.get(i));
                if (docKey != null && docKey.startsWith(keyIdPrefix) && docKey.length() > keyIdPrefix.length()) {
                    idStr = docKey.substring(keyIdPrefix.length());
                }
            }
            String distStr = null;
            for (int j = 0; j + 1 < fields.size(); j += 2) {
                String fieldName = asUtf8String(fields.get(j));
                if (fieldName == null) {
                    continue;
                }
                if (useKeyPrefix == false && idField.equals(fieldName)) {
                    idStr = asUtf8String(fields.get(j + 1));
                } else if (VECTOR_DISTANCE_FIELD.equals(fieldName)) {
                    distStr = asUtf8String(fields.get(j + 1));
                }
            }
            if (idStr == null || distStr == null) {
                skippedCount++;
                if (firstSkipReason == null) {
                    firstSkipReason = useKeyPrefix
                        ? "missing key prefix [" + keyIdPrefix + "] or [" + VECTOR_DISTANCE_FIELD + "]"
                        : "missing [" + idField + "] or [" + VECTOR_DISTANCE_FIELD + "]";
                }
                continue;
            }
            final long extId;
            try {
                extId = Long.parseLong(idStr);
            } catch (NumberFormatException e) {
                skippedCount++;
                if (firstSkipReason == null) {
                    firstSkipReason = "non-numeric [" + (useKeyPrefix ? "key_id_prefix" : idField) + "] value";
                }
                continue;
            }
            if (extId < 0L) {
                skippedCount++;
                if (firstSkipReason == null) {
                    firstSkipReason = "negative [" + (useKeyPrefix ? "key_id_prefix" : idField) + "] value [" + extId + "]";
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

    /**
     * Parses a non-negative base-10 ASCII {@code long} directly from {@code buf[start..end)} with
     * zero allocations, returning {@code -1L} on empty, negative, non-digit, or overflow inputs.
     */
    static long parseNonNegativeAsciiLong(byte[] buf, int start, int end) {
        if (start >= end) {
            return -1L;
        }
        long val = 0L;
        for (int i = start; i < end; i++) {
            int d = buf[i] - '0';
            if (d < 0 || d > 9) {
                return -1L;
            }
            if (val > (Long.MAX_VALUE - d) / 10L) {
                return -1L;
            }
            val = val * 10L + d;
        }
        return val;
    }

    /**
     * Zero-allocation fast-path ASCII {@code float} parser for decimal distances returned by RediSearch,
     * falling back to {@link Float#parseFloat(String)} for scientific notation, large integers, or special values.
     */
    static float parseAsciiFloat(byte[] buf, int start, int end) {
        int len = end - start;
        if (len <= 0) {
            return Float.NaN;
        }
        int pos = start;
        boolean negative = false;
        byte first = buf[pos];
        if (first == '-') {
            negative = true;
            pos++;
        } else if (first == '+') {
            pos++;
        }
        if (pos >= end) {
            return Float.NaN;
        }
        long mantissa = 0L;
        int sigDigits = 0;
        int fracDigits = 0;
        boolean seenDot = false;
        boolean seenDigit = false;
        boolean roundedExtra = false;
        boolean fastOk = true;
        for (; pos < end; pos++) {
            byte b = buf[pos];
            if (b >= '0' && b <= '9') {
                seenDigit = true;
                int d = b - '0';
                if (sigDigits < 15) {
                    if (mantissa != 0L || d != 0) {
                        sigDigits++;
                        mantissa = mantissa * 10L + d;
                    }
                    if (seenDot) {
                        fracDigits++;
                        if (fracDigits > 18) {
                            fastOk = false;
                            break;
                        }
                    }
                } else if (seenDot) {
                    if (roundedExtra == false) {
                        roundedExtra = true;
                        if (d >= 5) {
                            mantissa++;
                        }
                    }
                } else {
                    fastOk = false;
                    break;
                }
            } else if (b == '.' && seenDot == false) {
                seenDot = true;
            } else {
                fastOk = false;
                break;
            }
        }
        if (fastOk && seenDigit) {
            double val = fracDigits == 0 ? (double) mantissa : ((double) mantissa) / POW10[fracDigits];
            return negative ? (float) -val : (float) val;
        }
        try {
            return Float.parseFloat(new String(buf, start, len, StandardCharsets.US_ASCII));
        } catch (NumberFormatException e) {
            return Float.NaN;
        }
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

        private static final long[] EMPTY_LONGS = new long[0];
        private static final float[] EMPTY_FLOATS = new float[0];
        private static final int FT_FIELD_NONE = 0;
        private static final int FT_FIELD_ID = 1;
        private static final int FT_FIELD_DIST = 2;

        private final int initialCapacity;
        private byte[] buf;
        private int readPos;
        private int writePos;
        private int lineScanPos;

        private final ArrayDeque<ArrayFrame> stack = new ArrayDeque<>();
        private int pendingBulkLen = -1;
        private long currentFrameBytes;
        private int currentFrameElements;

        // Streaming FT.SEARCH fast-path state (avoids intermediate List/byte[]/String allocations)
        private boolean ftActive;
        private FtSearchDecodeSpec ftSpec;
        private int ftRootExpected;
        private int ftRootSeen;
        private boolean ftInFieldsArray;
        private int ftFieldsExpected;
        private int ftFieldsSeen;
        private final int[] ftSkipRemaining = new int[MAX_NESTING_DEPTH];
        private int ftNestedSkipDepth;
        private long[] ftIds;
        private float[] ftScores;
        private int ftCount;
        private int ftSkipped;
        private String ftFirstSkipReason;
        private String ftProtocolError;
        private long ftCurrentExtId;
        private boolean ftHasExtId;
        private float ftCurrentDist;
        private boolean ftHasDist;
        private int ftCurrentFieldRole;
        private boolean ftCurrentHitBad;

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
            clearFtState();
            if (buf.length > initialCapacity * 4) {
                buf = new byte[initialCapacity];
            }
        }

        private void clearFtState() {
            ftActive = false;
            ftSpec = null;
            ftRootExpected = 0;
            ftRootSeen = 0;
            ftInFieldsArray = false;
            ftFieldsExpected = 0;
            ftFieldsSeen = 0;
            ftNestedSkipDepth = 0;
            ftIds = null;
            ftScores = null;
            ftCount = 0;
            ftSkipped = 0;
            ftFirstSkipReason = null;
            ftProtocolError = null;
            ftCurrentExtId = -1L;
            ftHasExtId = false;
            ftCurrentDist = Float.NaN;
            ftHasDist = false;
            ftCurrentFieldRole = FT_FIELD_NONE;
            ftCurrentHitBad = false;
        }

        /**
         * Attempts to decode one complete {@code FT.SEARCH} RESP2 reply directly into a {@link RedisHitList}
         * without materializing intermediate {@link List}, {@code byte[]}, or {@link String} trees.
         * <p>
         * Returns {@link #INCOMPLETE} when more bytes are required, {@link RedisHitList} for valid
         * {@code FT.SEARCH} replies, {@link RespError} for Redis {@code -ERR} replies,
         * {@link FtSearchProtocolFailure} for semantically invalid (but cleanly framed) arrays, or a
         * generic decoded RESP2 object if the root reply is not an odd-length RESP2 array.
         */
        public Object tryDecodeFtSearch(FtSearchDecodeSpec spec) throws RedisProtocolException {
            if (ftActive == false) {
                if (stack.isEmpty() == false || pendingBulkLen >= 0) {
                    return tryDecode();
                }
                if (readPos >= writePos) {
                    compactIfEmpty();
                    return INCOMPLETE;
                }
                if (buf[readPos] != '*') {
                    return tryDecode();
                }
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
                long countLong = parseLong(lineStart, crlfIdx);
                readPos = crlfIdx + 2;
                if (countLong == -1L) {
                    accountElement();
                    finishTopLevelFrame();
                    return null;
                }
                if (countLong < 0L || countLong > MAX_ARRAY_ELEMENTS) {
                    throw new RedisProtocolException("Invalid RESP2 array length [" + countLong + "]");
                }
                int count = (int) countLong;
                if (count == 0) {
                    accountElement();
                    finishTopLevelFrame();
                    return RedisHitList.EMPTY;
                }
                accountElement();
                if (((count - 1) & 1) != 0) {
                    // Validly framed even-length array: finish decoding via generic path so framing stays aligned.
                    stack.push(new ArrayFrame(count));
                    return tryDecode();
                }
                ftActive = true;
                ftSpec = spec;
                ftRootExpected = count;
                ftRootSeen = 0;
                ftInFieldsArray = false;
                ftFieldsExpected = 0;
                ftFieldsSeen = 0;
                ftNestedSkipDepth = 0;
                int expectedHits = Math.min((count - 1) / 2, Math.max(0, spec.maxHits()));
                ftIds = expectedHits > 0 ? new long[expectedHits] : EMPTY_LONGS;
                ftScores = expectedHits > 0 ? new float[expectedHits] : EMPTY_FLOATS;
                ftCount = 0;
                ftSkipped = 0;
                ftFirstSkipReason = null;
                ftProtocolError = null;
                resetFtCurrentHit();
            }

            while (true) {
                if (pendingBulkLen >= 0) {
                    if (writePos - readPos < pendingBulkLen + 2) {
                        compactIfHalfConsumed();
                        return INCOMPLETE;
                    }
                    if (buf[readPos + pendingBulkLen] != '\r' || buf[readPos + pendingBulkLen + 1] != '\n') {
                        throw new RedisProtocolException("Missing CRLF terminator after RESP2 bulk string");
                    }
                    int bulkStart = readPos;
                    int bulkEnd = readPos + pendingBulkLen;
                    readPos += pendingBulkLen + 2;
                    pendingBulkLen = -1;
                    accountElement();
                    handleFtBytesValue(bulkStart, bulkEnd);
                    Object done = advanceFtState();
                    if (done != INCOMPLETE) {
                        return done;
                    }
                    continue;
                }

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
                        readPos = crlfIdx + 2;
                        accountElement();
                        handleFtBytesValue(lineStart, crlfIdx);
                    }
                    case '-' -> {
                        readPos = crlfIdx + 2;
                        accountElement();
                        handleFtUnexpectedScalar("RespError");
                    }
                    case ':' -> {
                        long intVal = parseLong(lineStart, crlfIdx);
                        readPos = crlfIdx + 2;
                        accountElement();
                        handleFtIntegerValue(intVal);
                    }
                    case '$' -> {
                        long lenLong = parseLong(lineStart, crlfIdx);
                        readPos = crlfIdx + 2;
                        if (lenLong == -1L) {
                            accountElement();
                            handleFtNullValue();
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
                            int bulkStart = readPos;
                            int bulkEnd = readPos + len;
                            readPos += len + 2;
                            accountElement();
                            handleFtBytesValue(bulkStart, bulkEnd);
                        }
                    }
                    case '*' -> {
                        long arrLong = parseLong(lineStart, crlfIdx);
                        readPos = crlfIdx + 2;
                        if (arrLong == -1L) {
                            accountElement();
                            handleFtNullValue();
                        } else {
                            if (arrLong < 0L || arrLong > MAX_ARRAY_ELEMENTS) {
                                throw new RedisProtocolException("Invalid RESP2 array length [" + arrLong + "]");
                            }
                            int arrLen = (int) arrLong;
                            accountElement();
                            int currentDepth = 1 + (ftInFieldsArray ? 1 : 0) + ftNestedSkipDepth;
                            if (arrLen > 0 && currentDepth + 1 > MAX_NESTING_DEPTH) {
                                throw new RedisProtocolException("RESP2 nesting depth exceeded limit [" + MAX_NESTING_DEPTH + "]");
                            }
                            if (ftNestedSkipDepth == 0 && ftInFieldsArray == false && ftRootSeen > 0 && ((ftRootSeen & 1) == 0)) {
                                if (arrLen == 0) {
                                    finalizeFtHit();
                                } else {
                                    ftInFieldsArray = true;
                                    ftFieldsExpected = arrLen;
                                    ftFieldsSeen = 0;
                                    continue;
                                }
                            } else {
                                handleFtUnexpectedArray();
                                if (arrLen > 0) {
                                    ftSkipRemaining[ftNestedSkipDepth++] = arrLen;
                                    continue;
                                }
                            }
                        }
                    }
                    default -> throw new RedisProtocolException("Unexpected RESP2 type prefix byte [" + (char) prefix + "]");
                }

                Object done = advanceFtState();
                if (done != INCOMPLETE) {
                    return done;
                }
            }
        }

        private void resetFtCurrentHit() {
            ftCurrentExtId = -1L;
            ftHasExtId = false;
            ftCurrentDist = Float.NaN;
            ftHasDist = false;
            ftCurrentFieldRole = FT_FIELD_NONE;
            ftCurrentHitBad = false;
        }

        private void handleFtIntegerValue(long val) {
            if (ftNestedSkipDepth > 0 || ftProtocolError != null) {
                return;
            }
            if (ftRootSeen == 0) {
                // Valid integer total hit count
                return;
            }
            if (ftInFieldsArray == false) {
                if ((ftRootSeen & 1) != 0) {
                    resetFtCurrentHit();
                    if (ftSpec.keyIdPrefixBytes() != null) {
                        ftCurrentHitBad = true;
                        recordFtSkipReason("non-string Redis key for key_id_prefix");
                    }
                } else {
                    recordFtExpectedFieldArray("Long");
                }
                return;
            }
            if (ftCount >= ftSpec.maxHits()) {
                return;
            }
            if ((ftFieldsSeen & 1) == 0) {
                ftCurrentFieldRole = FT_FIELD_NONE;
            } else {
                if (ftCurrentFieldRole == FT_FIELD_ID) {
                    if (val >= 0L) {
                        ftCurrentExtId = val;
                        ftHasExtId = true;
                    } else {
                        ftCurrentHitBad = true;
                        recordFtSkipReason("negative [" + ftSpec.idField() + "] value [" + val + "]");
                    }
                } else if (ftCurrentFieldRole == FT_FIELD_DIST) {
                    ftCurrentDist = (float) val;
                    ftHasDist = true;
                }
                ftCurrentFieldRole = FT_FIELD_NONE;
            }
        }

        private void handleFtBytesValue(int start, int end) {
            if (ftNestedSkipDepth > 0 || ftProtocolError != null) {
                return;
            }
            if (ftRootSeen == 0) {
                ftProtocolError = "Expected integer total hit count as first element of FT.SEARCH reply";
                return;
            }
            if (ftInFieldsArray == false) {
                if ((ftRootSeen & 1) != 0) {
                    resetFtCurrentHit();
                    byte[] prefix = ftSpec.keyIdPrefixBytes();
                    if (prefix != null && ftCount < ftSpec.maxHits()) {
                        int pLen = prefix.length;
                        if (end - start > pLen && Arrays.equals(buf, start, start + pLen, prefix, 0, pLen)) {
                            long parsedId = parseNonNegativeAsciiLong(buf, start + pLen, end);
                            if (parsedId >= 0L) {
                                ftCurrentExtId = parsedId;
                                ftHasExtId = true;
                            } else {
                                ftCurrentHitBad = true;
                                recordFtSkipReason("non-numeric or negative key suffix");
                            }
                        } else {
                            ftCurrentHitBad = true;
                            recordFtSkipReason("key did not match required key_id_prefix");
                        }
                    }
                } else {
                    recordFtExpectedFieldArray("byte[]");
                }
                return;
            }
            if (ftCount >= ftSpec.maxHits()) {
                return;
            }
            if ((ftFieldsSeen & 1) == 0) {
                int len = end - start;
                if (len == VECTOR_DISTANCE_BYTES.length
                    && Arrays.equals(buf, start, end, VECTOR_DISTANCE_BYTES, 0, VECTOR_DISTANCE_BYTES.length)) {
                    ftCurrentFieldRole = FT_FIELD_DIST;
                } else if (ftSpec.keyIdPrefixBytes() == null
                    && len == ftSpec.idFieldBytes().length
                    && Arrays.equals(buf, start, end, ftSpec.idFieldBytes(), 0, ftSpec.idFieldBytes().length)) {
                    ftCurrentFieldRole = FT_FIELD_ID;
                } else {
                    ftCurrentFieldRole = FT_FIELD_NONE;
                }
            } else {
                if (ftCurrentFieldRole == FT_FIELD_ID) {
                    long parsedId = parseNonNegativeAsciiLong(buf, start, end);
                    if (parsedId >= 0L) {
                        ftCurrentExtId = parsedId;
                        ftHasExtId = true;
                    } else {
                        ftCurrentHitBad = true;
                        recordFtSkipReason("invalid or negative [" + ftSpec.idField() + "] value");
                    }
                } else if (ftCurrentFieldRole == FT_FIELD_DIST) {
                    float d = parseAsciiFloat(buf, start, end);
                    if (Float.isFinite(d)) {
                        ftCurrentDist = d;
                        ftHasDist = true;
                    } else {
                        ftCurrentHitBad = true;
                        recordFtSkipReason("invalid or non-finite [" + VECTOR_DISTANCE_FIELD + "] value");
                    }
                }
                ftCurrentFieldRole = FT_FIELD_NONE;
            }
        }

        private void handleFtNullValue() {
            if (ftNestedSkipDepth > 0 || ftProtocolError != null) {
                return;
            }
            if (ftRootSeen == 0) {
                ftProtocolError = "Expected integer total hit count as first element of FT.SEARCH reply";
            } else if (ftInFieldsArray == false) {
                if ((ftRootSeen & 1) != 0) {
                    resetFtCurrentHit();
                    if (ftSpec.keyIdPrefixBytes() != null) {
                        ftCurrentHitBad = true;
                        recordFtSkipReason("null Redis key for key_id_prefix");
                    }
                } else {
                    recordFtExpectedFieldArray("null");
                }
            } else {
                if ((ftFieldsSeen & 1) == 0) {
                    ftCurrentFieldRole = FT_FIELD_NONE;
                } else {
                    if (ftCurrentFieldRole == FT_FIELD_ID || ftCurrentFieldRole == FT_FIELD_DIST) {
                        ftCurrentHitBad = true;
                        recordFtSkipReason("null field value in FT.SEARCH reply");
                    }
                    ftCurrentFieldRole = FT_FIELD_NONE;
                }
            }
        }

        private void handleFtUnexpectedScalar(String typeName) {
            if (ftNestedSkipDepth > 0 || ftProtocolError != null) {
                return;
            }
            if (ftRootSeen == 0) {
                ftProtocolError = "Expected integer total hit count as first element of FT.SEARCH reply";
            } else if (ftInFieldsArray == false) {
                if ((ftRootSeen & 1) != 0) {
                    resetFtCurrentHit();
                    if (ftSpec.keyIdPrefixBytes() != null) {
                        ftCurrentHitBad = true;
                        recordFtSkipReason("unexpected [" + typeName + "] key");
                    }
                } else {
                    recordFtExpectedFieldArray(typeName);
                }
            } else if ((ftFieldsSeen & 1) == 0) {
                ftCurrentFieldRole = FT_FIELD_NONE;
            } else {
                if (ftCurrentFieldRole == FT_FIELD_ID || ftCurrentFieldRole == FT_FIELD_DIST) {
                    ftCurrentHitBad = true;
                    recordFtSkipReason("unexpected [" + typeName + "] field value");
                }
                ftCurrentFieldRole = FT_FIELD_NONE;
            }
        }

        private void handleFtUnexpectedArray() {
            if (ftNestedSkipDepth > 0 || ftProtocolError != null) {
                return;
            }
            if (ftRootSeen == 0) {
                ftProtocolError = "Expected integer total hit count as first element of FT.SEARCH reply";
            } else if (ftInFieldsArray == false && (ftRootSeen & 1) != 0) {
                resetFtCurrentHit();
                if (ftSpec.keyIdPrefixBytes() != null) {
                    ftCurrentHitBad = true;
                    recordFtSkipReason("unexpected array key");
                }
            } else if (ftInFieldsArray) {
                if ((ftFieldsSeen & 1) == 0) {
                    ftCurrentFieldRole = FT_FIELD_NONE;
                } else {
                    if (ftCurrentFieldRole == FT_FIELD_ID || ftCurrentFieldRole == FT_FIELD_DIST) {
                        ftCurrentHitBad = true;
                        recordFtSkipReason("unexpected array field value");
                    }
                    ftCurrentFieldRole = FT_FIELD_NONE;
                }
            }
        }

        private void recordFtExpectedFieldArray(String gotType) {
            if (ftCount < ftSpec.maxHits()) {
                ftSkipped++;
                recordFtSkipReason("expected field array at index [" + (ftRootSeen - 1) + "] but got [" + gotType + "]");
            }
        }

        private void recordFtSkipReason(String reason) {
            if (ftFirstSkipReason == null) {
                ftFirstSkipReason = reason;
            }
        }

        private void finalizeFtHit() {
            if (ftProtocolError != null || ftCount >= ftSpec.maxHits()) {
                return;
            }
            if (ftCurrentHitBad == false && ftHasExtId && ftHasDist) {
                if (ftCount == ftIds.length) {
                    int newCap = Math.max(8, ftIds.length * 2);
                    ftIds = Arrays.copyOf(ftIds, newCap);
                    ftScores = Arrays.copyOf(ftScores, newCap);
                }
                ftIds[ftCount] = ftCurrentExtId;
                ftScores[ftCount] = ftSpec.metric().distanceToScore(ftCurrentDist);
                ftCount++;
            } else {
                ftSkipped++;
                if (ftFirstSkipReason == null) {
                    ftFirstSkipReason = ftSpec.keyIdPrefixBytes() != null
                        ? "missing key_id_prefix match or [" + VECTOR_DISTANCE_FIELD + "]"
                        : "missing [" + ftSpec.idField() + "] or [" + VECTOR_DISTANCE_FIELD + "]";
                }
            }
        }

        private Object advanceFtState() {
            while (ftNestedSkipDepth > 0) {
                int rem = --ftSkipRemaining[ftNestedSkipDepth - 1];
                if (rem > 0) {
                    return INCOMPLETE;
                }
                ftNestedSkipDepth--;
            }
            if (ftInFieldsArray) {
                ftFieldsSeen++;
                if (ftFieldsSeen < ftFieldsExpected) {
                    return INCOMPLETE;
                }
                ftInFieldsArray = false;
                finalizeFtHit();
            }
            ftRootSeen++;
            if (ftRootSeen < ftRootExpected) {
                return INCOMPLETE;
            }
            Object result;
            if (ftProtocolError != null) {
                result = new FtSearchProtocolFailure(ftProtocolError);
            } else {
                if (ftSkipped > 0) {
                    logger.warn(
                        "Skipped [{}] malformed FT.SEARCH hit(s) on field [{}] (first reason: {})",
                        ftSkipped,
                        ftSpec.idField(),
                        ftFirstSkipReason
                    );
                }
                result = ftCount == 0 ? RedisHitList.EMPTY : new RedisHitList(ftIds, ftScores, ftCount);
            }
            clearFtState();
            finishTopLevelFrame();
            return result;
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
            int pos = start;
            boolean negative = false;
            byte first = buf[pos];
            if (first == '-') {
                negative = true;
                pos++;
            } else if (first == '+') {
                pos++;
            }
            if (pos >= end) {
                throw new RedisProtocolException(
                    "Invalid integer [" + new String(buf, start, end - start, StandardCharsets.US_ASCII) + "] in RESP2 frame"
                );
            }
            long limit = negative ? Long.MIN_VALUE : -Long.MAX_VALUE;
            long multMin = limit / 10L;
            long result = 0L;
            for (; pos < end; pos++) {
                int d = buf[pos] - '0';
                if (d < 0 || d > 9 || result < multMin) {
                    throw new RedisProtocolException(
                        "Invalid integer [" + new String(buf, start, end - start, StandardCharsets.US_ASCII) + "] in RESP2 frame"
                    );
                }
                result *= 10L;
                if (result < limit + d) {
                    throw new RedisProtocolException(
                        "Invalid integer [" + new String(buf, start, end - start, StandardCharsets.US_ASCII) + "] in RESP2 frame"
                    );
                }
                result -= d;
            }
            return negative ? result : -result;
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
