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

import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.test.ESTestCase;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;

public class Resp2CodecTests extends ESTestCase {

    public void testEncodeFtSearchCommandFormatAndLittleEndianVector() throws Exception {
        float[] vec = new float[] { 1.5f, -2.25f, 0.0f, 3.75f };
        ByteBuffer encoded = Resp2Codec.encodeFtSearchCommand("vec_idx", "embedding", vec, "ext_id", 25, "@category:{books}");

        Resp2Codec.IncrementalDecoder decoder = new Resp2Codec.IncrementalDecoder();
        decoder.append(encoded);
        Object decoded = decoder.tryDecode();
        assertThat(decoded, instanceOf(List.class));

        @SuppressWarnings("unchecked")
        List<byte[]> args = (List<byte[]>) decoded;
        assertThat(args.size(), equalTo(19));
        assertThat(str(args.get(0)), equalTo("FT.SEARCH"));
        assertThat(str(args.get(1)), equalTo("vec_idx"));
        assertThat(str(args.get(2)), equalTo("(@category:{books})=>[KNN 25 @embedding $vec AS __vec_dist]"));
        assertThat(str(args.get(3)), equalTo("PARAMS"));
        assertThat(str(args.get(4)), equalTo("2"));
        assertThat(str(args.get(5)), equalTo("vec"));

        byte[] vecBytes = args.get(6);
        assertThat(vecBytes.length, equalTo(vec.length * Float.BYTES));
        ByteBuffer leBuf = ByteBuffer.wrap(vecBytes).order(ByteOrder.LITTLE_ENDIAN);
        for (float expected : vec) {
            assertThat(leBuf.getFloat(), equalTo(expected));
        }

        assertThat(str(args.get(7)), equalTo("RETURN"));
        assertThat(str(args.get(8)), equalTo("2"));
        assertThat(str(args.get(9)), equalTo("ext_id"));
        assertThat(str(args.get(10)), equalTo("__vec_dist"));
        assertThat(str(args.get(11)), equalTo("SORTBY"));
        assertThat(str(args.get(12)), equalTo("__vec_dist"));
        assertThat(str(args.get(13)), equalTo("ASC"));
        assertThat(str(args.get(14)), equalTo("LIMIT"));
        assertThat(str(args.get(15)), equalTo("0"));
        assertThat(str(args.get(16)), equalTo("25"));
        assertThat(str(args.get(17)), equalTo("DIALECT"));
        assertThat(str(args.get(18)), equalTo("2"));
    }

    public void testEncodeAuthCommands() throws Exception {
        Resp2Codec.IncrementalDecoder decoder = new Resp2Codec.IncrementalDecoder();

        decoder.append(Resp2Codec.encodeAuthCommand(null, "secret".getBytes(StandardCharsets.UTF_8)));
        @SuppressWarnings("unchecked")
        List<byte[]> legacyAuth = (List<byte[]>) decoder.tryDecode();
        assertThat(legacyAuth.size(), equalTo(2));
        assertThat(str(legacyAuth.get(0)), equalTo("AUTH"));
        assertThat(str(legacyAuth.get(1)), equalTo("secret"));

        decoder.append(Resp2Codec.encodeAuthCommand("alice".getBytes(StandardCharsets.UTF_8), "s3cr3t".getBytes(StandardCharsets.UTF_8)));
        @SuppressWarnings("unchecked")
        List<byte[]> aclAuth = (List<byte[]>) decoder.tryDecode();
        assertThat(aclAuth.size(), equalTo(3));
        assertThat(str(aclAuth.get(0)), equalTo("AUTH"));
        assertThat(str(aclAuth.get(1)), equalTo("alice"));
        assertThat(str(aclAuth.get(2)), equalTo("s3cr3t"));
    }

    public void testIncrementalDecoderHandlesArbitraryChunkBoundaries() throws Exception {
        String frame = "*5\r\n+OK\r\n-ERR boom\r\n:1234567890123\r\n$-1\r\n$5\r\nhello\r\n";
        byte[] bytes = frame.getBytes(StandardCharsets.UTF_8);

        Resp2Codec.IncrementalDecoder decoder = new Resp2Codec.IncrementalDecoder(16);
        Object decoded = Resp2Codec.INCOMPLETE;
        for (int i = 0; i < bytes.length; i++) {
            decoder.append(bytes, i, 1);
            decoded = decoder.tryDecode();
            if (i < bytes.length - 1) {
                assertSame(Resp2Codec.INCOMPLETE, decoded);
            }
        }
        assertThat(decoded, instanceOf(List.class));
        @SuppressWarnings("unchecked")
        List<Object> elems = (List<Object>) decoded;
        assertThat(elems.size(), equalTo(5));
        assertThat(elems.get(0), equalTo("OK"));
        assertThat(elems.get(1), equalTo(new Resp2Codec.RespError("ERR boom")));
        assertThat(elems.get(2), equalTo(1234567890123L));
        assertThat(elems.get(3), nullValue());
        assertThat(str((byte[]) elems.get(4)), equalTo("hello"));
    }

    public void testParseFtSearchResponseAndSkipInvalidEntries() throws Exception {
        String resp = "*9\r\n"
            + ":4\r\n"
            + "$5\r\ndoc:1\r\n*4\r\n$6\r\next_id\r\n$3\r\n100\r\n$10\r\n__vec_dist\r\n$3\r\n0.2\r\n"
            + "$5\r\ndoc:2\r\n*4\r\n$6\r\next_id\r\n$2\r\n-5\r\n$10\r\n__vec_dist\r\n$3\r\n0.1\r\n"
            + "$5\r\ndoc:3\r\n*4\r\n$6\r\next_id\r\n$3\r\nabc\r\n$10\r\n__vec_dist\r\n$3\r\n0.1\r\n"
            + "$5\r\ndoc:4\r\n*4\r\n$6\r\next_id\r\n$3\r\n200\r\n$10\r\n__vec_dist\r\n$3\r\nNaN\r\n";

        Resp2Codec.IncrementalDecoder decoder = new Resp2Codec.IncrementalDecoder();
        byte[] bytes = resp.getBytes(StandardCharsets.UTF_8);
        decoder.append(bytes, 0, bytes.length);
        Object decoded = decoder.tryDecode();

        RedisHitList hits = Resp2Codec.parseFtSearchResponse(decoded, "ext_id", DistanceMetric.COSINE);
        assertThat(hits.size(), equalTo(1));
        assertThat(hits.ids()[0], equalTo(100L));
        assertThat((double) hits.scores()[0], closeTo(0.9, 1e-6));
    }

    public void testParseFtSearchErrorReplyThrowsProtocolException() throws Exception {
        Resp2Codec.IncrementalDecoder decoder = new Resp2Codec.IncrementalDecoder();
        byte[] errBytes = "-ERR unknown index name\r\n".getBytes(StandardCharsets.UTF_8);
        decoder.append(errBytes, 0, errBytes.length);
        Object decoded = decoder.tryDecode();

        Resp2Codec.RedisProtocolException ex = expectThrows(
            Resp2Codec.RedisProtocolException.class,
            () -> Resp2Codec.parseFtSearchResponse(decoded, "ext_id", DistanceMetric.COSINE)
        );
        assertTrue(ex.getMessage().contains("unknown index name"));
    }

    public void testDistanceMetricMatchesElasticsearchKnnScores() {
        // Cosine: ES (1 + cos) / 2 = max(0, 1 - dist/2)
        assertThat((double) DistanceMetric.COSINE.distanceToScore(0.0f), closeTo(1.0, 1e-6));
        assertThat((double) DistanceMetric.COSINE.distanceToScore(1.0f), closeTo(0.5, 1e-6));
        assertThat((double) DistanceMetric.COSINE.distanceToScore(2.0f), closeTo(0.0, 1e-6));
        assertThat((double) DistanceMetric.COSINE.distanceToScore(3.0f), closeTo(0.0, 1e-6));
        assertThat(DistanceMetric.COSINE.distanceToScore(Float.NaN), equalTo(0.0f));

        // L2 / l2_norm: ES 1 / (1 + ||q - v||^2) where RediSearch returns squared L2 distance
        assertThat((double) DistanceMetric.L2.distanceToScore(0.0f), closeTo(1.0, 1e-6));
        assertThat((double) DistanceMetric.L2.distanceToScore(1.0f), closeTo(0.5, 1e-6));
        assertThat((double) DistanceMetric.L2.distanceToScore(3.0f), closeTo(0.25, 1e-6));
        assertThat((double) DistanceMetric.L2.distanceToScore(-2.0f), closeTo(1.0, 1e-6));
        assertThat(DistanceMetric.L2.distanceToScore(Float.POSITIVE_INFINITY), equalTo(0.0f));

        // IP / max_inner_product: dot = 1 - dist; ES scaleMaxInnerProductScore(dot)
        // dot = 1.0 (dist=0.0) -> 2.0; dot = 0.0 (dist=1.0) -> 1.0; dot = -1.0 (dist=2.0) -> 0.5; dot = 3.0 (dist=-2.0) -> 4.0
        assertThat((double) DistanceMetric.IP.distanceToScore(0.0f), closeTo(2.0, 1e-6));
        assertThat((double) DistanceMetric.IP.distanceToScore(1.0f), closeTo(1.0, 1e-6));
        assertThat((double) DistanceMetric.IP.distanceToScore(2.0f), closeTo(0.5, 1e-6));
        assertThat((double) DistanceMetric.IP.distanceToScore(4.0f), closeTo(0.25, 1e-6));
        assertThat((double) DistanceMetric.IP.distanceToScore(-2.0f), closeTo(4.0, 1e-6));
        assertThat(DistanceMetric.IP.distanceToScore(Float.NEGATIVE_INFINITY), equalTo(0.0f));

        // dot_product (unit-normalized vectors in RediSearch IP): ES (1 + dot) / 2 = max(0, 1 - dist/2)
        assertThat((double) DistanceMetric.DOT_PRODUCT.distanceToScore(0.0f), closeTo(1.0, 1e-6));
        assertThat((double) DistanceMetric.DOT_PRODUCT.distanceToScore(1.0f), closeTo(0.5, 1e-6));
        assertThat((double) DistanceMetric.DOT_PRODUCT.distanceToScore(2.0f), closeTo(0.0, 1e-6));

        // Verify aliases parse cleanly
        assertThat(DistanceMetric.fromString("l2_norm"), equalTo(DistanceMetric.L2));
        assertThat(DistanceMetric.fromString("euclidean"), equalTo(DistanceMetric.L2));
        assertThat(DistanceMetric.fromString("max_inner_product"), equalTo(DistanceMetric.IP));
        assertThat(DistanceMetric.fromString("dot_product"), equalTo(DistanceMetric.DOT_PRODUCT));

        // Direct equivalence check against Lucene VectorSimilarityFunction.compare(q, v) on random float vectors
        for (int iter = 0; iter < 50; iter++) {
            int dim = randomIntBetween(2, 64);
            float[] q = new float[dim];
            float[] v = new float[dim];
            for (int d = 0; d < dim; d++) {
                q[d] = (randomFloat() - 0.5f) * 4.0f;
                v[d] = (randomFloat() - 0.5f) * 4.0f;
            }
            q[0] += 0.5f;
            v[0] += 0.5f;

            // 1. COSINE
            float redisCosineDist = 1.0f - VectorUtil.cosine(q, v);
            assertThat(
                (double) DistanceMetric.COSINE.distanceToScore(redisCosineDist),
                closeTo(VectorSimilarityFunction.COSINE.compare(q, v), 1e-5)
            );

            // 2. L2 / EUCLIDEAN
            float redisL2Dist = VectorUtil.squareDistance(q, v);
            assertThat(
                (double) DistanceMetric.L2.distanceToScore(redisL2Dist),
                closeTo(VectorSimilarityFunction.EUCLIDEAN.compare(q, v), 1e-5)
            );

            // 3. IP / MAXIMUM_INNER_PRODUCT (unbounded arbitrary vectors)
            float redisIpDist = 1.0f - VectorUtil.dotProduct(q, v);
            assertThat(
                (double) DistanceMetric.IP.distanceToScore(redisIpDist),
                closeTo(VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT.compare(q, v), 1e-4)
            );

            // 4. DOT_PRODUCT (unit-normalized vectors)
            float[] qNorm = normalize(q);
            float[] vNorm = normalize(v);
            float redisDotDist = 1.0f - VectorUtil.dotProduct(qNorm, vNorm);
            assertThat(
                (double) DistanceMetric.DOT_PRODUCT.distanceToScore(redisDotDist),
                closeTo(VectorSimilarityFunction.DOT_PRODUCT.compare(qNorm, vNorm), 1e-5)
            );
        }
    }

    private static float[] normalize(float[] vec) {
        double normSq = 0.0;
        for (float f : vec) {
            normSq += (double) f * f;
        }
        float invNorm = (float) (1.0 / Math.sqrt(normSq));
        float[] out = new float[vec.length];
        for (int i = 0; i < vec.length; i++) {
            out[i] = vec[i] * invNorm;
        }
        return out;
    }

    public void testEncodeAndParseClusterSlotsAndReadOnly() throws Exception {
        Resp2Codec.IncrementalDecoder cmdDecoder = new Resp2Codec.IncrementalDecoder();
        cmdDecoder.append(Resp2Codec.encodeClusterSlotsCommand());
        @SuppressWarnings("unchecked")
        List<byte[]> cmdArgs = (List<byte[]>) cmdDecoder.tryDecode();
        assertThat(cmdArgs.size(), equalTo(2));
        assertThat(str(cmdArgs.get(0)), equalTo("CLUSTER"));
        assertThat(str(cmdArgs.get(1)), equalTo("SLOTS"));

        cmdDecoder.append(Resp2Codec.encodeReadOnlyCommand());
        @SuppressWarnings("unchecked")
        List<byte[]> roArgs = (List<byte[]>) cmdDecoder.tryDecode();
        assertThat(roArgs.size(), equalTo(1));
        assertThat(str(roArgs.get(0)), equalTo("READONLY"));

        // 3 slot ranges across 2 unique masters; first master owns two non-contiguous ranges with two replicas merged
        String slotsResp = "*3\r\n"
            + "*4\r\n:0\r\n:5460\r\n*3\r\n$0\r\n\r\n:7001\r\n$2\r\nm1\r\n*3\r\n$9\r\n10.0.0.31\r\n:8001\r\n$2\r\nr1\r\n"
            + "*3\r\n:5461\r\n:10922\r\n*2\r\n$9\r\n10.0.0.22\r\n:7002\r\n"
            + "*4\r\n:10923\r\n:16383\r\n*2\r\n$7\r\n0.0.0.0\r\n:7001\r\n*2\r\n$9\r\n10.0.0.32\r\n:8002\r\n";

        Resp2Codec.IncrementalDecoder respDecoder = new Resp2Codec.IncrementalDecoder();
        byte[] bytes = slotsResp.getBytes(StandardCharsets.UTF_8);
        respDecoder.append(bytes, 0, bytes.length);
        Object decoded = respDecoder.tryDecode();

        List<ClusterShard> shards = Resp2Codec.parseClusterSlotsResponse(decoded, "10.0.0.11");
        assertThat(shards.size(), equalTo(2));
        assertThat(shards.get(0).master(), equalTo(new RedisEndpoint("10.0.0.11", 7001)));
        assertThat(shards.get(0).replicas(), equalTo(List.of(new RedisEndpoint("10.0.0.31", 8001), new RedisEndpoint("10.0.0.32", 8002))));
        assertThat(shards.get(1).master(), equalTo(new RedisEndpoint("10.0.0.22", 7002)));
        assertTrue(shards.get(1).replicas().isEmpty());

        assertThat(RedisReadFrom.fromString("master"), equalTo(RedisReadFrom.MASTER));
        assertThat(RedisReadFrom.fromString("REPLICA_PREFERRED"), equalTo(RedisReadFrom.REPLICA_PREFERRED));
        assertThat(RedisReadFrom.fromString("any"), equalTo(RedisReadFrom.ANY));
        assertThat(RedisReadFrom.fromString("replica_only"), equalTo(RedisReadFrom.REPLICA_ONLY));
        expectThrows(IllegalArgumentException.class, () -> RedisReadFrom.fromString("invalid"));
    }

    public void testEncodeAndParseSentinelResponses() throws Exception {
        Resp2Codec.IncrementalDecoder cmdDecoder = new Resp2Codec.IncrementalDecoder();
        cmdDecoder.append(Resp2Codec.encodeSentinelGetMasterAddrByNameCommand("mymaster"));
        @SuppressWarnings("unchecked")
        List<byte[]> masterCmd = (List<byte[]>) cmdDecoder.tryDecode();
        assertThat(masterCmd.size(), equalTo(3));
        assertThat(str(masterCmd.get(0)), equalTo("SENTINEL"));
        assertThat(str(masterCmd.get(1)), equalTo("GET-MASTER-ADDR-BY-NAME"));
        assertThat(str(masterCmd.get(2)), equalTo("mymaster"));

        cmdDecoder.append(Resp2Codec.encodeSentinelReplicasCommand("mymaster"));
        @SuppressWarnings("unchecked")
        List<byte[]> repCmd = (List<byte[]>) cmdDecoder.tryDecode();
        assertThat(repCmd.size(), equalTo(3));
        assertThat(str(repCmd.get(0)), equalTo("SENTINEL"));
        assertThat(str(repCmd.get(1)), equalTo("REPLICAS"));
        assertThat(str(repCmd.get(2)), equalTo("mymaster"));

        // Parse master addr reply
        Resp2Codec.IncrementalDecoder respDecoder = new Resp2Codec.IncrementalDecoder();
        byte[] masterReply = MockRedisServer.encodeSentinelMasterAddrReply(new RedisEndpoint("10.0.0.5", 6379));
        respDecoder.append(masterReply, 0, masterReply.length);
        assertThat(
            Resp2Codec.parseSentinelMasterAddrResponse(respDecoder.tryDecode(), "127.0.0.1"),
            equalTo(new RedisEndpoint("10.0.0.5", 6379))
        );

        // Parse replicas reply: only healthy replica with slave role should survive filtering
        String roleMismatchReply = "*2\r\n"
            + "*10\r\n$2\r\nip\r\n$8\r\n10.0.0.6\r\n$4\r\nport\r\n$4\r\n6379\r\n$5\r\nflags\r\n$5\r\nslave\r\n"
            + "$18\r\nmaster-link-status\r\n$2\r\nok\r\n$13\r\nrole-reported\r\n$5\r\nslave\r\n"
            + "*10\r\n$2\r\nip\r\n$9\r\n10.0.0.10\r\n$4\r\nport\r\n$4\r\n6379\r\n$5\r\nflags\r\n$5\r\nslave\r\n"
            + "$18\r\nmaster-link-status\r\n$2\r\nok\r\n$13\r\nrole-reported\r\n$6\r\nmaster\r\n";
        byte[] roleBytes = roleMismatchReply.getBytes(StandardCharsets.UTF_8);
        respDecoder.append(roleBytes, 0, roleBytes.length);
        assertThat(
            Resp2Codec.parseSentinelReplicasResponse(respDecoder.tryDecode(), "127.0.0.1"),
            equalTo(List.of(new RedisEndpoint("10.0.0.6", 6379)))
        );

        byte[] replicasReply = MockRedisServer.encodeSentinelReplicasReply(
            List.of(
                new MockRedisServer.SentinelReplicaInfo(new RedisEndpoint("10.0.0.6", 6379), "slave", "ok"),
                new MockRedisServer.SentinelReplicaInfo(new RedisEndpoint("10.0.0.7", 6379), "s_down,slave,disconnected", "ok"),
                new MockRedisServer.SentinelReplicaInfo(new RedisEndpoint("10.0.0.8", 6379), "slave", "err"),
                new MockRedisServer.SentinelReplicaInfo(new RedisEndpoint("10.0.0.9", 6379), "o_down,slave", "ok")
            )
        );
        respDecoder.append(replicasReply, 0, replicasReply.length);
        List<RedisEndpoint> healthy = Resp2Codec.parseSentinelReplicasResponse(respDecoder.tryDecode(), "127.0.0.1");
        assertThat(healthy, equalTo(List.of(new RedisEndpoint("10.0.0.6", 6379))));
    }

    public void testRedisEndpointParsing() {
        assertThat(RedisEndpoint.parse("127.0.0.1:6379"), equalTo(new RedisEndpoint("127.0.0.1", 6379)));
        assertThat(RedisEndpoint.parse("redis-master-0.local:7000"), equalTo(new RedisEndpoint("redis-master-0.local", 7000)));
        assertThat(RedisEndpoint.parse("[::1]:6379"), equalTo(new RedisEndpoint("::1", 6379)));
        assertThat(RedisEndpoint.parse("[::1]:6379").toString(), equalTo("[::1]:6379"));

        expectThrows(IllegalArgumentException.class, () -> RedisEndpoint.parse("no-port"));
        expectThrows(IllegalArgumentException.class, () -> RedisEndpoint.parse("127.0.0.1:99999"));
        expectThrows(IllegalArgumentException.class, () -> RedisEndpoint.parse(":6379"));
        expectThrows(IllegalArgumentException.class, () -> RedisEndpoint.parse("::1"));
        expectThrows(IllegalArgumentException.class, () -> new RedisEndpoint("127.0.0.1 ", 6379));
        expectThrows(IllegalArgumentException.class, () -> new RedisEndpoint("bad host", 6379));
    }

    public void testDecoderHardeningMalformedFramesAndEdgeCases() throws Exception {
        // 1. Truncated even-length FT.SEARCH reply rejected
        Resp2Codec.IncrementalDecoder dec = new Resp2Codec.IncrementalDecoder();
        byte[] truncatedFt = "*2\r\n:1\r\n$5\r\ndoc:1\r\n".getBytes(StandardCharsets.UTF_8);
        dec.append(truncatedFt, 0, truncatedFt.length);
        Object decodedTrunc = dec.tryDecode();
        expectThrows(
            Resp2Codec.RedisProtocolException.class,
            () -> Resp2Codec.parseFtSearchResponse(decodedTrunc, "ext_id", DistanceMetric.COSINE)
        );

        // 2. CLUSTER SLOTS port > Integer.MAX_VALUE throws RedisProtocolException (not ArithmeticException!)
        String hugePortSlots = "*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$9\r\n10.0.0.10\r\n:9999999999999\r\n";
        dec.reset();
        byte[] hugePortBytes = hugePortSlots.getBytes(StandardCharsets.UTF_8);
        dec.append(hugePortBytes, 0, hugePortBytes.length);
        Object hugePortDecoded = dec.tryDecode();
        expectThrows(Resp2Codec.RedisProtocolException.class, () -> Resp2Codec.parseClusterSlotsResponse(hugePortDecoded, "10.0.0.1"));

        // 3. IPv6 unspecified host "::" falls back to seed host, bracketed "[::1]" strips brackets
        String ipv6Slots = "*2\r\n*3\r\n:0\r\n:8191\r\n*2\r\n$2\r\n::\r\n:7001\r\n*3\r\n:8192\r\n:16383\r\n*2\r\n$5\r\n[::1]\r\n:7002\r\n";
        dec.reset();
        byte[] ipv6Bytes = ipv6Slots.getBytes(StandardCharsets.UTF_8);
        dec.append(ipv6Bytes, 0, ipv6Bytes.length);
        List<ClusterShard> ipv6Shards = Resp2Codec.parseClusterSlotsResponse(dec.tryDecode(), "2001:db8::1");
        assertThat(ipv6Shards.get(0).master(), equalTo(new RedisEndpoint("2001:db8::1", 7001)));
        assertThat(ipv6Shards.get(1).master(), equalTo(new RedisEndpoint("::1", 7002)));

        // 4. Empty array & null array decode cleanly
        dec.reset();
        byte[] emptyAndNull = "*0\r\n*-1\r\n".getBytes(StandardCharsets.UTF_8);
        dec.append(emptyAndNull, 0, emptyAndNull.length);
        assertThat(dec.tryDecode(), equalTo(List.of()));
        assertThat(dec.tryDecode(), nullValue());

        // 5. Deep nesting (> 16) throws RedisProtocolException
        dec.reset();
        StringBuilder deep = new StringBuilder();
        for (int i = 0; i < 18; i++) {
            deep.append("*1\r\n");
        }
        deep.append(":1\r\n");
        byte[] deepBytes = deep.toString().getBytes(StandardCharsets.UTF_8);
        dec.append(deepBytes, 0, deepBytes.length);
        expectThrows(Resp2Codec.RedisProtocolException.class, dec::tryDecode);

        // 6. Bad prefix & missing bulk CRLF rejected
        dec.reset();
        byte[] badPrefix = "!oops\r\n".getBytes(StandardCharsets.UTF_8);
        dec.append(badPrefix, 0, badPrefix.length);
        expectThrows(Resp2Codec.RedisProtocolException.class, dec::tryDecode);

        dec.reset();
        byte[] badBulk = "$3\r\nabcXX".getBytes(StandardCharsets.UTF_8);
        dec.append(badBulk, 0, badBulk.length);
        expectThrows(Resp2Codec.RedisProtocolException.class, dec::tryDecode);

        // 7. DistanceMetric clamping for negative cosine rounding & IP overflow
        assertThat(DistanceMetric.COSINE.distanceToScore(-0.0001f), equalTo(1.0f));
        assertThat(DistanceMetric.DOT_PRODUCT.distanceToScore(-0.5f), equalTo(1.0f));
        assertThat(DistanceMetric.IP.distanceToScore(-Float.MAX_VALUE), equalTo(Float.MAX_VALUE));

        // 8. Sentinel failover / reconfiguration replica flags excluded (case-insensitive)
        byte[] failoverReplicasReply = MockRedisServer.encodeSentinelReplicasReply(
            List.of(
                new MockRedisServer.SentinelReplicaInfo(new RedisEndpoint("10.0.0.6", 6379), "slave", "ok"),
                new MockRedisServer.SentinelReplicaInfo(new RedisEndpoint("10.0.0.11", 6379), "slave,FAILOVER_IN_PROGRESS", "ok"),
                new MockRedisServer.SentinelReplicaInfo(new RedisEndpoint("10.0.0.12", 6379), "slave,promoted", "ok"),
                new MockRedisServer.SentinelReplicaInfo(new RedisEndpoint("10.0.0.13", 6379), "slave,reconf_inprog", "ok")
            )
        );
        dec.reset();
        dec.append(failoverReplicasReply, 0, failoverReplicasReply.length);
        assertThat(
            Resp2Codec.parseSentinelReplicasResponse(dec.tryDecode(), "127.0.0.1"),
            equalTo(List.of(new RedisEndpoint("10.0.0.6", 6379)))
        );

        // 9. Fragmented 1-byte trickled lines decode cleanly in O(N) with incremental scan cursor
        dec.reset();
        byte[] fragmented = "+PONG_TRICKLED_LINE\r\n:42\r\n".getBytes(StandardCharsets.UTF_8);
        List<Object> trickledResults = new ArrayList<>();
        for (byte b : fragmented) {
            dec.append(new byte[] { b }, 0, 1);
            Object r;
            while ((r = dec.tryDecode()) != Resp2Codec.INCOMPLETE) {
                trickledResults.add(r);
            }
        }
        assertThat(trickledResults, equalTo(List.of("PONG_TRICKLED_LINE", 42L)));
    }

    public void testEncodeFtSearchWithKeyIdPrefixEfRuntimeAndHybridPolicy() throws Exception {
        float[] vec = new float[] { 0.25f, -0.5f, 0.75f };
        ByteBuffer encoded = Resp2Codec.encodeFtSearchCommand(
            "vec_idx",
            "embedding",
            vec,
            "ext_id",
            100,
            "@category:{cat_0}",
            "doc:",
            250,
            RedisHybridPolicy.BATCHES
        );

        Resp2Codec.IncrementalDecoder decoder = new Resp2Codec.IncrementalDecoder();
        decoder.append(encoded);
        @SuppressWarnings("unchecked")
        List<byte[]> args = (List<byte[]>) decoder.tryDecode();
        assertThat(args.size(), equalTo(18));
        assertThat(str(args.get(0)), equalTo("FT.SEARCH"));
        assertThat(str(args.get(1)), equalTo("vec_idx"));
        assertThat(
            str(args.get(2)),
            equalTo("(@category:{cat_0})=>[KNN 100 @embedding $vec HYBRID_POLICY BATCHES EF_RUNTIME 250 AS __vec_dist]")
        );
        assertThat(str(args.get(7)), equalTo("RETURN"));
        assertThat(str(args.get(8)), equalTo("1"));
        assertThat(str(args.get(9)), equalTo("__vec_dist"));
        assertThat(str(args.get(10)), equalTo("SORTBY"));
        assertThat(str(args.get(11)), equalTo("__vec_dist"));
        assertThat(str(args.get(12)), equalTo("ASC"));
        assertThat(str(args.get(13)), equalTo("LIMIT"));
        assertThat(str(args.get(14)), equalTo("0"));
        assertThat(str(args.get(15)), equalTo("100"));
        assertThat(str(args.get(16)), equalTo("DIALECT"));
        assertThat(str(args.get(17)), equalTo("2"));
    }

    public void testStreamingFtSearchDecoderKeyPrefixAndFieldModesAcrossOneByteChunks() throws Exception {
        // 1. key_id_prefix mode (RETURN 1 __vec_dist) across 1-byte chunks with malformed entries skipped
        String keyPrefixResp = "*9\r\n"
            + ":4\r\n"
            + "$7\r\ndoc:101\r\n*2\r\n$10\r\n__vec_dist\r\n$19\r\n0.14328914880752563\r\n"
            + "$7\r\nbad:202\r\n*2\r\n$10\r\n__vec_dist\r\n$3\r\n0.1\r\n"
            + "$7\r\ndoc:abc\r\n*2\r\n$10\r\n__vec_dist\r\n$3\r\n0.1\r\n"
            + "$7\r\ndoc:303\r\n*2\r\n$10\r\n__vec_dist\r\n$3\r\n0.5\r\n";
        Resp2Codec.FtSearchDecodeSpec keySpec = Resp2Codec.FtSearchDecodeSpec.of("ext_id", "doc:", DistanceMetric.COSINE, 10);
        Object decoded = trickleDecodeFtSearch(keyPrefixResp, keySpec);
        assertThat(decoded, instanceOf(RedisHitList.class));
        RedisHitList keyHits = (RedisHitList) decoded;
        assertThat(keyHits.size(), equalTo(2));
        assertThat(keyHits.ids()[0], equalTo(101L));
        assertThat((double) keyHits.scores()[0], closeTo(1.0 - 0.14328914880752563 / 2.0, 1e-6));
        assertThat(keyHits.ids()[1], equalTo(303L));
        assertThat((double) keyHits.scores()[1], closeTo(0.75, 1e-6));

        // 2. Classic id_field mode (RETURN 2 ext_id __vec_dist) across 1-byte chunks
        String fieldResp = "*7\r\n"
            + ":3\r\n"
            + "$5\r\ndoc:1\r\n*4\r\n$6\r\next_id\r\n$3\r\n500\r\n$10\r\n__vec_dist\r\n$3\r\n0.2\r\n"
            + "$5\r\ndoc:2\r\n*4\r\n$6\r\next_id\r\n$2\r\n-1\r\n$10\r\n__vec_dist\r\n$3\r\n0.1\r\n"
            + "$5\r\ndoc:3\r\n*4\r\n$10\r\n__vec_dist\r\n$5\r\n1e-05\r\n$6\r\next_id\r\n$3\r\n600\r\n";
        Resp2Codec.FtSearchDecodeSpec fieldSpec = Resp2Codec.FtSearchDecodeSpec.of("ext_id", null, DistanceMetric.COSINE, 10);
        RedisHitList fieldHits = (RedisHitList) trickleDecodeFtSearch(fieldResp, fieldSpec);
        assertThat(fieldHits.size(), equalTo(2));
        assertThat(fieldHits.ids()[0], equalTo(500L));
        assertThat((double) fieldHits.scores()[0], closeTo(0.9, 1e-6));
        assertThat(fieldHits.ids()[1], equalTo(600L));
        assertThat((double) fieldHits.scores()[1], closeTo(1.0 - 1e-5 / 2.0, 1e-6));

        // 3. Pipelined error + empty + valid reply stay strictly aligned
        Resp2Codec.IncrementalDecoder dec = new Resp2Codec.IncrementalDecoder(16);
        String pipelined = "-ERR transient\r\n*1\r\n:0\r\n*3\r\n:1\r\n$6\r\ndoc:42\r\n*2\r\n$10\r\n__vec_dist\r\n$3\r\n0.4\r\n";
        byte[] bytes = pipelined.getBytes(StandardCharsets.UTF_8);
        List<Object> frames = new ArrayList<>();
        for (byte b : bytes) {
            dec.append(new byte[] { b }, 0, 1);
            Object frame;
            while ((frame = dec.tryDecodeFtSearch(keySpec)) != Resp2Codec.INCOMPLETE) {
                frames.add(frame);
            }
        }
        assertThat(frames.size(), equalTo(3));
        assertThat(frames.get(0), equalTo(new Resp2Codec.RespError("ERR transient")));
        assertThat(((RedisHitList) frames.get(1)).isEmpty(), equalTo(true));
        RedisHitList third = (RedisHitList) frames.get(2);
        assertThat(third.size(), equalTo(1));
        assertThat(third.ids()[0], equalTo(42L));
        assertThat((double) third.scores()[0], closeTo(0.8, 1e-6));

        // 4. Randomized parseAsciiFloat parity against Float.parseFloat
        for (int i = 0; i < 2000; i++) {
            double v = (randomDouble() - 0.1) * 2.5;
            String s = Double.toString(v);
            byte[] ascii = s.getBytes(StandardCharsets.US_ASCII);
            float actual = Resp2Codec.parseAsciiFloat(ascii, 0, ascii.length);
            float expected = Float.parseFloat(s);
            assertThat("mismatch for [" + s + "]", (double) actual, closeTo(expected, 1e-6));
        }
    }

    public void testSentinelMastersAndModuleListParsing() throws Exception {
        Resp2Codec.IncrementalDecoder dec = new Resp2Codec.IncrementalDecoder();

        // 1. SENTINEL MASTERS command encoding
        dec.append(Resp2Codec.encodeSentinelMastersCommand());
        @SuppressWarnings("unchecked")
        List<byte[]> mastersCmd = (List<byte[]>) dec.tryDecode();
        assertThat(mastersCmd.size(), equalTo(2));
        assertThat(str(mastersCmd.get(0)), equalTo("SENTINEL"));
        assertThat(str(mastersCmd.get(1)), equalTo("MASTERS"));

        // 2. SENTINEL MASTERS parsing separates healthy masters from o_down/s_down masters
        byte[] mastersReply = MockRedisServer.encodeSentinelMastersReply(
            List.of(
                new MockRedisServer.SentinelMasterEntry("shard-0", new RedisEndpoint("10.0.1.1", 6379), "master"),
                new MockRedisServer.SentinelMasterEntry("shard-1", new RedisEndpoint("10.0.1.2", 6379), "master,o_down"),
                new MockRedisServer.SentinelMasterEntry("shard-2", new RedisEndpoint("10.0.1.3", 6379), "master")
            )
        );
        dec.reset();
        dec.append(mastersReply, 0, mastersReply.length);
        Resp2Codec.SentinelMastersResult parsed = Resp2Codec.parseSentinelMastersResponse(dec.tryDecode(), "127.0.0.1");
        assertThat(parsed.healthyMasters().size(), equalTo(2));
        assertThat(parsed.healthyMasters().get(0).name(), equalTo("shard-0"));
        assertThat(parsed.healthyMasters().get(0).endpoint(), equalTo(new RedisEndpoint("10.0.1.1", 6379)));
        assertThat(parsed.healthyMasters().get(1).name(), equalTo("shard-2"));
        assertThat(parsed.unhealthyCount(), equalTo(1));
        assertThat(parsed.firstUnhealthyName(), equalTo("shard-1"));
        assertThat(parsed.failoverInProgress(), equalTo(false));

        // 2b. SENTINEL MASTERS strict validation: failover_in_progress flag, role-reported != master, duplicate endpoint dedup, malformed entries
        List<Object> rawMasters = new ArrayList<>();
        rawMasters.add(
            List.of(
                "name".getBytes(StandardCharsets.UTF_8),
                "shard-a".getBytes(StandardCharsets.UTF_8),
                "ip".getBytes(StandardCharsets.UTF_8),
                "10.0.2.1".getBytes(StandardCharsets.UTF_8),
                "port".getBytes(StandardCharsets.UTF_8),
                "6379".getBytes(StandardCharsets.UTF_8),
                "flags".getBytes(StandardCharsets.UTF_8),
                "master,failover_in_progress".getBytes(StandardCharsets.UTF_8),
                "role-reported".getBytes(StandardCharsets.UTF_8),
                "master".getBytes(StandardCharsets.UTF_8)
            )
        );
        // Duplicate endpoint under different alias -> deduplicated
        rawMasters.add(
            List.of(
                "name".getBytes(StandardCharsets.UTF_8),
                "shard-a-dup".getBytes(StandardCharsets.UTF_8),
                "ip".getBytes(StandardCharsets.UTF_8),
                "10.0.2.1".getBytes(StandardCharsets.UTF_8),
                "port".getBytes(StandardCharsets.UTF_8),
                "6379".getBytes(StandardCharsets.UTF_8),
                "flags".getBytes(StandardCharsets.UTF_8),
                "master".getBytes(StandardCharsets.UTF_8),
                "role-reported".getBytes(StandardCharsets.UTF_8),
                "master".getBytes(StandardCharsets.UTF_8)
            )
        );
        // Demoted master reporting role-reported=slave -> unhealthy
        rawMasters.add(
            List.of(
                "name".getBytes(StandardCharsets.UTF_8),
                "shard-demoted".getBytes(StandardCharsets.UTF_8),
                "ip".getBytes(StandardCharsets.UTF_8),
                "10.0.2.2".getBytes(StandardCharsets.UTF_8),
                "port".getBytes(StandardCharsets.UTF_8),
                "6379".getBytes(StandardCharsets.UTF_8),
                "flags".getBytes(StandardCharsets.UTF_8),
                "master".getBytes(StandardCharsets.UTF_8),
                "role-reported".getBytes(StandardCharsets.UTF_8),
                "slave".getBytes(StandardCharsets.UTF_8)
            )
        );
        // Malformed scalar entry -> counted as unhealthy
        rawMasters.add("corrupt-entry");
        Resp2Codec.SentinelMastersResult strictParsed = Resp2Codec.parseSentinelMastersResponse(rawMasters, "127.0.0.1");
        assertThat(strictParsed.healthyMasters().size(), equalTo(1));
        assertThat(strictParsed.healthyMasters().get(0).name(), equalTo("shard-a"));
        assertThat(strictParsed.unhealthyCount(), equalTo(2));
        assertThat(strictParsed.firstUnhealthyName(), equalTo("shard-demoted"));
        assertThat(strictParsed.failoverInProgress(), equalTo(true));

        // 3. MODULE LIST detects Redis 8+ Search (>= 80000) vs legacy RediSearch 2.x (< 80000) and degrades gracefully on errors
        dec.reset();
        dec.append(Resp2Codec.encodeModuleListCommand());
        @SuppressWarnings("unchecked")
        List<byte[]> modCmd = (List<byte[]>) dec.tryDecode();
        assertThat(str(modCmd.get(0)), equalTo("MODULE"));
        assertThat(str(modCmd.get(1)), equalTo("LIST"));

        byte[] redis8Reply = MockRedisServer.encodeModuleListReply("search", 80410L);
        dec.reset();
        dec.append(redis8Reply, 0, redis8Reply.length);
        assertThat(Resp2Codec.parseModuleListHasClusterSearchCoordinator(dec.tryDecode()), equalTo(true));

        byte[] redisearch2Reply = MockRedisServer.encodeModuleListReply("search", 21012L);
        dec.reset();
        dec.append(redisearch2Reply, 0, redisearch2Reply.length);
        assertThat(Resp2Codec.parseModuleListHasClusterSearchCoordinator(dec.tryDecode()), equalTo(false));

        assertThat(Resp2Codec.parseModuleListHasClusterSearchCoordinator(new Resp2Codec.RespError("NOPERM")), equalTo(false));
        assertThat(Resp2Codec.isModuleListPermissionDenied(new Resp2Codec.RespError("NOPERM user cannot run module|list")), equalTo(true));
        assertThat(
            Resp2Codec.isModuleListPermissionDenied(
                new Resp2Codec.RedisProtocolException("Redis returned error: NOPERM this user has no permissions")
            ),
            equalTo(true)
        );
        assertThat(
            Resp2Codec.isModuleListPermissionDenied(new Resp2Codec.RedisProtocolException("Redis returned error: LOADING")),
            equalTo(false)
        );

        // 4. Deterministic natural master-name sorting for SENTINEL MASTERS and start-slot sorting for CLUSTER SLOTS
        byte[] shuffledMastersReply = MockRedisServer.encodeSentinelMastersReply(
            List.of(
                new MockRedisServer.SentinelMasterEntry("shard-10", new RedisEndpoint("10.0.3.10", 6379), "master"),
                new MockRedisServer.SentinelMasterEntry("shard-2", new RedisEndpoint("10.0.3.2", 6379), "master"),
                new MockRedisServer.SentinelMasterEntry("shard-1", new RedisEndpoint("10.0.3.1", 6379), "master,o_down"),
                new MockRedisServer.SentinelMasterEntry("shard-0", new RedisEndpoint("10.0.3.0", 6379), "master")
            )
        );
        dec.reset();
        dec.append(shuffledMastersReply, 0, shuffledMastersReply.length);
        Resp2Codec.SentinelMastersResult naturalSorted = Resp2Codec.parseSentinelMastersResponse(dec.tryDecode(), "127.0.0.1");
        assertThat(
            naturalSorted.orderedSlots().stream().map(Resp2Codec.SentinelMasterSlot::name).toList(),
            equalTo(List.of("shard-0", "shard-1", "shard-2", "shard-10"))
        );
        assertNull("unhealthy shard-1 slot must keep null placeholder", naturalSorted.orderedSlots().get(1).endpoint());
        assertThat(
            naturalSorted.healthyMasters().stream().map(Resp2Codec.SentinelMasterInfo::name).toList(),
            equalTo(List.of("shard-0", "shard-2", "shard-10"))
        );

        String unsortedSlots = "*3\r\n"
            + "*3\r\n:10923\r\n:16383\r\n*2\r\n$9\r\n10.0.0.30\r\n:7003\r\n"
            + "*3\r\n:0\r\n:5460\r\n*2\r\n$9\r\n10.0.0.10\r\n:7001\r\n"
            + "*3\r\n:5461\r\n:10922\r\n*2\r\n$9\r\n10.0.0.20\r\n:7002\r\n";
        dec.reset();
        byte[] unsortedBytes = unsortedSlots.getBytes(StandardCharsets.UTF_8);
        dec.append(unsortedBytes, 0, unsortedBytes.length);
        List<ClusterShard> sortedClusterShards = Resp2Codec.parseClusterSlotsResponse(dec.tryDecode(), "127.0.0.1");
        assertThat(sortedClusterShards.get(0).master(), equalTo(new RedisEndpoint("10.0.0.10", 7001)));
        assertThat(sortedClusterShards.get(1).master(), equalTo(new RedisEndpoint("10.0.0.20", 7002)));
        assertThat(sortedClusterShards.get(2).master(), equalTo(new RedisEndpoint("10.0.0.30", 7003)));
    }

    private static Object trickleDecodeFtSearch(String resp, Resp2Codec.FtSearchDecodeSpec spec) throws Exception {
        Resp2Codec.IncrementalDecoder dec = new Resp2Codec.IncrementalDecoder(16);
        byte[] bytes = resp.getBytes(StandardCharsets.UTF_8);
        Object decoded = Resp2Codec.INCOMPLETE;
        for (int i = 0; i < bytes.length; i++) {
            dec.append(bytes, i, 1);
            decoded = dec.tryDecodeFtSearch(spec);
            if (i < bytes.length - 1) {
                assertSame(Resp2Codec.INCOMPLETE, decoded);
            }
        }
        return decoded;
    }

    private static String str(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }
}
