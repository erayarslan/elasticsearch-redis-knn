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

package org.elasticsearch.plugin.redisknn.benchmark;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.transport.TransportAddress;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.env.Environment;
import org.elasticsearch.http.HttpServerTransport;
import org.elasticsearch.node.BenchmarkNode;
import org.elasticsearch.node.Node;
import org.elasticsearch.plugin.redisknn.RedisEndpoint;
import org.elasticsearch.plugin.redisknn.RedisKnnPlugin;
import org.elasticsearch.plugin.redisknn.Resp2Codec;
import org.elasticsearch.transport.netty4.Netty4Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Local performance benchmark comparing:
 * <ol>
 *   <li><b>Elasticsearch Native KNN ({@code es_knn})</b>: {@code dense_vector} ({@code element_type=float},
 *       {@code index_options.type=hnsw}, {@code similarity=cosine}, {@code m}, {@code ef_construction},
 *       single forced-merged segment per shard) queried via ES {@code knn} query ({@code num_candidates=ef_search}).</li>
 *   <li><b>Elasticsearch + {@code redis_knn} Plugin + Redis Cluster / Standalone HNSW ({@code redis_knn})</b>:
 *       Elasticsearch index without {@code dense_vector} (only {@code ext_id: long} + lexical/filter fields)
 *       paired with a RediSearch HNSW index ({@code TYPE FLOAT32}, {@code DISTANCE_METRIC COSINE},
 *       identical {@code M}, {@code EF_CONSTRUCTION}, {@code EF_RUNTIME=ef_search}) queried via {@code redis_knn}.</li>
 * </ol>
 * <p>
 * Both engines execute over real HTTP/1.1 keep-alive against the target Elasticsearch cluster
 * (or embedded single-node fallback), identical clustered unit-normalized float32 embeddings,
 * identical {@code _source} projection (excluding raw vectors from responses), disabled ES request
 * cache, and exact brute-force Recall@10, score-parity, and zero-degradation-header verification.
 */
public final class RedisVsEsKnnLocalBenchmark {

    private static final String ES_KNN_INDEX = "bench_es_knn";
    private static final String REDIS_KNN_INDEX = "bench_redis_knn";
    private static final String REDIS_FT_INDEX = "redis_bench";
    private static final int NUM_CATEGORIES = 10;
    private static final int BULK_BATCH_SIZE = 500;
    private static final int REDIS_PIPELINE_BATCH = 500;

    private static final String[] VOCAB = new String[] {
        "running",
        "marathon",
        "trail",
        "lightweight",
        "carbon",
        "cushion",
        "waterproof",
        "breathable",
        "insulated",
        "durable",
        "ergonomic",
        "wireless",
        "portable",
        "compact",
        "precision",
        "titanium",
        "ceramic",
        "organic",
        "thermal",
        "modular",
        "synthetic",
        "ultralight",
        "aero",
        "hybrid",
        "pro",
        "elite",
        "classic",
        "studio",
        "urban",
        "alpine" };

    private static final String[] QUERY_TERMS = new String[] {
        "running trail",
        "lightweight carbon",
        "waterproof durable",
        "wireless portable",
        "insulated alpine",
        "ergonomic studio",
        "ultralight marathon",
        "thermal breathable" };

    private static final String[] RESCORE_TERMS = new String[] {
        "marathon",
        "carbon",
        "waterproof",
        "portable",
        "alpine",
        "studio",
        "trail",
        "breathable" };

    private RedisVsEsKnnLocalBenchmark() {}

    record Config(
        int docs,
        int dims,
        int clusters,
        int shards,
        int hnswM,
        int efConstruction,
        int efSearch,
        int queryCount,
        int warmupIters,
        int measureIters,
        int[] concurrencies,
        int recallSample,
        long seed,
        List<RedisEndpoint> redisNodes,
        int channelsPerNode,
        int esProcessors,
        List<String> externalEsUrls,
        boolean skipIndex,
        double minRecall,
        double maxScoreDelta,
        String cpuPinInfo,
        Path outputJson
    ) {
        static Config parse(String[] args) {
            int docs = 50_000;
            int dims = 384;
            int clusters = 64;
            int shards = 3;
            int hnswM = 16;
            int efConstruction = 200;
            int efSearch = 100;
            int queryCount = 200;
            int warmupIters = 50;
            int measureIters = 400;
            int[] concurrencies = new int[] { 1, 8 };
            int recallSample = 50;
            long seed = 42L;
            String redisHost = "127.0.0.1";
            int redisPort = 16379;
            List<RedisEndpoint> explicitRedisNodes = null;
            int channelsPerNode = 4;
            int esProcessors = 2;
            List<String> externalEsUrls = new ArrayList<>();
            boolean skipIndex = false;
            double minRecall = 0.70;
            double maxScoreDelta = 1e-4;
            String cpuPinInfo = "";
            Path outputJson = null;

            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                String key;
                String val;
                int eq = arg.indexOf('=');
                if (eq > 0) {
                    key = arg.substring(0, eq);
                    val = arg.substring(eq + 1);
                } else if (arg.equals("--skip-index")) {
                    skipIndex = true;
                    continue;
                } else if (i + 1 < args.length) {
                    key = arg;
                    val = args[++i];
                } else {
                    throw new IllegalArgumentException("Missing value for argument: " + arg);
                }

                switch (key) {
                    case "--docs" -> docs = Integer.parseInt(val);
                    case "--dims" -> dims = Integer.parseInt(val);
                    case "--clusters" -> clusters = Integer.parseInt(val);
                    case "--shards" -> shards = Integer.parseInt(val);
                    case "--m" -> hnswM = Integer.parseInt(val);
                    case "--ef-construction" -> efConstruction = Integer.parseInt(val);
                    case "--ef-search" -> efSearch = Integer.parseInt(val);
                    case "--queries" -> queryCount = Integer.parseInt(val);
                    case "--warmup-iters" -> warmupIters = Integer.parseInt(val);
                    case "--measure-iters" -> measureIters = Integer.parseInt(val);
                    case "--concurrency" -> {
                        String[] parts = val.split(",");
                        concurrencies = new int[parts.length];
                        for (int c = 0; c < parts.length; c++) {
                            concurrencies[c] = Integer.parseInt(parts[c].trim());
                        }
                    }
                    case "--recall-sample" -> recallSample = Integer.parseInt(val);
                    case "--seed" -> seed = Long.parseLong(val);
                    case "--redis-host" -> redisHost = val;
                    case "--redis-port" -> redisPort = Integer.parseInt(val);
                    case "--redis-nodes" -> {
                        List<String> specs = new ArrayList<>();
                        for (String part : val.split(",")) {
                            String trimmed = part.trim();
                            if (trimmed.isEmpty() == false) {
                                specs.add(trimmed);
                            }
                        }
                        explicitRedisNodes = RedisEndpoint.parseList(specs);
                    }
                    case "--channels-per-node" -> channelsPerNode = Integer.parseInt(val);
                    case "--es-processors" -> esProcessors = Integer.parseInt(val);
                    case "--es-url", "--es-urls" -> {
                        for (String part : val.split(",")) {
                            String trimmed = part.trim();
                            if (trimmed.isEmpty() == false) {
                                externalEsUrls.add(trimmed.endsWith("/") ? trimmed.substring(0, trimmed.length() - 1) : trimmed);
                            }
                        }
                    }
                    case "--min-recall" -> minRecall = Double.parseDouble(val);
                    case "--max-score-delta" -> maxScoreDelta = Double.parseDouble(val);
                    case "--cpu-pin-info" -> cpuPinInfo = val;
                    case "--output-json" -> outputJson = PathUtils.get(val);
                    default -> throw new IllegalArgumentException("Unknown argument: " + key);
                }
            }
            List<RedisEndpoint> resolvedRedisNodes = explicitRedisNodes != null && explicitRedisNodes.isEmpty() == false
                ? explicitRedisNodes
                : List.of(new RedisEndpoint(redisHost, redisPort));
            if (docs < 1) {
                throw new IllegalArgumentException("--docs must be >= 1, got [" + docs + "]");
            }
            if (dims < 1 || dims > 4096) {
                throw new IllegalArgumentException("--dims must be in [1, 4096], got [" + dims + "]");
            }
            if (clusters < 1) {
                throw new IllegalArgumentException("--clusters must be >= 1, got [" + clusters + "]");
            }
            if (shards < 1) {
                throw new IllegalArgumentException("--shards must be >= 1, got [" + shards + "]");
            }
            if (hnswM < 2) {
                throw new IllegalArgumentException("--m must be >= 2, got [" + hnswM + "]");
            }
            if (efConstruction < 1) {
                throw new IllegalArgumentException("--ef-construction must be >= 1, got [" + efConstruction + "]");
            }
            int minEfSearch = Math.min(10, docs);
            if (efSearch < minEfSearch) {
                throw new IllegalArgumentException("--ef-search must be >= " + minEfSearch + ", got [" + efSearch + "]");
            }
            if (queryCount < 1) {
                throw new IllegalArgumentException("--queries must be >= 1, got [" + queryCount + "]");
            }
            if (warmupIters < 0) {
                throw new IllegalArgumentException("--warmup-iters must be >= 0, got [" + warmupIters + "]");
            }
            if (measureIters < 1) {
                throw new IllegalArgumentException("--measure-iters must be >= 1, got [" + measureIters + "]");
            }
            if (recallSample < 1) {
                throw new IllegalArgumentException("--recall-sample must be >= 1, got [" + recallSample + "]");
            }
            if (concurrencies.length == 0) {
                throw new IllegalArgumentException("--concurrency must contain at least one positive integer");
            }
            for (int c : concurrencies) {
                if (c < 1) {
                    throw new IllegalArgumentException("--concurrency values must be >= 1, got [" + c + "]");
                }
            }
            if (channelsPerNode < 1) {
                throw new IllegalArgumentException("--channels-per-node must be >= 1, got [" + channelsPerNode + "]");
            }
            if (esProcessors < 1) {
                throw new IllegalArgumentException("--es-processors must be >= 1, got [" + esProcessors + "]");
            }
            return new Config(
                docs,
                dims,
                clusters,
                shards,
                hnswM,
                efConstruction,
                efSearch,
                queryCount,
                warmupIters,
                measureIters,
                concurrencies,
                Math.min(recallSample, queryCount),
                seed,
                resolvedRedisNodes,
                channelsPerNode,
                esProcessors,
                List.copyOf(externalEsUrls),
                skipIndex,
                minRecall,
                maxScoreDelta,
                cpuPinInfo,
                outputJson
            );
        }
    }

    record Dataset(
        float[][] docVectors,
        String[] titles,
        String[] categories,
        double[] prices,
        float[][] queryVectors,
        String[] queryLexical,
        String[] queryRescore
    ) {}

    record LatencyStats(
        String scenario,
        String engine,
        int concurrency,
        int requests,
        double elapsedSec,
        double qps,
        double avgMs,
        double p50Ms,
        double p95Ms,
        double p99Ms,
        double maxMs
    ) {}

    record RecallReport(double esRecallAt10, double redisRecallAt10, double maxScoreDelta, int overlappingPairs) {}

    record IndexStats(
        double esKnnIndexSec,
        double esKnnForceMergeSec,
        long esKnnStoreBytes,
        double esRedisIndexSec,
        double esRedisForceMergeSec,
        long esRedisStoreBytes,
        double redisIndexSec,
        long redisUsedMemoryBytes,
        long redisRssMemoryBytes
    ) {}

    @SuppressForbidden(reason = "CLI benchmark tool writes formatted progress and tables to stdout")
    public static void main(String[] args) throws Exception {
        LogConfigurator.configureWithoutConfig(Settings.builder().put("logger.level", "WARN").build());
        Config cfg = Config.parse(args);

        printBanner(cfg);

        // 1. Verify Redis + RediSearch (and detect Redis Cluster vs standalone shards) is reachable
        boolean redisClusterMode = verifyRedisReady(cfg.redisNodes());

        // 2. Connect to external ES cluster (--es-urls) or fall back to an embedded local ES node
        Node embeddedNode = null;
        HttpClient http = null;
        Path tempHome = null;
        List<String> esUrls;
        try {
            if (cfg.externalEsUrls().isEmpty() == false) {
                esUrls = cfg.externalEsUrls();
                System.out.printf(Locale.ROOT, "Using external Elasticsearch cluster (%d node(s)): %s%n", esUrls.size(), esUrls);
            } else {
                tempHome = Files.createTempDirectory("es-redis-knn-bench-");
                embeddedNode = startEmbeddedNode(tempHome, cfg, redisClusterMode);
                TransportAddress httpAddr = embeddedNode.injector().getInstance(HttpServerTransport.class).boundAddress().publishAddress();
                String localUrl = "http://" + httpAddr.getAddress() + ":" + httpAddr.getPort();
                esUrls = List.of(localUrl);
                System.out.printf(
                    Locale.ROOT,
                    "Started embedded Elasticsearch node (%s, node.processors=%d, Netty4 HTTP + RedisKnnPlugin)%n",
                    localUrl,
                    cfg.esProcessors()
                );
            }

            String primaryEsUrl = esUrls.get(0);
            http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(10)).build();

            waitForEsGreen(http, esUrls);

            // 3. Generate deterministic clustered unit-normalized dataset & query pool
            System.out.printf(
                Locale.ROOT,
                "Generating deterministic dataset: %,d docs x %dd float32 (%d Gaussian clusters) + %d unseen queries...%n",
                cfg.docs(),
                cfg.dims(),
                cfg.clusters(),
                cfg.queryCount()
            );
            long genStart = System.nanoTime();
            Dataset data = generateDataset(cfg);
            System.out.printf(Locale.ROOT, "Dataset generated in %.2fs%n%n", nanosToSec(System.nanoTime() - genStart));

            // 4. Create indices & load identical data into ES (native KNN), ES (no vectors), and Redis HNSW
            IndexStats indexStats;
            if (cfg.skipIndex()) {
                long esKnnBytes = fetchStoreSizeBytes(http, primaryEsUrl, ES_KNN_INDEX);
                long esRedisBytes = fetchStoreSizeBytes(http, primaryEsUrl, REDIS_KNN_INDEX);
                long[] redisMem = fetchRedisMemoryBytes(cfg.redisNodes());
                indexStats = new IndexStats(0, 0, esKnnBytes, 0, 0, esRedisBytes, 0, redisMem[0], redisMem[1]);
                System.out.println("Skipping indexing (--skip-index). Reusing existing indices.");
            } else {
                indexStats = buildAndPopulateIndices(http, esUrls, cfg, data);
            }
            printIndexSummary(indexStats);

            // 5. Verify exact brute-force ground-truth Recall@10 and ES-vs-Redis score equivalence
            RecallReport recall = verifyRecallAndScoreParity(http, esUrls, cfg, data);
            printRecallSummary(recall, cfg.recallSample());
            enforceCorrectnessGate(cfg, recall);

            // 6. Pre-build identical HTTP JSON payloads for all 5 benchmark scenarios
            int lowK = Math.min(10, cfg.docs());
            int highK = Math.min(100, cfg.docs());
            int highEf = Math.max(cfg.efSearch(), highK);
            Map<String, String[]> esPayloads = new LinkedHashMap<>();
            Map<String, String[]> redisPayloads = new LinkedHashMap<>();

            String s1 = String.format(Locale.ROOT, "1. Pure KNN (k=%d, ef=%d)", lowK, cfg.efSearch());
            esPayloads.put(s1, buildEsKnnPayloads(data, lowK, cfg.efSearch(), null));
            redisPayloads.put(s1, buildRedisKnnPayloads(data, lowK, cfg.efSearch(), null, null, null));

            String s2 = String.format(Locale.ROOT, "2. High-K KNN (k=%d, ef=%d)", highK, highEf);
            esPayloads.put(s2, buildEsKnnPayloads(data, highK, highEf, null));
            redisPayloads.put(s2, buildRedisKnnPayloads(data, highK, highEf, null, null, null));

            String s3 = String.format(Locale.ROOT, "3. Filtered KNN (10%% cat_0, k=%d, ef=%d)", lowK, cfg.efSearch());
            esPayloads.put(s3, buildEsKnnPayloads(data, lowK, cfg.efSearch(), "cat_0"));
            redisPayloads.put(s3, buildRedisKnnPayloads(data, lowK, cfg.efSearch(), "cat_0", "@category:{cat_0}", "batches"));

            String s4 = String.format(Locale.ROOT, "4. Hybrid 2-Hop (BM25+KNN, k=%d)", highK);
            esPayloads.put(s4, buildEsHybridPayloads(data, highK, highEf, false));
            redisPayloads.put(s4, buildRedisHybridPayloads(data, highK, highEf, false));

            String s5 = String.format(Locale.ROOT, "5. Hybrid Full 2-Hop (BM25+KNN+Aggs+Rescore, k=%d)", highK);
            esPayloads.put(s5, buildEsHybridPayloads(data, highK, highEf, true));
            redisPayloads.put(s5, buildRedisHybridPayloads(data, highK, highEf, true));

            // 7. Global JVM/JIT + HNSW page-cache warmup across all ES nodes before timing Scenario 1
            int globalWarmup = cfg.warmupIters() > 0 ? Math.max(300 * esUrls.size(), cfg.warmupIters() * 6) : 0;
            System.out.printf(
                Locale.ROOT,
                "%nRunning global JIT & cache warmup (%d requests/engine across pure + hybrid queries)...%n",
                globalWarmup
            );
            String esSearchPath = "/" + ES_KNN_INDEX + "/_search";
            String redisSearchPath = "/" + REDIS_KNN_INDEX + "/_search";
            runWorkload(http, esUrls, esSearchPath, esPayloads.get(s1), 4, globalWarmup, true);
            runWorkload(http, esUrls, redisSearchPath, redisPayloads.get(s1), 4, globalWarmup, false);
            runWorkload(http, esUrls, esSearchPath, esPayloads.get(s5), 4, globalWarmup / 2, true);
            runWorkload(http, esUrls, redisSearchPath, redisPayloads.get(s5), 4, globalWarmup / 2, false);

            // 8. Run per-scenario warmup & timed measurements across all scenarios and concurrency levels
            List<LatencyStats> results = new ArrayList<>();
            for (String scenario : esPayloads.keySet()) {
                String[] esBodies = esPayloads.get(scenario);
                String[] redisBodies = redisPayloads.get(scenario);

                // Warmup both engines before timing this scenario
                runWorkload(http, esUrls, esSearchPath, esBodies, 2, cfg.warmupIters(), true);
                runWorkload(http, esUrls, redisSearchPath, redisBodies, 2, cfg.warmupIters(), false);

                for (int conc : cfg.concurrencies()) {
                    LatencyStats esStat = measureWorkload(
                        scenario,
                        "es_knn",
                        http,
                        esUrls,
                        esSearchPath,
                        esBodies,
                        conc,
                        cfg.measureIters(),
                        true
                    );
                    LatencyStats redisStat = measureWorkload(
                        scenario,
                        "redis_knn",
                        http,
                        esUrls,
                        redisSearchPath,
                        redisBodies,
                        conc,
                        cfg.measureIters(),
                        false
                    );
                    results.add(esStat);
                    results.add(redisStat);
                }
            }

            printComparisonTable(results);

            if (cfg.outputJson() != null) {
                writeJsonReport(cfg, indexStats, recall, results);
                System.out.printf(Locale.ROOT, "%nSaved JSON benchmark report to: %s%n", cfg.outputJson().toAbsolutePath());
            }
        } finally {
            if (http != null) {
                http.close();
            }
            if (embeddedNode != null) {
                IOUtils.closeWhileHandlingException(embeddedNode);
                embeddedNode.awaitClose(15, TimeUnit.SECONDS);
            }
            if (tempHome != null) {
                deleteRecursively(tempHome);
            }
        }
    }

    private static Node startEmbeddedNode(Path tempHome, Config cfg, boolean redisClusterMode) throws Exception {
        Path configDir = tempHome.resolve("config");
        Files.createDirectories(configDir);

        RedisEndpoint firstRedis = cfg.redisNodes().get(0);
        Settings.Builder builder = Settings.builder()
            .put("cluster.name", "redis-knn-local-benchmark")
            .put("node.name", "bench-node-0")
            .put(Environment.PATH_HOME_SETTING.getKey(), tempHome.toAbsolutePath().toString())
            .put("path.data", tempHome.resolve("data").toAbsolutePath().toString())
            .put("node.processors", cfg.esProcessors())
            .put("discovery.type", "single-node")
            .put("transport.type", "netty4")
            .put("transport.port", "0")
            .put("http.type", "netty4")
            .put("http.host", "127.0.0.1")
            .put("http.port", "0")
            .put("cluster.routing.allocation.disk.threshold_enabled", false)
            .put("indices.breaker.total.use_real_memory", false)
            .put("redis_knn.host", firstRedis.host())
            .put("redis_knn.port", firstRedis.port())
            .put("redis_knn.timeout", "5s")
            .put("redis_knn.channels_per_node", cfg.channelsPerNode())
            .put("redis_knn.max_in_flight_per_channel", 256)
            .put("redis_knn.max_connections", Math.max(16, cfg.channelsPerNode() * 2))
            .put("redis_knn.fallback_on_error", false);
        if (redisClusterMode || cfg.redisNodes().size() > 1) {
            List<String> nodeSpecs = cfg.redisNodes().stream().map(RedisEndpoint::toString).toList();
            builder.put("redis_knn.cluster.enabled", redisClusterMode)
                .putList("redis_knn.nodes", nodeSpecs);
        }
        Settings settings = builder.build();

        Node node = new BenchmarkNode(settings, configDir, List.of(Netty4Plugin.class, RedisKnnPlugin.class));
        node.start();
        return node;
    }

    private static Dataset generateDataset(Config cfg) {
        Random rnd = new Random(cfg.seed());
        int dims = cfg.dims();
        int clusters = cfg.clusters();

        float[][] centroids = new float[clusters][dims];
        for (int c = 0; c < clusters; c++) {
            for (int d = 0; d < dims; d++) {
                centroids[c][d] = (float) rnd.nextGaussian();
            }
            normalizeInPlace(centroids[c]);
        }

        float[][] docVectors = new float[cfg.docs()][dims];
        String[] titles = new String[cfg.docs()];
        String[] categories = new String[cfg.docs()];
        double[] prices = new double[cfg.docs()];

        // Dimension-scaled Gaussian noise so intra-cluster cosine similarity stays realistic (~0.75-0.90)
        // regardless of vector dimension (128d, 384d, 768d, etc.).
        double noiseSigma = 0.75 / Math.sqrt(dims);
        for (int i = 0; i < cfg.docs(); i++) {
            float[] center = centroids[i % clusters];
            float[] vec = docVectors[i];
            for (int d = 0; d < dims; d++) {
                vec[d] = center[d] + (float) (rnd.nextGaussian() * noiseSigma);
            }
            normalizeInPlace(vec);

            categories[i] = "cat_" + (i % NUM_CATEGORIES);
            prices[i] = Math.round((15.0 + rnd.nextDouble() * 485.0) * 100.0) / 100.0;
            String w1 = VOCAB[rnd.nextInt(VOCAB.length)];
            String w2 = VOCAB[rnd.nextInt(VOCAB.length)];
            String w3 = VOCAB[rnd.nextInt(VOCAB.length)];
            String w4 = VOCAB[rnd.nextInt(VOCAB.length)];
            titles[i] = w1 + " " + w2 + " " + w3 + " " + w4 + " item " + i;
        }

        float[][] queryVectors = new float[cfg.queryCount()][dims];
        String[] queryLexical = new String[cfg.queryCount()];
        String[] queryRescore = new String[cfg.queryCount()];
        for (int q = 0; q < cfg.queryCount(); q++) {
            float[] center = centroids[rnd.nextInt(clusters)];
            float[] vec = queryVectors[q];
            for (int d = 0; d < dims; d++) {
                vec[d] = center[d] + (float) (rnd.nextGaussian() * noiseSigma);
            }
            normalizeInPlace(vec);
            queryLexical[q] = QUERY_TERMS[q % QUERY_TERMS.length];
            queryRescore[q] = RESCORE_TERMS[q % RESCORE_TERMS.length];
        }

        return new Dataset(docVectors, titles, categories, prices, queryVectors, queryLexical, queryRescore);
    }

    private static void normalizeInPlace(float[] v) {
        double sumSq = 0.0;
        for (float f : v) {
            sumSq += (double) f * f;
        }
        float invNorm = sumSq > 0.0 ? (float) (1.0 / Math.sqrt(sumSq)) : 1.0f;
        for (int i = 0; i < v.length; i++) {
            v[i] *= invNorm;
        }
    }

    @SuppressForbidden(reason = "CLI benchmark tool prints indexing progress to stdout")
    private static IndexStats buildAndPopulateIndices(HttpClient http, List<String> esUrls, Config cfg, Dataset data) throws Exception {
        String esBaseUrl = esUrls.get(0);
        // Delete any pre-existing indices cleanly
        httpRequest(http, "DELETE", esBaseUrl + "/" + ES_KNN_INDEX, null, true);
        httpRequest(http, "DELETE", esBaseUrl + "/" + REDIS_KNN_INDEX, null, true);

        // Enforce strict 1-shard-per-node placement whenever ES node count matches shard count (e.g. 3 nodes / 3 shards)
        String perNodePlacement = esUrls.size() >= cfg.shards()
            ? ",\n                \"index.routing.allocation.total_shards_per_node\": 1"
            : "";

        // 1. Create ES native KNN index (unquantized FLOAT32 HNSW, COSINE, M, ef_construction)
        String esKnnMapping = String.format(Locale.ROOT, """
            {
              "settings": {
                "index.number_of_shards": %d,
                "index.number_of_replicas": 0,
                "index.refresh_interval": "-1",
                "index.requests.cache.enable": false%s
              },
              "mappings": {
                "properties": {
                  "ext_id": { "type": "long" },
                  "title": { "type": "text" },
                  "category": { "type": "keyword" },
                  "price": { "type": "double" },
                  "embedding": {
                    "type": "dense_vector",
                    "dims": %d,
                    "element_type": "float",
                    "index": true,
                    "similarity": "cosine",
                    "index_options": {
                      "type": "hnsw",
                      "m": %d,
                      "ef_construction": %d
                    }
                  }
                }
              }
            }
            """, cfg.shards(), perNodePlacement, cfg.dims(), cfg.hnswM(), cfg.efConstruction());
        httpRequest(http, "PUT", esBaseUrl + "/" + ES_KNN_INDEX, esKnnMapping, false);

        // 2. Create ES index for redis_knn (identical settings & fields, NO dense_vector)
        String esRedisMapping = String.format(Locale.ROOT, """
            {
              "settings": {
                "index.number_of_shards": %d,
                "index.number_of_replicas": 0,
                "index.refresh_interval": "-1",
                "index.requests.cache.enable": false%s
              },
              "mappings": {
                "properties": {
                  "ext_id": { "type": "long" },
                  "title": { "type": "text" },
                  "category": { "type": "keyword" },
                  "price": { "type": "double" }
                }
              }
            }
            """, cfg.shards(), perNodePlacement);
        httpRequest(http, "PUT", esBaseUrl + "/" + REDIS_KNN_INDEX, esRedisMapping, false);

        // 3. Bulk index bench_es_knn
        System.out.printf(Locale.ROOT, "Indexing %,d docs into [%s] (%d ES shards, native HNSW)...%n", cfg.docs(), ES_KNN_INDEX, cfg.shards());
        long t0 = System.nanoTime();
        bulkIndexEs(http, esBaseUrl, ES_KNN_INDEX, data, true);
        httpRequest(http, "POST", esBaseUrl + "/" + ES_KNN_INDEX + "/_refresh", "", false);
        double esKnnIndexSec = nanosToSec(System.nanoTime() - t0);

        long tFm0 = System.nanoTime();
        httpRequest(http, "POST", esBaseUrl + "/" + ES_KNN_INDEX + "/_forcemerge?max_num_segments=1", "", false);
        double esKnnForceMergeSec = nanosToSec(System.nanoTime() - tFm0);
        long esKnnStoreBytes = fetchStoreSizeBytes(http, esBaseUrl, ES_KNN_INDEX);

        // 4. Bulk index bench_redis_knn (ES lexical + ext_id side)
        System.out.printf(
            Locale.ROOT,
            "Indexing %,d docs into [%s] (%d ES shards, without vectors)...%n",
            cfg.docs(),
            REDIS_KNN_INDEX,
            cfg.shards()
        );
        long t1 = System.nanoTime();
        bulkIndexEs(http, esBaseUrl, REDIS_KNN_INDEX, data, false);
        httpRequest(http, "POST", esBaseUrl + "/" + REDIS_KNN_INDEX + "/_refresh", "", false);
        double esRedisIndexSec = nanosToSec(System.nanoTime() - t1);

        long tFm1 = System.nanoTime();
        httpRequest(http, "POST", esBaseUrl + "/" + REDIS_KNN_INDEX + "/_forcemerge?max_num_segments=1", "", false);
        double esRedisForceMergeSec = nanosToSec(System.nanoTime() - tFm1);
        long esRedisStoreBytes = fetchStoreSizeBytes(http, esBaseUrl, REDIS_KNN_INDEX);

        // 5. Reset & populate Redis RediSearch HNSW index across all configured Redis shard(s)
        System.out.printf(
            Locale.ROOT,
            "Indexing %,d vectors into %d Redis shard(s) [%s] (FLOAT32 HNSW M=%d EF_CONSTRUCTION=%d EF_RUNTIME=%d)...%n",
            cfg.docs(),
            cfg.redisNodes().size(),
            REDIS_FT_INDEX,
            cfg.hnswM(),
            cfg.efConstruction(),
            cfg.efSearch()
        );
        long t2 = System.nanoTime();
        populateRedis(cfg, data);
        double redisIndexSec = nanosToSec(System.nanoTime() - t2);
        long[] redisMem = fetchRedisMemoryBytes(cfg.redisNodes());

        return new IndexStats(
            esKnnIndexSec,
            esKnnForceMergeSec,
            esKnnStoreBytes,
            esRedisIndexSec,
            esRedisForceMergeSec,
            esRedisStoreBytes,
            redisIndexSec,
            redisMem[0],
            redisMem[1]
        );
    }

    private static void bulkIndexEs(HttpClient http, String esBaseUrl, String indexName, Dataset data, boolean includeVectors)
        throws Exception {
        int n = data.docVectors().length;
        StringBuilder sb = new StringBuilder(BULK_BATCH_SIZE * (includeVectors ? 4096 : 256));
        for (int i = 0; i < n; i++) {
            sb.append("{\"index\":{\"_index\":\"").append(indexName).append("\",\"_id\":\"").append(i).append("\"}}\n");
            sb.append("{\"ext_id\":")
                .append(i)
                .append(",\"title\":\"")
                .append(data.titles()[i])
                .append("\",\"category\":\"")
                .append(data.categories()[i])
                .append("\",\"price\":")
                .append(data.prices()[i]);
            if (includeVectors) {
                sb.append(",\"embedding\":");
                appendFloatArrayJson(sb, data.docVectors()[i]);
            }
            sb.append("}\n");

            if ((i + 1) % BULK_BATCH_SIZE == 0 || i == n - 1) {
                String resp = httpRequest(http, "POST", esBaseUrl + "/_bulk", sb.toString(), false);
                if (resp.contains("\"errors\":true")) {
                    throw new IllegalStateException(
                        "Bulk indexing had errors into " + indexName + ": " + resp.substring(0, Math.min(500, resp.length()))
                    );
                }
                sb.setLength(0);
            }
        }
    }

    private record RespError(String message) {}

    private static byte[] encodeFloatVectorLittleEndian(float[] vector) {
        ByteBuffer buf = ByteBuffer.allocate(vector.length * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (float v : vector) {
            buf.putFloat(v);
        }
        return buf.array();
    }

    private static void writeRespCommand(BufferedOutputStream out, byte[]... args) throws IOException {
        out.write('*');
        out.write(ascii(Integer.toString(args.length)));
        out.write('\r');
        out.write('\n');
        for (byte[] arg : args) {
            out.write('$');
            out.write(ascii(Integer.toString(arg.length)));
            out.write('\r');
            out.write('\n');
            out.write(arg);
            out.write('\r');
            out.write('\n');
        }
    }

    private static String readRespLine(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(64);
        int prev = -1;
        while (true) {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("Unexpected EOF from Redis");
            }
            if (prev == '\r' && b == '\n') {
                byte[] raw = buf.toByteArray();
                return new String(raw, 0, raw.length - 1, StandardCharsets.UTF_8);
            }
            buf.write(b);
            prev = b;
        }
    }

    private static Object readRespValue(InputStream in) throws IOException {
        int prefix = in.read();
        if (prefix < 0) {
            throw new EOFException("Unexpected EOF from Redis");
        }
        return switch (prefix) {
            case '+' -> readRespLine(in);
            case '-' -> new RespError(readRespLine(in));
            case ':' -> Long.parseLong(readRespLine(in));
            case '$' -> {
                int len = Integer.parseInt(readRespLine(in));
                if (len < 0) {
                    yield null;
                }
                byte[] data = in.readNBytes(len);
                if (data.length != len) {
                    throw new EOFException("Truncated RESP bulk string");
                }
                int cr = in.read();
                int lf = in.read();
                if (cr != '\r' || lf != '\n') {
                    throw new IOException("Expected CRLF after RESP bulk string");
                }
                yield data;
            }
            case '*' -> {
                int count = Integer.parseInt(readRespLine(in));
                if (count < 0) {
                    yield null;
                }
                List<Object> list = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    list.add(readRespValue(in));
                }
                yield list;
            }
            default -> throw new IOException("Unexpected RESP2 prefix byte: " + (char) prefix);
        };
    }

    private static Object sendSyncRedis(BufferedOutputStream out, BufferedInputStream in, byte[]... args) throws IOException {
        writeRespCommand(out, args);
        out.flush();
        return readRespValue(in);
    }

    @SuppressForbidden(reason = "Benchmark setup drops RediSearch index over loopback TCP")
    private static void dropRedisIndex(RedisEndpoint ep) throws IOException {
        try (Socket socket = openRedisSocket(ep, 30_000)) {
            BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
            Object dropReply = sendSyncRedis(out, in, ascii("FT.DROPINDEX"), ascii(REDIS_FT_INDEX), ascii("DD"));
            if (dropReply instanceof RespError err) {
                String msg = err.message().toLowerCase(Locale.ROOT);
                if (msg.contains("unknown index name") == false && msg.contains("no such index") == false) {
                    throw new IllegalStateException("FT.DROPINDEX failed on " + ep + ": " + err.message());
                }
            }
        }
    }

    @SuppressForbidden(reason = "Benchmark setup creates RediSearch index over loopback TCP")
    private static void createRedisIndex(RedisEndpoint ep, Config cfg, int initialCapPerNode) throws IOException {
        try (Socket socket = openRedisSocket(ep, 30_000)) {
            BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
            Object createReply = sendSyncRedis(
                out,
                in,
                ascii("FT.CREATE"),
                ascii(REDIS_FT_INDEX),
                ascii("ON"),
                ascii("HASH"),
                ascii("PREFIX"),
                ascii("1"),
                ascii("doc:"),
                ascii("SCHEMA"),
                ascii("ext_id"),
                ascii("NUMERIC"),
                ascii("category"),
                ascii("TAG"),
                ascii("embedding"),
                ascii("VECTOR"),
                ascii("HNSW"),
                ascii("14"),
                ascii("TYPE"),
                ascii("FLOAT32"),
                ascii("DIM"),
                ascii(Integer.toString(cfg.dims())),
                ascii("DISTANCE_METRIC"),
                ascii("COSINE"),
                ascii("M"),
                ascii(Integer.toString(cfg.hnswM())),
                ascii("EF_CONSTRUCTION"),
                ascii(Integer.toString(cfg.efConstruction())),
                ascii("EF_RUNTIME"),
                ascii(Integer.toString(cfg.efSearch())),
                ascii("INITIAL_CAP"),
                ascii(Integer.toString(initialCapPerNode))
            );
            if (createReply instanceof RespError err) {
                String msg = err.message().toLowerCase(Locale.ROOT);
                if (msg.contains("index already exists") == false) {
                    throw new IllegalStateException("FT.CREATE failed on " + ep + ": " + err.message());
                }
            }
        }
    }

    @SuppressForbidden(reason = "Benchmark setup waits for RediSearch cluster schema gossip propagation")
    private static void waitForRedisIndexState(List<RedisEndpoint> nodes, boolean expectedExists) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            boolean allMatched = true;
            for (RedisEndpoint ep : nodes) {
                try (Socket socket = openRedisSocket(ep, 5_000)) {
                    BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
                    BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
                    Object info = sendSyncRedis(out, in, ascii("FT.INFO"), ascii(REDIS_FT_INDEX));
                    boolean exists = (info instanceof RespError) == false;
                    if (exists != expectedExists) {
                        allMatched = false;
                        break;
                    }
                }
            }
            if (allMatched) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new IllegalStateException(
            "Timed out waiting for RediSearch index [" + REDIS_FT_INDEX + "] expectedExists=" + expectedExists + " across " + nodes
        );
    }

    @SuppressForbidden(reason = "Benchmark bulk loader opens direct loopback TCP sockets to Redis master(s)")
    private static void populateRedis(Config cfg, Dataset data) throws Exception {
        List<RedisEndpoint> nodes = cfg.redisNodes();
        int numNodes = nodes.size();
        int initialCapPerNode = Math.max(100, (cfg.docs() + numNodes - 1) / numNodes);

        // 1. Detect whether Redis nodes run as independent standalone shards (cluster-enabled no,
        //    coordinated by redis_knn scatter-gather) or legacy cluster-enabled shards.
        int[] slotToMaster = new int[16384];
        Map<String, Integer> nodeIdToIdx = new HashMap<>();
        boolean redisClusterMode = false;

        if (numNodes > 1) {
            for (int m = 0; m < numNodes; m++) {
                RedisEndpoint ep = nodes.get(m);
                try (Socket socket = openRedisSocket(ep, 30_000)) {
                    BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
                    BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
                    Object myIdObj = sendSyncRedis(out, in, ascii("CLUSTER"), ascii("MYID"));
                    if (myIdObj instanceof RespError err) {
                        String msg = err.message().toLowerCase(Locale.ROOT);
                        if (msg.contains("cluster support disabled")) {
                            if (m > 0 && redisClusterMode) {
                                throw new IllegalStateException("Mixed clustered and standalone Redis nodes configured: " + nodes);
                            }
                            redisClusterMode = false;
                            continue;
                        }
                        throw new IllegalStateException("CLUSTER MYID failed on " + ep + ": " + err.message());
                    }
                    if (m > 0 && redisClusterMode == false) {
                        throw new IllegalStateException("Mixed standalone and clustered Redis nodes configured: " + nodes);
                    }
                    redisClusterMode = true;
                    nodeIdToIdx.put(respToString(myIdObj).trim(), m);
                }
            }
            if (redisClusterMode) {
                final boolean builtInClusterSearch;
                try (Socket socket = openRedisSocket(nodes.get(0), 5_000)) {
                    BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
                    BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
                    Object modList = sendSyncRedis(out, in, ascii("MODULE"), ascii("LIST"));
                    builtInClusterSearch = Resp2Codec.parseModuleListHasClusterSearchCoordinator(modList);
                }
                if (builtInClusterSearch) {
                    // Redis 8+ Cluster gossips RediSearch schemas cluster-wide: drop & create once on master 0.
                    dropRedisIndex(nodes.get(0));
                    waitForRedisIndexState(nodes, false);
                    createRedisIndex(nodes.get(0), cfg, initialCapPerNode);
                    waitForRedisIndexState(nodes, true);
                } else {
                    // Legacy RediSearch 2.x OSS Cluster maintains independent per-master schemas.
                    for (RedisEndpoint ep : nodes) {
                        dropRedisIndex(ep);
                        createRedisIndex(ep, cfg, initialCapPerNode);
                    }
                }
            } else {
                // Independent standalone Redis shards: drop & create local index on each shard.
                for (RedisEndpoint ep : nodes) {
                    dropRedisIndex(ep);
                    createRedisIndex(ep, cfg, initialCapPerNode);
                }
            }
        } else {
            dropRedisIndex(nodes.get(0));
            createRedisIndex(nodes.get(0), cfg, initialCapPerNode);
        }

        if (numNodes > 1 && redisClusterMode) {
            Arrays.fill(slotToMaster, -1);
            try (Socket socket = openRedisSocket(nodes.get(0), 10_000)) {
                BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
                BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
                Object slotsObj = sendSyncRedis(out, in, ascii("CLUSTER"), ascii("SLOTS"));
                if (!(slotsObj instanceof List<?> ranges) || ranges.isEmpty()) {
                    throw new IllegalStateException("Unexpected CLUSTER SLOTS reply: " + slotsObj);
                }
                for (Object rangeObj : ranges) {
                    List<?> range = (List<?>) rangeObj;
                    int startSlot = ((Number) range.get(0)).intValue();
                    int endSlot = ((Number) range.get(1)).intValue();
                    List<?> masterInfo = (List<?>) range.get(2);
                    String masterNodeId = respToString(masterInfo.get(2)).trim();
                    Integer masterIdx = nodeIdToIdx.get(masterNodeId);
                    if (masterIdx == null) {
                        throw new IllegalStateException(
                            "Redis Cluster master node ID [" + masterNodeId + "] not found in configured --redis-nodes=" + nodes
                        );
                    }
                    for (int s = startSlot; s <= endSlot; s++) {
                        slotToMaster[s] = masterIdx;
                    }
                }
            }
            for (int s = 0; s < 16384; s++) {
                if (slotToMaster[s] < 0) {
                    throw new IllegalStateException("Redis Cluster slot [" + s + "] is unassigned");
                }
            }
        }

        // 2. Bucket document IDs by owning Redis shard and pipeline HSETs in parallel
        List<List<Integer>> docsPerMaster = new ArrayList<>(numNodes);
        for (int m = 0; m < numNodes; m++) {
            docsPerMaster.add(new ArrayList<>(initialCapPerNode));
        }
        int totalDocs = data.docVectors().length;
        for (int i = 0; i < totalDocs; i++) {
            int masterIdx;
            if (numNodes == 1) {
                masterIdx = 0;
            } else if (redisClusterMode) {
                masterIdx = slotToMaster[redisClusterHashSlot("doc:" + i)];
            } else {
                masterIdx = Math.floorMod(redisClusterHashSlot("doc:" + i), numNodes);
            }
            docsPerMaster.get(masterIdx).add(i);
        }

        ExecutorService loaderPool = Executors.newFixedThreadPool(numNodes);
        try {
            List<Callable<Void>> tasks = new ArrayList<>(numNodes);
            for (int m = 0; m < numNodes; m++) {
                final RedisEndpoint ep = nodes.get(m);
                final List<Integer> docIds = docsPerMaster.get(m);
                tasks.add(() -> {
                    populateSingleRedisMaster(ep, docIds, data);
                    return null;
                });
            }
            for (Future<Void> f : loaderPool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            loaderPool.shutdown();
            if (loaderPool.awaitTermination(10, TimeUnit.SECONDS) == false) {
                loaderPool.shutdownNow();
            }
        }
    }

    private static void populateSingleRedisMaster(RedisEndpoint ep, List<Integer> docIds, Dataset data) throws IOException {
        try (Socket socket = openRedisSocket(ep, 60_000)) {
            BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 20);
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 20);

            byte[] hsetCmd = ascii("HSET");
            byte[] extIdKey = ascii("ext_id");
            byte[] catKey = ascii("category");
            byte[] embKey = ascii("embedding");

            int inFlight = 0;
            int count = docIds.size();
            for (int idx = 0; idx < count; idx++) {
                int docId = docIds.get(idx);
                String idStr = Integer.toString(docId);
                writeRespCommand(
                    out,
                    hsetCmd,
                    ascii("doc:" + idStr),
                    extIdKey,
                    ascii(idStr),
                    catKey,
                    ascii(data.categories()[docId]),
                    embKey,
                    encodeFloatVectorLittleEndian(data.docVectors()[docId])
                );
                inFlight++;

                if (inFlight == REDIS_PIPELINE_BATCH || idx == count - 1) {
                    out.flush();
                    for (int r = 0; r < inFlight; r++) {
                        Object reply = readRespValue(in);
                        if (reply instanceof RespError err) {
                            throw new IllegalStateException("Redis HSET failed on " + ep + ": " + err.message());
                        }
                    }
                    inFlight = 0;
                }
            }
        }
    }

    @SuppressForbidden(reason = "Benchmark setup opens TCP socket to verify Redis readiness")
    private static Socket openRedisSocket(RedisEndpoint ep, int soTimeoutMs) throws IOException {
        Socket socket = new Socket();
        socket.connect(new InetSocketAddress(InetAddress.getByName(ep.host()), ep.port()), 5000);
        socket.setSoTimeout(soTimeoutMs);
        socket.setTcpNoDelay(true);
        return socket;
    }

    private static String respToString(Object obj) {
        if (obj instanceof byte[] b) {
            return new String(b, StandardCharsets.UTF_8);
        }
        return String.valueOf(obj);
    }

    /**
     * Computes the exact Redis Cluster CRC16-CCITT (XModem) hash slot ({@code 0..16383}) for {@code key}.
     */
    private static int redisClusterHashSlot(String key) {
        int s = key.indexOf('{');
        String hashPart = key;
        if (s >= 0) {
            int e = key.indexOf('}', s + 1);
            if (e > s + 1) {
                hashPart = key.substring(s + 1, e);
            }
        }
        byte[] bytes = hashPart.getBytes(StandardCharsets.UTF_8);
        int crc = 0;
        for (byte b : bytes) {
            crc ^= (b & 0xFF) << 8;
            for (int bit = 0; bit < 8; bit++) {
                if ((crc & 0x8000) != 0) {
                    crc = ((crc << 1) ^ 0x1021) & 0xFFFF;
                } else {
                    crc = (crc << 1) & 0xFFFF;
                }
            }
        }
        return crc & 0x3FFF;
    }

    @SuppressForbidden(reason = "Benchmark setup verifies Redis master(s) availability over TCP")
    private static boolean verifyRedisReady(List<RedisEndpoint> nodes) throws Exception {
        int clusteredNodes = 0;
        int standaloneNodes = 0;
        for (RedisEndpoint ep : nodes) {
            try (Socket socket = openRedisSocket(ep, 3000)) {
                BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream());
                BufferedInputStream in = new BufferedInputStream(socket.getInputStream());

                Object pong = sendSyncRedis(out, in, ascii("PING"));
                if ("PONG".equals(pong) == false) {
                    throw new IllegalStateException("Unexpected PING reply from Redis " + ep + ": " + pong);
                }
                Object list = sendSyncRedis(out, in, ascii("FT._LIST"));
                if (list instanceof RespError err) {
                    throw new IllegalStateException("RediSearch module not loaded on Redis " + ep + ": " + err.message());
                }
                Object infoObj = sendSyncRedis(out, in, ascii("CLUSTER"), ascii("INFO"));
                if (infoObj instanceof RespError err) {
                    if (err.message().toLowerCase(Locale.ROOT).contains("cluster support disabled") == false) {
                        throw new IllegalStateException("Redis CLUSTER INFO error on " + ep + ": " + err.message());
                    }
                    standaloneNodes++;
                } else {
                    String info = respToString(infoObj);
                    if (info.contains("cluster_state:ok") == false) {
                        throw new IllegalStateException("Redis Cluster not healthy on " + ep + ": " + info);
                    }
                    clusteredNodes++;
                }
            } catch (IOException e) {
                throw new IllegalStateException(
                    "Cannot reach Redis with RediSearch at "
                        + ep
                        + ". Start the cluster via ./benchmark/run-benchmark.sh or docker compose -f benchmark/docker-compose.yml up -d.",
                    e
                );
            }
        }
        if (clusteredNodes > 0 && standaloneNodes > 0) {
            throw new IllegalStateException("Mixed clustered and standalone Redis nodes configured: " + nodes);
        }
        return clusteredNodes > 0;
    }

    @SuppressForbidden(reason = "Benchmark reads Redis INFO MEMORY over TCP across all masters")
    private static long[] fetchRedisMemoryBytes(List<RedisEndpoint> nodes) throws Exception {
        long totalUsed = 0L;
        long totalRss = 0L;
        for (RedisEndpoint ep : nodes) {
            try (Socket socket = openRedisSocket(ep, 3000)) {
                BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream());
                BufferedInputStream in = new BufferedInputStream(socket.getInputStream());

                Object infoObj = sendSyncRedis(out, in, ascii("INFO"), ascii("MEMORY"));
                String info = respToString(infoObj);
                for (String line : info.split("\r?\n")) {
                    if (line.startsWith("used_memory:")) {
                        totalUsed += Long.parseLong(line.substring("used_memory:".length()).trim());
                    } else if (line.startsWith("used_memory_rss:")) {
                        totalRss += Long.parseLong(line.substring("used_memory_rss:".length()).trim());
                    }
                }
            }
        }
        return new long[] { totalUsed, totalRss };
    }

    private static RecallReport verifyRecallAndScoreParity(HttpClient http, List<String> esUrls, Config cfg, Dataset data) throws Exception {
        int sample = cfg.recallSample();
        int k = Math.min(10, cfg.docs());
        String[] esPayloads = buildEsKnnPayloads(data, k, cfg.efSearch(), null);
        String[] redisPayloads = buildRedisKnnPayloads(data, k, cfg.efSearch(), null, null, null);

        double esRecallSum = 0.0;
        double redisRecallSum = 0.0;
        double maxScoreDelta = 0.0;
        int overlapCount = 0;

        for (int q = 0; q < sample; q++) {
            Set<Integer> truth = bruteForceTopK(data.docVectors(), data.queryVectors()[q], k);
            String esUrl = esUrls.get(q % esUrls.size());

            Map<Integer, Double> esHits = parseHitsScores(
                httpSearchAndVerifyNoDegradation(http, esUrl + "/" + ES_KNN_INDEX + "/_search", esPayloads[q])
            );
            Map<Integer, Double> redisHits = parseHitsScores(
                httpSearchAndVerifyNoDegradation(http, esUrl + "/" + REDIS_KNN_INDEX + "/_search", redisPayloads[q])
            );

            int esFound = 0;
            for (Integer id : esHits.keySet()) {
                if (truth.contains(id)) {
                    esFound++;
                }
            }
            int redisFound = 0;
            for (Integer id : redisHits.keySet()) {
                if (truth.contains(id)) {
                    redisFound++;
                }
            }
            esRecallSum += (double) esFound / k;
            redisRecallSum += (double) redisFound / k;

            for (Map.Entry<Integer, Double> e : esHits.entrySet()) {
                Double rScore = redisHits.get(e.getKey());
                if (rScore != null) {
                    maxScoreDelta = Math.max(maxScoreDelta, Math.abs(e.getValue() - rScore));
                    overlapCount++;
                }
            }
        }

        return new RecallReport(esRecallSum / sample, redisRecallSum / sample, maxScoreDelta, overlapCount);
    }

    private static void enforceCorrectnessGate(Config cfg, RecallReport recall) {
        if (recall.overlappingPairs() <= 0) {
            throw new IllegalStateException("Correctness gate failed: zero overlapping hits between es_knn and redis_knn");
        }
        if (recall.maxScoreDelta() > cfg.maxScoreDelta()) {
            throw new IllegalStateException(
                String.format(
                    Locale.ROOT,
                    "Correctness gate failed: max |score_es - score_redis| = %.2e exceeds threshold %.2e",
                    recall.maxScoreDelta(),
                    cfg.maxScoreDelta()
                )
            );
        }
        if (recall.esRecallAt10() < cfg.minRecall() || recall.redisRecallAt10() < cfg.minRecall()) {
            throw new IllegalStateException(
                String.format(
                    Locale.ROOT,
                    "Correctness gate failed: Recall@10 below threshold %.2f (es=%.4f, redis=%.4f)",
                    cfg.minRecall(),
                    recall.esRecallAt10(),
                    recall.redisRecallAt10()
                )
            );
        }
    }

    private static Set<Integer> bruteForceTopK(float[][] docs, float[] query, int k) {
        // Min-heap of [docId, dotProduct] (vectors are unit-normalized, so dot == cosine similarity)
        PriorityQueue<double[]> heap = new PriorityQueue<>(k + 1, Comparator.comparingDouble(a -> a[1]));
        for (int i = 0; i < docs.length; i++) {
            float[] v = docs[i];
            double dot = 0.0;
            for (int d = 0; d < query.length; d++) {
                dot += (double) v[d] * query[d];
            }
            if (heap.size() < k) {
                heap.offer(new double[] { i, dot });
            } else if (dot > heap.peek()[1]) {
                heap.poll();
                heap.offer(new double[] { i, dot });
            }
        }
        Set<Integer> ids = new HashSet<>(k * 2);
        for (double[] entry : heap) {
            ids.add((int) entry[0]);
        }
        return ids;
    }

    private static Map<Integer, Double> parseHitsScores(String json) throws IOException {
        Map<Integer, Double> scores = new LinkedHashMap<>();
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            if (Boolean.TRUE.equals(root.get("timed_out"))) {
                throw new IllegalStateException("Unexpected timed_out=true in search response");
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> hitsObj = (Map<String, Object>) root.get("hits");
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> hitList = (List<Map<String, Object>>) hitsObj.get("hits");
            for (Map<String, Object> h : hitList) {
                int id = Integer.parseInt(String.valueOf(h.get("_id")));
                double score = ((Number) h.get("_score")).doubleValue();
                scores.put(id, score);
            }
        }
        return scores;
    }

    private static String[] buildEsKnnPayloads(Dataset data, int k, int numCandidates, String categoryFilter) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(4096);
            sb.append("{\"size\":10,\"_source\":[\"ext_id\",\"title\",\"category\",\"price\"],\"query\":{\"knn\":{");
            sb.append("\"field\":\"embedding\",\"query_vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"k\":").append(k);
            sb.append(",\"num_candidates\":").append(numCandidates);
            if (categoryFilter != null) {
                sb.append(",\"filter\":[{\"term\":{\"category\":\"").append(categoryFilter).append("\"}}]");
            }
            sb.append("}}}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    private static String[] buildRedisKnnPayloads(
        Dataset data,
        int k,
        int efRuntime,
        String esCategoryFilter,
        String redisFilter,
        String hybridPolicy
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(4096);
            sb.append("{\"size\":10,\"_source\":[\"ext_id\",\"title\",\"category\",\"price\"],\"query\":");
            if (esCategoryFilter != null) {
                sb.append("{\"bool\":{\"filter\":[{\"term\":{\"category\":\"").append(esCategoryFilter).append("\"}}],\"must\":[");
            }
            sb.append("{\"redis_knn\":{");
            sb.append("\"index\":\"").append(REDIS_FT_INDEX).append("\",");
            sb.append("\"vector_field\":\"embedding\",");
            sb.append("\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"ext_id\"");
            sb.append(",\"key_id_prefix\":\"doc:\"");
            sb.append(",\"k\":").append(k);
            sb.append(",\"ef_runtime\":").append(efRuntime);
            sb.append(",\"target_index\":\"").append(REDIS_KNN_INDEX).append("\"");
            if (redisFilter != null) {
                sb.append(",\"redis_filter\":\"").append(redisFilter).append("\"");
            }
            if (hybridPolicy != null) {
                sb.append(",\"hybrid_policy\":\"").append(hybridPolicy).append("\"");
            }
            sb.append(",\"distance_metric\":\"cosine\",\"fallback_on_error\":false}}");
            if (esCategoryFilter != null) {
                sb.append("]}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    /**
     * Builds Elasticsearch's true 2-hop global top-k Hybrid Search payloads using top-level
     * {@code "knn"} (Hop 1: global {@code KnnSearchPhase} across all shards) combined with
     * top-level {@code "query"} (Hop 2: BM25 + score merge + optional aggregations & rescore).
     */
    private static String[] buildEsHybridPayloads(Dataset data, int k, int numCandidates, boolean withAggsAndRescore) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(4096);
            sb.append("{\"size\":10,\"_source\":[\"ext_id\",\"title\",\"category\",\"price\"],");
            sb.append("\"query\":{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
            sb.append("\"knn\":{\"field\":\"embedding\",\"query_vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"k\":").append(k);
            sb.append(",\"num_candidates\":").append(numCandidates);
            sb.append(",\"boost\":2.0}");
            if (withAggsAndRescore) {
                sb.append(",\"aggs\":{\"by_category\":{\"terms\":{\"field\":\"category\"}},\"avg_price\":{\"avg\":{\"field\":\"price\"}}},");
                sb.append("\"rescore\":{\"window_size\":50,\"query\":{\"rescore_query\":{\"match\":{\"title\":\"")
                    .append(data.queryRescore()[q])
                    .append("\"}},\"query_weight\":0.7,\"rescore_query_weight\":1.5}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    private static String[] buildRedisHybridPayloads(Dataset data, int k, int efRuntime, boolean withAggsAndRescore) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(4096);
            sb.append("{\"size\":10,\"_source\":[\"ext_id\",\"title\",\"category\",\"price\"],\"query\":{\"bool\":{\"should\":[");
            sb.append("{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
            sb.append("{\"redis_knn\":{\"index\":\"").append(REDIS_FT_INDEX).append("\",\"vector_field\":\"embedding\",\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"ext_id\",\"key_id_prefix\":\"doc:\",\"k\":").append(k);
            sb.append(",\"ef_runtime\":").append(efRuntime);
            sb.append(",\"target_index\":\"").append(REDIS_KNN_INDEX).append("\"");
            sb.append(",\"distance_metric\":\"cosine\",\"boost\":2.0,\"fallback_on_error\":false}}");
            sb.append("],\"minimum_should_match\":1}}");
            if (withAggsAndRescore) {
                sb.append(",\"aggs\":{\"by_category\":{\"terms\":{\"field\":\"category\"}},\"avg_price\":{\"avg\":{\"field\":\"price\"}}},");
                sb.append("\"rescore\":{\"window_size\":50,\"query\":{\"rescore_query\":{\"match\":{\"title\":\"")
                    .append(data.queryRescore()[q])
                    .append("\"}},\"query_weight\":0.7,\"rescore_query_weight\":1.5}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    private record WorkloadRun(long[] latenciesNs, long elapsedNs) {}

    private static LatencyStats measureWorkload(
        String scenario,
        String engine,
        HttpClient http,
        List<String> esUrls,
        String searchPath,
        String[] bodies,
        int concurrency,
        int totalRequests,
        boolean isEsKnn
    ) throws Exception {
        WorkloadRun run = runWorkloadTimed(http, esUrls, searchPath, bodies, concurrency, totalRequests, isEsKnn);
        long[] latenciesNs = run.latenciesNs();
        long elapsedNs = run.elapsedNs();

        Arrays.sort(latenciesNs);
        double sumNs = 0.0;
        for (long l : latenciesNs) {
            sumNs += l;
        }
        double elapsedSec = nanosToSec(elapsedNs);
        double qps = totalRequests / elapsedSec;
        double avgMs = (sumNs / latenciesNs.length) / 1_000_000.0;
        double p50Ms = percentileMs(latenciesNs, 0.50);
        double p95Ms = percentileMs(latenciesNs, 0.95);
        double p99Ms = percentileMs(latenciesNs, 0.99);
        double maxMs = latenciesNs[latenciesNs.length - 1] / 1_000_000.0;

        return new LatencyStats(scenario, engine, concurrency, totalRequests, elapsedSec, qps, avgMs, p50Ms, p95Ms, p99Ms, maxMs);
    }

    private static long[] runWorkload(
        HttpClient http,
        List<String> esUrls,
        String searchPath,
        String[] bodies,
        int concurrency,
        int totalRequests,
        boolean isEsKnn
    ) throws Exception {
        if (totalRequests <= 0) {
            return new long[0];
        }
        return runWorkloadTimed(http, esUrls, searchPath, bodies, concurrency, totalRequests, isEsKnn).latenciesNs();
    }

    private static WorkloadRun runWorkloadTimed(
        HttpClient http,
        List<String> esUrls,
        String searchPath,
        String[] bodies,
        int concurrency,
        int totalRequests,
        boolean isEsKnn
    ) throws Exception {
        long[] latencies = new long[totalRequests];
        AtomicInteger cursor = new AtomicInteger(0);
        URI[] uris = new URI[esUrls.size()];
        for (int i = 0; i < esUrls.size(); i++) {
            uris[i] = URI.create(esUrls.get(i) + searchPath);
        }

        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        AtomicLong startNs = new AtomicLong();
        AtomicLong endNs = new AtomicLong();
        CyclicBarrier startBarrier = new CyclicBarrier(concurrency, () -> startNs.set(System.nanoTime()));
        try {
            List<Callable<Void>> workers = new ArrayList<>(concurrency);
            for (int w = 0; w < concurrency; w++) {
                workers.add(() -> {
                    startBarrier.await(30, TimeUnit.SECONDS);
                    while (true) {
                        int idx = cursor.getAndIncrement();
                        if (idx >= totalRequests) {
                            return null;
                        }
                        String body = bodies[idx % bodies.length];
                        HttpRequest req = HttpRequest.newBuilder(uris[idx % uris.length])
                            .timeout(Duration.ofSeconds(15))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                            .build();
                        long t0 = System.nanoTime();
                        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                        long dt = System.nanoTime() - t0;
                        if (resp.statusCode() != 200) {
                            throw new IllegalStateException(
                                (isEsKnn ? "es_knn" : "redis_knn") + " search returned HTTP " + resp.statusCode() + ": " + resp.body()
                            );
                        }
                        if (resp.headers().firstValue("X-Redis-Knn-Degraded").isPresent()) {
                            throw new IllegalStateException(
                                "Unexpected X-Redis-Knn-Degraded header in benchmark response: "
                                    + resp.headers().allValues("X-Redis-Knn-Degraded-Reason")
                            );
                        }
                        String respBody = resp.body();
                        if (respBody.contains("\"timed_out\":true") || respBody.contains("\"failed\":0") == false) {
                            throw new IllegalStateException("Degraded, failed-shard, or timed-out search response: " + respBody);
                        }
                        latencies[idx] = dt;
                    }
                });
            }
            List<Future<Void>> futures = pool.invokeAll(workers);
            endNs.set(System.nanoTime());
            for (Future<Void> f : futures) {
                f.get();
            }
        } finally {
            pool.shutdown();
            if (pool.awaitTermination(5, TimeUnit.SECONDS) == false) {
                pool.shutdownNow();
            }
        }
        return new WorkloadRun(latencies, Math.max(1L, endNs.get() - startNs.get()));
    }

    private static double percentileMs(long[] sortedNs, double p) {
        int idx = Math.min(sortedNs.length - 1, Math.max(0, (int) Math.ceil(p * sortedNs.length) - 1));
        return sortedNs[idx] / 1_000_000.0;
    }

    private static void waitForEsGreen(HttpClient http, List<String> esUrls) throws Exception {
        String waitNodes = esUrls.size() > 1 ? "&wait_for_nodes=ge(" + esUrls.size() + ")" : "";
        httpRequest(http, "GET", esUrls.get(0) + "/_cluster/health?wait_for_status=green" + waitNodes + "&timeout=60s", null, false);
    }

    private static long fetchStoreSizeBytes(HttpClient http, String esBaseUrl, String indexName) throws Exception {
        String json = httpRequest(http, "GET", esBaseUrl + "/" + indexName + "/_stats/store", null, false);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            @SuppressWarnings("unchecked")
            Map<String, Object> all = (Map<String, Object>) root.get("_all");
            @SuppressWarnings("unchecked")
            Map<String, Object> total = (Map<String, Object>) all.get("total");
            @SuppressWarnings("unchecked")
            Map<String, Object> store = (Map<String, Object>) total.get("store");
            return ((Number) store.get("size_in_bytes")).longValue();
        }
    }

    private static String httpSearchAndVerifyNoDegradation(HttpClient http, String url, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
            .timeout(Duration.ofSeconds(30))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
            .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() != 200) {
            throw new IllegalStateException("POST " + url + " failed (" + resp.statusCode() + "): " + resp.body());
        }
        if (resp.headers().firstValue("X-Redis-Knn-Degraded").isPresent()) {
            throw new IllegalStateException(
                "Unexpected X-Redis-Knn-Degraded header during recall verification: "
                    + resp.headers().allValues("X-Redis-Knn-Degraded-Reason")
            );
        }
        return resp.body();
    }

    private static String httpRequest(HttpClient http, String method, String url, String body, boolean ignore404) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofMinutes(15));
        if (body != null) {
            builder.header("Content-Type", "application/json");
            builder.method(method, HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        } else {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        }
        HttpResponse<String> resp = http.send(builder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() == 404 && ignore404) {
            return resp.body();
        }
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException(method + " " + url + " failed (" + resp.statusCode() + "): " + resp.body());
        }
        return resp.body();
    }

    private static void appendFloatArrayJson(StringBuilder sb, float[] arr) {
        sb.append('[');
        for (int i = 0; i < arr.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(arr[i]);
        }
        sb.append(']');
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    private static double nanosToSec(long ns) {
        return ns / 1_000_000_000.0;
    }

    private static String humanBytes(long bytes) {
        if (bytes < 1024L) {
            return bytes + " B";
        }
        double mb = bytes / (1024.0 * 1024.0);
        if (mb < 1024.0) {
            return String.format(Locale.ROOT, "%.2f MiB", mb);
        }
        return String.format(Locale.ROOT, "%.2f GiB", mb / 1024.0);
    }

    @SuppressForbidden(reason = "CLI benchmark tool writes formatted summary to stdout")
    private static void printBanner(Config cfg) {
        System.out.println("==============================================================================================");
        System.out.println("  LOCAL APPLES-TO-APPLES BENCHMARK: Elasticsearch Native KNN vs Elasticsearch + redis_knn");
        System.out.println("==============================================================================================");
        System.out.printf(
            Locale.ROOT,
            "  Dataset         : %,d docs | %dd FLOAT32 | %d Gaussian clusters | COSINE similarity%n",
            cfg.docs(),
            cfg.dims(),
            cfg.clusters()
        );
        System.out.printf(
            Locale.ROOT,
            "  HNSW Parity     : M=%d | ef_construction=%d | ef_search=%d (ES num_candidates == Redis EF_RUNTIME)%n",
            cfg.hnswM(),
            cfg.efConstruction(),
            cfg.efSearch()
        );
        int esNodeCount = Math.max(1, cfg.externalEsUrls().size());
        System.out.printf(
            Locale.ROOT,
            "  Topology        : %d ES node(s) x %d shard(s) (1 seg/shard) | %d Redis shard(s) (%s)%n",
            esNodeCount,
            cfg.shards(),
            cfg.redisNodes().size(),
            cfg.redisNodes()
        );
        if (cfg.cpuPinInfo() != null && cfg.cpuPinInfo().isBlank() == false) {
            System.out.printf(Locale.ROOT, "  CPU Pinning     : %s%n", cfg.cpuPinInfo());
        }
        System.out.printf(
            Locale.ROOT,
            "  Load Config     : warmup=%d | measure=%d reqs/cell | concurrency=%s | channels_per_node=%d%n",
            cfg.warmupIters(),
            cfg.measureIters(),
            Arrays.toString(cfg.concurrencies()),
            cfg.channelsPerNode()
        );
        System.out.println("==============================================================================================");
    }

    @SuppressForbidden(reason = "CLI benchmark tool writes index & footprint summary to stdout")
    private static void printIndexSummary(IndexStats s) {
        System.out.println();
        System.out.println("--- Indexing & Footprint Summary ---");
        System.out.printf(
            Locale.ROOT,
            "  %-28s : index=%.2fs | forcemerge(1seg)=%.2fs | ES disk=%s%n",
            "ES Native KNN (" + ES_KNN_INDEX + ")",
            s.esKnnIndexSec(),
            s.esKnnForceMergeSec(),
            humanBytes(s.esKnnStoreBytes())
        );
        System.out.printf(
            Locale.ROOT,
            "  %-28s : index=%.2fs | forcemerge(1seg)=%.2fs | ES disk=%s%n",
            "ES + redis_knn (ES side)",
            s.esRedisIndexSec(),
            s.esRedisForceMergeSec(),
            humanBytes(s.esRedisStoreBytes())
        );
        System.out.printf(
            Locale.ROOT,
            "  %-28s : index=%.2fs | Redis used_mem=%s | Redis RSS=%s%n",
            "ES + redis_knn (Redis side)",
            s.redisIndexSec(),
            humanBytes(s.redisUsedMemoryBytes()),
            humanBytes(s.redisRssMemoryBytes())
        );
    }

    @SuppressForbidden(reason = "CLI benchmark tool writes recall & score parity summary to stdout")
    private static void printRecallSummary(RecallReport r, int sample) {
        System.out.println();
        System.out.printf(Locale.ROOT, "--- Exact Ground-Truth Recall@10 & Score Parity (%d unseen queries) ---%n", sample);
        System.out.printf(Locale.ROOT, "  ES Native KNN Recall@10 : %.4f (%.2f%%)%n", r.esRecallAt10(), r.esRecallAt10() * 100.0);
        System.out.printf(Locale.ROOT, "  Redis KNN Recall@10     : %.4f (%.2f%%)%n", r.redisRecallAt10(), r.redisRecallAt10() * 100.0);
        System.out.printf(
            Locale.ROOT,
            "  Score Parity            : max |score_es - score_redis| = %.2e across %d overlapping hits%n",
            r.maxScoreDelta(),
            r.overlappingPairs()
        );
    }

    @SuppressForbidden(reason = "CLI benchmark tool writes comparison table to stdout")
    private static void printComparisonTable(List<LatencyStats> results) {
        System.out.println();
        System.out.println("--- Search Performance Results (Lower latency / Higher QPS is better) ---");
        System.out.println(
            "| Scenario | Conc | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | QPS Ratio (redis/es) |"
        );
        System.out.println("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|");

        Map<String, Double> esQpsByKey = new HashMap<>();
        for (LatencyStats st : results) {
            if ("es_knn".equals(st.engine())) {
                esQpsByKey.put(st.scenario() + "#" + st.concurrency(), st.qps());
            }
        }
        for (LatencyStats st : results) {
            String ratioStr = "-";
            if ("redis_knn".equals(st.engine())) {
                Double esQps = esQpsByKey.get(st.scenario() + "#" + st.concurrency());
                if (esQps != null && esQps > 0.0) {
                    ratioStr = String.format(Locale.ROOT, "%.2fx", st.qps() / esQps);
                }
            }
            System.out.printf(
                Locale.ROOT,
                "| %s | %d | %s | %.1f | %.2f | %.2f | %.2f | %.2f | %.2f | %s |%n",
                st.scenario(),
                st.concurrency(),
                st.engine(),
                st.qps(),
                st.avgMs(),
                st.p50Ms(),
                st.p95Ms(),
                st.p99Ms(),
                st.maxMs(),
                ratioStr
            );
        }
    }

    private static void writeJsonReport(Config cfg, IndexStats idx, RecallReport recall, List<LatencyStats> results) throws IOException {
        Path parent = cfg.outputJson().toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        try (XContentBuilder b = XContentFactory.jsonBuilder().prettyPrint()) {
            b.startObject();
            b.startObject("config");
            b.field("docs", cfg.docs());
            b.field("dims", cfg.dims());
            b.field("clusters", cfg.clusters());
            b.field("shards", cfg.shards());
            b.field("hnsw_m", cfg.hnswM());
            b.field("ef_construction", cfg.efConstruction());
            b.field("ef_search", cfg.efSearch());
            b.field("warmup_iters", cfg.warmupIters());
            b.field("measure_iters", cfg.measureIters());
            b.field("es_nodes", Math.max(1, cfg.externalEsUrls().size()));
            b.field("redis_masters", cfg.redisNodes().size());
            b.field("channels_per_node", cfg.channelsPerNode());
            b.field("es_processors", cfg.esProcessors());
            b.field("cpu_pin_info", cfg.cpuPinInfo());
            b.endObject();

            b.startObject("indexing");
            b.field("es_knn_index_sec", round(idx.esKnnIndexSec(), 3));
            b.field("es_knn_forcemerge_sec", round(idx.esKnnForceMergeSec(), 3));
            b.field("es_knn_store_bytes", idx.esKnnStoreBytes());
            b.field("es_redis_index_sec", round(idx.esRedisIndexSec(), 3));
            b.field("es_redis_forcemerge_sec", round(idx.esRedisForceMergeSec(), 3));
            b.field("es_redis_store_bytes", idx.esRedisStoreBytes());
            b.field("redis_index_sec", round(idx.redisIndexSec(), 3));
            b.field("redis_used_memory_bytes", idx.redisUsedMemoryBytes());
            b.field("redis_rss_memory_bytes", idx.redisRssMemoryBytes());
            b.endObject();

            b.startObject("recall");
            b.field("es_recall_at_10", round(recall.esRecallAt10(), 6));
            b.field("redis_recall_at_10", round(recall.redisRecallAt10(), 6));
            b.field("max_score_delta", round(recall.maxScoreDelta(), 9));
            b.field("overlapping_pairs", recall.overlappingPairs());
            b.endObject();

            b.startArray("results");
            for (LatencyStats r : results) {
                b.startObject();
                b.field("scenario", r.scenario());
                b.field("engine", r.engine());
                b.field("concurrency", r.concurrency());
                b.field("requests", r.requests());
                b.field("qps", round(r.qps(), 2));
                b.field("avg_ms", round(r.avgMs(), 3));
                b.field("p50_ms", round(r.p50Ms(), 3));
                b.field("p95_ms", round(r.p95Ms(), 3));
                b.field("p99_ms", round(r.p99Ms(), 3));
                b.field("max_ms", round(r.maxMs(), 3));
                b.endObject();
            }
            b.endArray();
            b.endObject();
            Files.writeString(cfg.outputJson(), BytesReference.bytes(b).utf8ToString() + "\n", StandardCharsets.UTF_8);
        }
    }

    static void writeJsonReportForTest(Config cfg, IndexStats idx, RecallReport recall, List<LatencyStats> results) throws IOException {
        writeJsonReport(cfg, idx, recall, results);
    }

    private static double round(double value, int decimals) {
        double scale = Math.pow(10.0, decimals);
        return Math.round(value * scale) / scale;
    }

    private static void deleteRecursively(Path dir) {
        try (var stream = Files.walk(dir)) {
            stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {}
            });
        } catch (IOException ignored) {}
    }
}
