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

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class RedisVsEsKnnLocalBenchmarkTests extends ESTestCase {

    public void testConfigParseValidation() {
        expectThrows(IllegalArgumentException.class, () -> RedisVsEsKnnLocalBenchmark.Config.parse(new String[] { "--docs=0" }));
        expectThrows(IllegalArgumentException.class, () -> RedisVsEsKnnLocalBenchmark.Config.parse(new String[] { "--ef-search=5" }));
        expectThrows(IllegalArgumentException.class, () -> RedisVsEsKnnLocalBenchmark.Config.parse(new String[] { "--measure-iters=0" }));
        expectThrows(IllegalArgumentException.class, () -> RedisVsEsKnnLocalBenchmark.Config.parse(new String[] { "--recall-sample=0" }));
        expectThrows(IllegalArgumentException.class, () -> RedisVsEsKnnLocalBenchmark.Config.parse(new String[] { "--m=1" }));

        RedisVsEsKnnLocalBenchmark.Config valid = RedisVsEsKnnLocalBenchmark.Config.parse(
            new String[] { "--docs=5", "--ef-search=5", "--measure-iters=10", "--recall-sample=2" }
        );
        assertThat(valid.docs(), equalTo(5));
        assertThat(valid.efSearch(), equalTo(5));
    }

    public void testWriteJsonReportProducesValidEscapedJson() throws Exception {
        Path outFile = createTempDir().resolve("report.json");
        RedisVsEsKnnLocalBenchmark.Config cfg = RedisVsEsKnnLocalBenchmark.Config.parse(
            new String[] {
                "--docs=100",
                "--dims=16",
                "--cpu-pin-info=es=[0\\1] \"quoted\"\nline2",
                "--output-json=" + outFile.toAbsolutePath()
            }
        );
        RedisVsEsKnnLocalBenchmark.IndexStats idx = new RedisVsEsKnnLocalBenchmark.IndexStats(
            1.23,
            0.05,
            1024L,
            0.45,
            0.02,
            256L,
            0.88,
            4096L,
            8192L
        );
        RedisVsEsKnnLocalBenchmark.RecallReport recall = new RedisVsEsKnnLocalBenchmark.RecallReport(1.0, 1.0, 1e-7, 100);
        List<RedisVsEsKnnLocalBenchmark.LatencyStats> results = List.of(
            new RedisVsEsKnnLocalBenchmark.LatencyStats("4. Hybrid 2-Hop", "redis_knn", 8, 200, 0.25, 800.0, 10.0, 9.5, 15.0, 20.0, 25.0)
        );

        RedisVsEsKnnLocalBenchmark.writeJsonReportForTest(cfg, idx, recall, results);

        String json = Files.readString(outFile);
        assertFalse("Must write JSON, not Object.toString()", json.contains("XContentBuilder@"));
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            @SuppressWarnings("unchecked")
            Map<String, Object> configMap = (Map<String, Object>) root.get("config");
            assertThat(configMap.get("docs"), equalTo(100));
            assertThat(configMap.get("cpu_pin_info"), equalTo("es=[0\\1] \"quoted\"\nline2"));
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> resList = (List<Map<String, Object>>) root.get("results");
            assertThat(resList.size(), equalTo(1));
            assertThat(resList.get(0).get("engine"), equalTo("redis_knn"));
        }
    }
}
