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

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.ReloadablePlugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.ScalingExecutorBuilder;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Elasticsearch {@link SearchPlugin} that offloads HNSW vector search to an external
 * Redis (RediSearch) cluster via coordinator-side async rewrite and Murmur3
 * shard partitioning with per-slice {@code writeVLong} delta encoding.
 */
public class RedisKnnPlugin extends Plugin implements SearchPlugin, ReloadablePlugin {

    public static final String EXECUTOR_NAME = "redis_knn";

    private final Settings settings;
    private final AtomicReference<RedisKnnService> serviceRef = new AtomicReference<>();

    public RedisKnnPlugin(Settings settings) {
        this.settings = settings;
    }

    @Override
    public List<Setting<?>> getSettings() {
        return RedisKnnSettings.getSettings();
    }

    @Override
    public List<ExecutorBuilder<?>> getExecutorBuilders(Settings settings) {
        int maxConnections = RedisKnnSettings.REDIS_MAX_CONNECTIONS.get(settings);
        // Reserve 1 thread for the NIO selector loop plus >= 3 threads for callbacks and bounded DNS resolution.
        int maxThreads = Math.max(4, Math.min(1025, maxConnections + 1));
        return List.of(new ScalingExecutorBuilder(EXECUTOR_NAME, 0, maxThreads, TimeValue.timeValueSeconds(30), false));
    }

    @Override
    public Collection<Object> createComponents(PluginServices services) {
        RedisKnnService service = new RedisKnnService(settings, services.clusterService(), services.threadPool());
        serviceRef.set(service);
        return List.of(service);
    }

    @Override
    public void reload(Settings settingsToLoad) {
        RedisKnnService service = serviceRef.get();
        if (service != null) {
            service.reloadCredentials(settingsToLoad);
        }
    }

    @Override
    public List<QuerySpec<?>> getQueries() {
        return List.of(
            new QuerySpec<>(
                RedisKnnQueryBuilder.NAME,
                in -> new RedisKnnQueryBuilder(in, serviceRef::get),
                parser -> RedisKnnQueryBuilder.fromXContent(parser, serviceRef::get)
            ),
            new QuerySpec<>(RedisScoreQueryBuilder.NAME, RedisScoreQueryBuilder::new, RedisScoreQueryBuilder::fromXContent)
        );
    }
}
