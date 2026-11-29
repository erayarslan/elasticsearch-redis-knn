/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.plugin.redisknn;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;

/**
 * Immutable TCP endpoint ({@code host:port}) representing a Redis server or cluster master node.
 */
public record RedisEndpoint(String host, int port) {

    public RedisEndpoint {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Redis endpoint host must not be blank");
        }
        for (int i = 0; i < host.length(); i++) {
            char c = host.charAt(i);
            if (c <= 0x20 || c == 0x7f || c == '[' || c == ']') {
                throw new IllegalArgumentException(
                    "Redis endpoint host must not contain whitespace, control characters, or brackets (use bare IPv6 host without [])"
                );
            }
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Redis endpoint port must be between 1 and 65535, got [" + port + "]");
        }
    }

    /**
     * Parses a {@code host:port} or IPv6 {@code [host]:port} string into a {@link RedisEndpoint}.
     */
    public static RedisEndpoint parse(String spec) {
        Objects.requireNonNull(spec, "Redis endpoint spec must not be null");
        String trimmed = spec.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("Redis endpoint spec must not be blank");
        }
        final String host;
        final String portStr;
        if (trimmed.startsWith("[")) {
            int closing = trimmed.indexOf(']');
            if (closing < 0 || closing + 2 > trimmed.length() || trimmed.charAt(closing + 1) != ':') {
                throw new IllegalArgumentException("Invalid IPv6 Redis endpoint [" + spec + "]; expected [host]:port");
            }
            host = trimmed.substring(1, closing);
            portStr = trimmed.substring(closing + 2);
        } else {
            int colon = trimmed.lastIndexOf(':');
            if (colon <= 0 || colon == trimmed.length() - 1) {
                throw new IllegalArgumentException("Invalid Redis endpoint [" + spec + "]; expected host:port");
            }
            host = trimmed.substring(0, colon);
            if (host.indexOf(':') >= 0) {
                throw new IllegalArgumentException("Invalid IPv6 Redis endpoint [" + spec + "]; bracket IPv6 host as [host]:port");
            }
            portStr = trimmed.substring(colon + 1);
        }
        final int port;
        try {
            port = Integer.parseInt(portStr);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid port in Redis endpoint [" + spec + "]", e);
        }
        return new RedisEndpoint(host, port);
    }

    /**
     * Parses and deduplicates a list of {@code host:port} endpoint strings while preserving order.
     */
    public static List<RedisEndpoint> parseList(List<String> specs) {
        if (specs == null || specs.isEmpty()) {
            return List.of();
        }
        LinkedHashSet<RedisEndpoint> unique = new LinkedHashSet<>(specs.size());
        for (String spec : specs) {
            unique.add(parse(spec));
        }
        return List.copyOf(new ArrayList<>(unique));
    }

    @Override
    public String toString() {
        return host.indexOf(':') >= 0 ? "[" + host + "]:" + port : host + ":" + port;
    }
}
