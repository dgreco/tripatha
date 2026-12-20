/*
 * Copyright 2026 David Greco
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
package org.tripatha.sparql;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import org.eclipse.rdf4j.model.IRI;
import org.springframework.stereotype.Component;

/**
 * Opt-in, bounded, write-invalidating LRU cache for SPARQL query responses
 * ({@code tripatha.sparql.result-cache-mb}, default {@code 0} = disabled).
 *
 * <p>Keyed by query text, negotiated {@code Accept} header, effective authorizations, and dataset
 * graphs so visibility labels and graph scopes are never crossed. Any mutation (SPARQL Update,
 * bulk ingest, or Graph Store write/delete) bumps the write generation and clears the cache; a
 * query that overlapped a write never populates the cache. Non-deterministic queries using
 * {@code NOW()}, {@code RAND()}, {@code UUID()}, {@code STRUUID()}, or {@code BNODE(} bypass the
 * cache automatically.
 */
@Component
public final class QueryResultCache {
    private static final int MAX_ENTRY_CAP_BYTES = 4 * 1024 * 1024;
    private static final Pattern NONDETERMINISTIC = Pattern.compile(
            "\\b(?:now|rand|uuid|struuid|bnode)\\s*\\(|\\bservice\\b", Pattern.CASE_INSENSITIVE);

    private final long maxBytes;
    private final int maxEntryBytes;
    private final AtomicLong generation = new AtomicLong();
    private final LinkedHashMap<CacheKey, Entry> entries = new LinkedHashMap<>(64, 0.75f, true);
    private long currentBytes;

    public QueryResultCache(final RyaProperties props) {
        final int mb = props.sparql().resultCacheMb();
        this.maxBytes = mb > 0 ? (long) mb * 1024L * 1024L : 0L;
        this.maxEntryBytes = mb > 0 ? (int) Math.min(Math.max(maxBytes / 4L, 64L * 1024L), MAX_ENTRY_CAP_BYTES) : 0;
    }

    public boolean isEnabled() {
        return maxBytes > 0L;
    }

    public int maxEntryBytes() {
        return maxEntryBytes;
    }

    public boolean isCacheable(final String query) {
        return isEnabled() && query != null && !NONDETERMINISTIC.matcher(query).find();
    }

    public long currentGeneration() {
        return generation.get();
    }

    public CacheKey keyOf(final String query, final String accept, final SparqlRequest request) {
        final String normAccept = accept == null ? "" : accept.trim().toLowerCase(Locale.ROOT);
        return new CacheKey(query, normAccept, request.authorizations(), request.defaultGraphs(), request.namedGraphs());
    }

    public synchronized Entry get(final CacheKey key) {
        if (maxBytes <= 0L) {
            return null;
        }
        return entries.get(key);
    }

    public synchronized void put(final CacheKey key, final String contentType, final byte[] body, final long startGeneration) {
        if (maxBytes <= 0L || body == null || body.length > maxEntryBytes || generation.get() != startGeneration) {
            return;
        }
        final Entry next = new Entry(contentType, body);
        final Entry prev = entries.put(key, next);
        if (prev != null) {
            currentBytes -= prev.body().length;
        }
        currentBytes += body.length;
        final Iterator<Map.Entry<CacheKey, Entry>> it = entries.entrySet().iterator();
        while (currentBytes > maxBytes && it.hasNext()) {
            final Map.Entry<CacheKey, Entry> eldest = it.next();
            currentBytes -= eldest.getValue().body().length;
            it.remove();
        }
    }

    /** Clears all cached entries and advances the write generation so in-flight queries cannot repopulate stale data. */
    public void invalidate() {
        generation.incrementAndGet();
        if (maxBytes <= 0L) {
            return;
        }
        synchronized (this) {
            entries.clear();
            currentBytes = 0L;
        }
    }

    public synchronized int size() {
        return entries.size();
    }

    public synchronized long usedBytes() {
        return currentBytes;
    }

    public record CacheKey(String query, String accept, List<String> authorizations,
            List<IRI> defaultGraphs, List<IRI> namedGraphs) {
    }

    public record Entry(String contentType, byte[] body) {
    }
}
