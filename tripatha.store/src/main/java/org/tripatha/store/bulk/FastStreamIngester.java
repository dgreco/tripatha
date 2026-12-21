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
package org.tripatha.store.bulk;

import java.io.IOException;
import java.io.InputStream;
import java.util.function.Function;

import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Optional backend capability for high-throughput live streaming ingestion of N-Triples / N-Quads
 * directly into the underlying storage engine with full crash durability (O56).
 *
 * <p>Backends that do not implement this interface (or return {@code -1} for an unsupported
 * configuration such as secondary text/geo indexes) fall back transparently to
 * {@link org.tripatha.store.RyaStoreDAO#add(java.util.Iterator)}.
 */
public interface FastStreamIngester {

    /**
     * Streams UTF-8 N-Triples or N-Quads lines from {@code input} directly into the live store.
     *
     * @return the number of statements ingested, or {@code -1} if the backend defers to the standard
     *         {@code RyaStoreDAO.add} path for this configuration
     */
    long ingestLines(StoreRdfConfiguration conf, InputStream input, RyaIRI defaultGraph,
            boolean forceGraph, byte[] visibility, Function<String, RyaStatement> fallback) throws IOException;
}
