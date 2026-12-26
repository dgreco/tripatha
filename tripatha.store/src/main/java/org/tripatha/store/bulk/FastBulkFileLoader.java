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

import java.io.InputStream;
import java.nio.file.Path;
import java.util.function.Function;

import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Optional backend capability for offline direct-file bulk loading of N-Triples / N-Quads files
 * (plain or {@code .gz}) straight into sorted native storage files (O56).
 *
 * <p>Exposed as an SPI in {@code tripatha.store} so {@code tripatha.sparql} and
 * {@code tripatha.standalone} can run offline bulk loads without importing any backend classes.
 */
public interface FastBulkFileLoader {

    /** Timing and statement count summary of a completed offline bulk load. */
    record Result(long statements, double parseAndPartitionSeconds, double sortAndSstSeconds,
            double ingestSeconds, double totalSeconds) {
        public double statementsPerSecond() {
            return totalSeconds > 0.0 ? statements / totalSeconds : 0.0;
        }
    }

    /**
     * Bulk-loads an N-Triples or N-Quads file (plain or {@code .gz}) directly into this store.
     *
     * @param conf store configuration (table prefix, entity index, stats)
     * @param file input {@code .nt}, {@code .nq}, {@code .nt.gz}, or {@code .nq.gz} file
     * @param defaultGraph optional default graph IRI (null for the default graph)
     * @param forceGraph when {@code true}, overrides any quad graph in the file with {@code defaultGraph}
     * @param visibility optional cell visibility expression (null or empty for none)
     * @param threads worker thread count ({@code <= 0} picks an automatic default)
     * @param tempDir optional parent directory for temporary sort/SST scratch files (null uses the store directory)
     * @param buckets range-partition bucket count per table ({@code <= 0} auto-scales from input file size)
     * @param fallback optional Rio fallback parser for lines that need full RDF 1.2 / exotic syntax handling
     */
    Result bulkLoadFile(StoreRdfConfiguration conf, Path file, RyaIRI defaultGraph, boolean forceGraph,
            String visibility, int threads, Path tempDir, int buckets,
            Function<String, RyaStatement> fallback) throws Exception;

    /**
     * Bulk-loads an uncompressed N-Triples or N-Quads byte stream directly into this store,
     * allowing callers to pipe streamed Turtle / TriG / RDF/XML conversions without writing a
     * temporary intermediate file to disk.
     */
    Result bulkLoadStream(StoreRdfConfiguration conf, InputStream ntOrNqStream, long estimatedBytes,
            RyaIRI defaultGraph, boolean forceGraph, String visibility, int threads, Path tempDir, int buckets,
            Function<String, RyaStatement> fallback) throws Exception;
}
