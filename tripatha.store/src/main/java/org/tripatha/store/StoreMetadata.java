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
package org.tripatha.store;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.tripatha.api.RdfCloudTripleStoreConstants.INFO_VERSION;
import static org.tripatha.api.RdfCloudTripleStoreConstants.VERSION_WITH_ENTITY_INDEX;
import static org.tripatha.api.RdfCloudTripleStoreConstants.VERSION_WITH_MARKERS;

import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.TableWriter;

/** The storage format row in the namespace table. The DAO owns the writer and flushes it. */
final class StoreMetadata {
    private static final byte[] ROW = "tripatha".getBytes(UTF_8);
    private static final byte[] VERSION = INFO_VERSION.getBytes(UTF_8);
    private static final byte[] DATATYPES = DatatypeMarkers.FLAG_CF.getBytes(UTF_8);
    private static final byte[] HISTOGRAMS = ValueHistograms.FLAG_CF.getBytes(UTF_8);
    private static final byte[] EMPTY = new byte[0];

    /** A purge must preserve absent flags and the exact histogram definition of older stores. */
    record Snapshot(String version, boolean datatypes, String histogramDefinition) {
        static Snapshot fresh(final boolean entityIndex) {
            return new Snapshot(entityIndex ? VERSION_WITH_ENTITY_INDEX : VERSION_WITH_MARKERS,
                    true, ValueHistograms.DEFINITION);
        }
    }

    private final Store store;
    private final String table;
    private final TableWriter writer;

    StoreMetadata(final Store store, final String table, final TableWriter writer) {
        this.store = store;
        this.table = table;
        this.writer = writer;
    }

    Snapshot snapshot() {
        return new Snapshot(version(), hasDatatypeMarkers(), histogramDefinition());
    }

    String version() {
        return read(VERSION);
    }

    boolean hasDatatypeMarkers() {
        try (CellScanner scanner = scan(DATATYPES)) {
            return scanner.hasNext();
        }
    }

    String histogramDefinition() {
        return read(HISTOGRAMS);
    }

    private String read(final byte[] family) {
        try (CellScanner scanner = scan(family)) {
            return scanner.hasNext() ? new String(scanner.next().value(), UTF_8) : null;
        }
    }

    private CellScanner scan(final byte[] family) {
        final ScanSpec spec = ScanSpec.builder(Auths.NONE).column(family, EMPTY).build();
        return store.scan(table, KeyRange.row(ROW), spec);
    }

    void write(final Snapshot snapshot) {
        if (snapshot.datatypes()) {
            put(DATATYPES, "1");
        }
        if (snapshot.histogramDefinition() != null) {
            writeHistogramDefinition(snapshot.histogramDefinition());
        }
        if (snapshot.version() != null) {
            writeVersion(snapshot.version());
        }
    }

    void writeVersion(final String version) {
        put(VERSION, version);
    }

    void writeHistogramDefinition(final String definition) {
        put(HISTOGRAMS, definition);
    }

    private void put(final byte[] family, final String value) {
        writer.write(new RowMutation(ROW).put(family, EMPTY, EMPTY, value.getBytes(UTF_8)));
    }
}
