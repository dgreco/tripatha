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

import static org.tripatha.api.RdfCloudTripleStoreConstants.NUM_THREADS;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.tripatha.api.RdfCloudTripleStoreConstants;
import org.tripatha.api.RdfCloudTripleStoreConstants.TABLE_LAYOUT;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.layout.TableLayoutStrategy;
import org.tripatha.api.resolver.RyaTripleContext;
import org.tripatha.api.resolver.triple.TripleRow;
import org.tripatha.api.resolver.triple.TripleRowResolverException;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.TableWriter;
import org.tripatha.store.spi.WriterOptions;

/** Rebuilds the histogram family only. The DAO coordinates writers and publishes completeness. */
record HistogramBackfill(Store store, TableLayoutStrategy tables, RyaTripleContext context,
        WriterOptions options, int batchSize) {
    void rebuild(final TableWriter writer) throws TripleRowResolverException {
        final Set<String> predicates = trackedPredicates();
        // Clear any prior histogram cells so backfill is idempotent.
        store.deleteVisible(tables.getEval(), List.of(KeyRange.all()),
                ScanSpec.builder(Auths.ALL_HELD).family(ValueHistograms.FAMILY_BYTES).threads(NUM_THREADS).build(),
                options);
        final ValueHistograms.Batch batch = new ValueHistograms.Batch();
        final ScanSpec poSpec = ScanSpec.builder(Auths.ALL_HELD).build();
        for (final String predicate : predicates) {
            final byte[] prefix = (predicate + RdfCloudTripleStoreConstants.DELIM).getBytes(StandardCharsets.UTF_8);
            try (CellScanner cells = store.scan(tables.getPo(), KeyRange.prefix(prefix), poSpec)) {
                while (cells.hasNext()) {
                    final Cell c = cells.next();
                    final RyaStatement st = context.deserializeTriple(TABLE_LAYOUT.PO,
                            new TripleRow(c.row(), c.family(), c.qualifier(),
                                    c.timestamp(), c.visibility(), c.value()));
                    batch.add(st, 1);
                    if (batch.size() >= batchSize) {
                        batch.writeTo(writer);
                    }
                }
            }
        }
        batch.writeTo(writer);
    }

    private Set<String> trackedPredicates() {
        final Set<String> predicates = new HashSet<>();
        final ScanSpec markerSpec = ScanSpec.builder(Auths.ALL_HELD).family(DatatypeMarkers.FAMILY_BYTES).build();
        try (CellScanner cells = store.scan(tables.getEval(), KeyRange.all(), markerSpec)) {
            while (cells.hasNext()) {
                final Cell c = cells.next();
                if (store.counterValue(c.value()) > 0
                        && ValueHistograms.isTrackedDatatype(new String(c.qualifier(), StandardCharsets.UTF_8))) {
                    predicates.add(new String(c.row(), StandardCharsets.UTF_8));
                }
            }
        }
        return predicates;
    }
}
