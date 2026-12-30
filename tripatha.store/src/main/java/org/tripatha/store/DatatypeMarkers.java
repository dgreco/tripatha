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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.resolver.RyaContext;
import org.tripatha.api.resolver.RyaTypeResolver;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.trace.StoreTrace;

/**
 * Which datatypes the objects of each predicate use (ARCH.md 20.3.5, O14), so that a comparison
 * filter can read one range of values per type instead of every statement of the predicate.
 *
 * <p>A marker is a counter cell in {@code eval}: the predicate as row, family {@code t}, the
 * object's datatype IRI as qualifier, the statement's label, and a delta of 1 (eval is a counter
 * table, so every backend sums it). Every add writes the markers of its statements, once per
 * call and key, whether or not statistics are on. Only a purge removes them: a marker for a type
 * with no values left only narrows less.
 *
 * <p>A reader sees a marker under the same labels as the statements it stands for, so it learns
 * only the types of statements it may see. A type is present when any of its visible cells holds
 * more than zero. Markers only ever receive +1 deltas, so a cell at zero is one a purge reset:
 * HBase's increment mode sets a purged counter to zero instead of deleting it, and the next add
 * of that type brings it back to 1.
 *
 * <p>The markers are complete only in a store that code writing them created. Such a store has a
 * flag in {@code ns} (row {@code tripatha}, family {@code datatypes}), written with the store.
 */
public final class DatatypeMarkers {
    /** The eval column family of the markers. */
    public static final String FAMILY = "t";
    /** The ns column family of the flag that says a store's markers are complete. */
    public static final String FLAG_CF = "datatypes";

    static final byte[] FAMILY_BYTES = FAMILY.getBytes(StandardCharsets.UTF_8);

    private DatatypeMarkers() {
    }

    /** One marker: a predicate, its object's datatype and the statement's label (one char per byte). */
    record Key(String predicate, String datatype, String visibility) {
        static Key of(final RyaStatement stmt) {
            return of(stmt, null);
        }

        static Key of(final RyaStatement stmt, final byte[] spoRow) {
            final byte[] cv = stmt.getColumnVisibility();
            return new Key(stmt.getPredicate().getData(), DatatypeMarkers.datatype(stmt, spoRow),
                    cv == null ? "" : new String(cv, StandardCharsets.ISO_8859_1));
        }

        RowMutation mutation() {
            return new RowMutation(predicate.getBytes(StandardCharsets.UTF_8)).addToCounter(FAMILY_BYTES,
                    datatype.getBytes(StandardCharsets.UTF_8), visibility.getBytes(StandardCharsets.ISO_8859_1), 1);
        }
    }

    /**
     * The object's datatype IRI, or empty when it has none or fell back to a non-sortable marker
     * (e.g. an ill-typed or out-of-range numeric literal stored via {@code CustomDatatypeResolver}),
     * so value-range scans will not miss fallback-encoded values.
     */
    static String datatype(final RyaStatement stmt, final byte[] spoRow) {
        final RyaType obj = stmt.getObject();
        final IRI dt = obj.getDataType();
        if (dt == null) {
            return "";
        }
        if (!(obj instanceof RyaIRI) && XMLSchema.ANYURI.equals(dt)) {
            return "";
        }
        if (spoRow != null && spoRow.length > 0) {
            final RyaTypeResolver expected = RyaContext.getInstance().retrieveResolver(dt);
            if (expected != null && spoRow[spoRow.length - 1] != expected.getMarkerByte()) {
                return "";
            }
        }
        return dt.stringValue();
    }

    /**
     * What one scan of a predicate's {@code eval} row returns: its object datatypes (family
     * {@code t}) and, when the store keeps histograms and they were asked for, its value histogram
     * (family {@code h}, ARCH.md 20.3.10, O36).
     */
    public record PredicateData(Set<String> datatypes, ValueHistograms.PredicateHistogram histogram) {
    }

    /** Whether the store recorded complete datatype markers in its namespace table. */
    public static boolean isComplete(final Store store, final String nsTable) {
        final ScanSpec spec = ScanSpec.builder(Auths.NONE).column(FLAG_CF.getBytes(StandardCharsets.UTF_8), new byte[0]).build();
        try (CellScanner scanner = store.scan(nsTable, KeyRange.row("tripatha".getBytes(StandardCharsets.UTF_8)), spec)) {
            return scanner.hasNext();
        }
    }

    /**
     * All predicates in {@code poTable} that have at least one visible marker for
     * {@code datatypeIri} (family {@code t} in {@code evalTable}). Lists distinct predicates by
     * skip-scanning {@code poTable} (one seek per predicate, never scanning {@code evalTable} by
     * column family) and then probes only those predicate rows in {@code evalTable}.
     */
    public static Set<String> predicatesWithDatatype(final Store store, final String poTable, final String evalTable,
            final String datatypeIri, final Auths auths) {
        final List<KeyRange> predRows = new ArrayList<>();
        final ScanSpec poSpec = ScanSpec.of(auths);
        try (StoreTrace.Reason why = StoreTrace.reason(() -> "datatype markers: list predicates in " + poTable)) {
            byte[] nextStart = null;
            while (true) {
                final KeyRange range = nextStart == null ? KeyRange.all() : KeyRange.atLeast(nextStart);
                final byte[] row;
                try (CellScanner cells = store.scan(poTable, range, poSpec)) {
                    if (!cells.hasNext()) {
                        break;
                    }
                    row = cells.next().row();
                }
                int sep = 0;
                while (sep < row.length && row[sep] != 0) {
                    sep++;
                }
                if (sep == 0) {
                    break;
                }
                final byte[] pred = Arrays.copyOf(row, sep);
                predRows.add(KeyRange.row(pred));
                final byte[] after = new byte[sep + 1];
                System.arraycopy(pred, 0, after, 0, sep);
                after[sep] = 1;
                nextStart = after;
            }
        }
        if (predRows.isEmpty()) {
            return Set.of();
        }
        final ScanSpec evalSpec = ScanSpec.builder(auths)
                .column(FAMILY_BYTES, datatypeIri.getBytes(StandardCharsets.UTF_8)).build();
        final Set<String> predicates = new TreeSet<>();
        try (StoreTrace.Reason why = StoreTrace.reason(() -> "datatype markers: predicates with " + datatypeIri);
                CellScanner cells = store.batchScan(evalTable, predRows, evalSpec)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                if (store.counterValue(cell.value()) > 0) {
                    predicates.add(new String(cell.row(), StandardCharsets.UTF_8));
                }
            }
        }
        return predicates;
    }

    /**
     * @return the datatypes of the objects of {@code predicate} among the statements {@code auths}
     *         may see: the qualifiers of the visible markers
     */
    static Set<String> read(final Store store, final String evalTable, final String predicate, final Auths auths) {
        return read(store, evalTable, predicate, auths, false).datatypes();
    }

    /**
     * Reads the predicate's datatype markers (family {@code t}) and, when {@code includeHistogram}
     * is true, its value histogram (family {@code h}) in one scan of {@code eval}.
     */
    static PredicateData read(final Store store, final String evalTable, final String predicate, final Auths auths,
            final boolean includeHistogram) {
        final ScanSpec.Builder builder = ScanSpec.builder(auths).family(FAMILY_BYTES);
        if (includeHistogram) {
            builder.family(ValueHistograms.FAMILY_BYTES);
        }
        final ScanSpec spec = builder.build();
        final Set<String> types = new TreeSet<>();
        final Map<String, NavigableMap<String, Long>> rawBuckets = includeHistogram ? new HashMap<>() : null;
        try (StoreTrace.Reason why = StoreTrace.reason(() -> "value ranges: the datatypes of <" + predicate + ">'s objects");
                CellScanner cells = store.scan(evalTable, KeyRange.row(predicate.getBytes(StandardCharsets.UTF_8)), spec)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final long count = store.counterValue(cell.value());
                if (Arrays.equals(cell.family(), FAMILY_BYTES)) {
                    if (count > 0) {
                        types.add(new String(cell.qualifier(), StandardCharsets.UTF_8));
                    }
                } else if (includeHistogram && Arrays.equals(cell.family(), ValueHistograms.FAMILY_BYTES)) {
                    final String q = new String(cell.qualifier(), StandardCharsets.UTF_8);
                    final int sep = q.indexOf(ValueHistograms.SEP);
                    if (sep > 0 && sep + 1 < q.length()) {
                        final String dt = q.substring(0, sep);
                        final String bucket = q.substring(sep + 1);
                        rawBuckets.computeIfAbsent(dt, k -> new TreeMap<>()).merge(bucket, count, Long::sum);
                    }
                }
            }
        }
        if (!includeHistogram) {
            return new PredicateData(types, null);
        }
        // Drop buckets whose summed deltas are <= 0 (e.g., deleted statements or zeroed counters).
        for (final NavigableMap<String, Long> map : rawBuckets.values()) {
            map.values().removeIf(v -> v == null || v <= 0);
        }
        rawBuckets.values().removeIf(Map::isEmpty);
        return new PredicateData(types, new ValueHistograms.PredicateHistogram(rawBuckets));
    }
}
