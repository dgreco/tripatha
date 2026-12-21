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
package org.tripatha.spark.sql;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.UTF8String;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.tripatha.api.RdfCloudTripleStoreConstants.TABLE_LAYOUT;
import org.tripatha.api.RdfCloudTripleStoreUtils;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.query.strategy.ByteRange;
import org.tripatha.api.query.strategy.TriplePatternStrategy;
import org.tripatha.api.resolver.RyaContext;
import org.tripatha.api.resolver.RyaTripleContext;
import org.tripatha.api.resolver.triple.TripleRow;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.Stores;

/**
 * Split-aligned parallel Spark DataSource V2 {@link Scan} and {@link Batch} reader over any
 * Tripatha {@link Store} backend (HBase, Accumulo, or RocksDB; ARCH.md §20.8, O12).
 *
 * <p>Selects the optimal index table ({@code spo}, {@code po}, or {@code osp}) via
 * {@link RyaTripleContext}, slices the resulting {@link KeyRange} along the table's actual HBase
 * region or Accumulo tablet split boundaries ({@code TableAdmin.splitRows}), and executes each
 * slice in parallel on Spark executors with native cell-level visibility {@code auths} enforcement.
 */
public final class TripathaScan implements Scan, Batch {
    private static final int DEFAULT_MAX_PARTITIONS = 256;

    private final StructType readSchema;
    private final String backend;
    private final String tablePrefix;
    private final String authsCsv;
    private final int maxPartitions;
    private final Map<String, String> backendSettings;
    private final String subjectFilter;
    private final String predicateFilter;
    private final String objectFilter;
    private final String datatypeFilter;
    private final String graphFilter;

    TripathaScan(final StructType readSchema, final Map<String, String> options,
            final String subjectFilter, final String predicateFilter,
            final String objectFilter, final String datatypeFilter, final String graphFilter) {
        this.readSchema = readSchema;
        this.backend = requireOption(options, "backend").toLowerCase(Locale.ROOT);
        this.tablePrefix = option(options, "tablePrefix", "tripatha_");
        this.authsCsv = option(options, "auths", "");
        this.maxPartitions = Math.max(1, Integer.parseInt(option(options, "maxPartitions", String.valueOf(DEFAULT_MAX_PARTITIONS))));
        this.backendSettings = extractBackendSettings(options);
        this.subjectFilter = subjectFilter;
        this.predicateFilter = predicateFilter;
        this.objectFilter = objectFilter;
        this.datatypeFilter = datatypeFilter;
        this.graphFilter = graphFilter;
    }

    @Override
    public StructType readSchema() {
        return readSchema;
    }

    @Override
    public String description() {
        return "TripathaScan[backend=" + backend + ", prefix=" + tablePrefix
                + (subjectFilter != null ? ", s=" + subjectFilter : "")
                + (predicateFilter != null ? ", p=" + predicateFilter : "")
                + (objectFilter != null ? ", o=" + objectFilter : "")
                + (graphFilter != null ? ", g=" + graphFilter : "")
                + "]";
    }

    @Override
    public Batch toBatch() {
        return this;
    }

    @Override
    public InputPartition[] planInputPartitions() {
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix(tablePrefix);
        final RyaTripleContext tripleContext = RyaTripleContext.getInstance(conf);

        final RyaIRI subj = subjectFilter != null ? new RyaIRI(subjectFilter) : null;
        final RyaIRI pred = predicateFilter != null ? new RyaIRI(predicateFilter) : null;
        final RyaType obj = buildObjectPattern(objectFilter, datatypeFilter);
        final RyaIRI ctx = graphFilter != null ? new RyaIRI(graphFilter) : null;

        final RyaStatement pattern = new RyaStatement(subj, pred, obj, ctx);
        final TriplePatternStrategy strategy = tripleContext.retrieveStrategy(pattern);
        final TABLE_LAYOUT layout;
        final KeyRange fullRange;
        if (strategy != null) {
            final Map.Entry<TABLE_LAYOUT, ByteRange> defined;
            try {
                defined = strategy.defineRange(subj, pred, obj, ctx, conf);
            } catch (final IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
            layout = defined.getKey();
            fullRange = toKeyRange(defined.getValue());
        } else {
            layout = TABLE_LAYOUT.SPO;
            fullRange = KeyRange.all();
        }
        final String tableName = RdfCloudTripleStoreUtils.layoutToTable(layout, conf.getTableLayoutStrategy());
        final byte[] rowSuffix = obj != null ? objectTypeSuffix(obj) : null;

        final List<byte[]> splits;
        try (Store store = Stores.open(backend, toProperties(backendSettings))) {
            splits = store.tables().splitRows(tableName, maxPartitions);
        }
        final List<Slice> slices = sliceRange(fullRange, splits);
        final InputPartition[] partitions = new InputPartition[slices.size()];
        for (int i = 0; i < slices.size(); i++) {
            final Slice s = slices.get(i);
            partitions[i] = new TripathaPartition(
                    backend, tableName, tablePrefix, layout.name(), authsCsv, backendSettings,
                    s.start(), s.startInclusive(), s.end(), s.endInclusive(),
                    graphFilter, rowSuffix);
        }
        return partitions;
    }

    @Override
    public PartitionReaderFactory createReaderFactory() {
        final String[] columns = new String[readSchema.fields().length];
        for (int i = 0; i < columns.length; i++) {
            columns[i] = readSchema.fields()[i].name().toLowerCase(Locale.ROOT);
        }
        return new TripathaReaderFactory(columns);
    }

    /** Disjoint byte-range slice aligned to backend split boundaries. */
    public record Slice(byte[] start, boolean startInclusive, byte[] end, boolean endInclusive) {
    }

    /**
     * Intersects {@code range} with sorted table split rows (unsigned byte order) to produce
     * disjoint, complete slices whose union equals {@code range}.
     */
    public static List<Slice> sliceRange(final KeyRange range, final List<byte[]> splitRows) {
        final byte[] rangeStart = range.start();
        final boolean rangeStartInc = range.startInclusive();
        final byte[] rangeEnd = range.end();
        final boolean rangeEndInc = range.endInclusive();
        if (splitRows == null || splitRows.isEmpty()) {
            return List.of(new Slice(rangeStart, rangeStartInc, rangeEnd, rangeEndInc));
        }
        final List<byte[]> inside = new ArrayList<>();
        for (final byte[] split : splitRows) {
            if (split == null || split.length == 0) {
                continue;
            }
            if (rangeStart != null) {
                final int cmpStart = Arrays.compareUnsigned(split, rangeStart);
                if (cmpStart <= 0) {
                    continue;
                }
            }
            if (rangeEnd != null) {
                final int cmpEnd = Arrays.compareUnsigned(split, rangeEnd);
                if (cmpEnd >= 0) {
                    continue;
                }
            }
            if (!inside.isEmpty() && Arrays.compareUnsigned(inside.get(inside.size() - 1), split) == 0) {
                continue;
            }
            inside.add(split);
        }
        if (inside.isEmpty()) {
            return List.of(new Slice(rangeStart, rangeStartInc, rangeEnd, rangeEndInc));
        }
        final List<Slice> out = new ArrayList<>(inside.size() + 1);
        byte[] curStart = rangeStart;
        boolean curStartInc = rangeStartInc;
        for (final byte[] split : inside) {
            out.add(new Slice(curStart, curStartInc, split, false));
            curStart = split;
            curStartInc = true;
        }
        out.add(new Slice(curStart, curStartInc, rangeEnd, rangeEndInc));
        return out;
    }

    private static RyaType buildObjectPattern(final String objectValue, final String datatypeIri) {
        if (objectValue == null || datatypeIri == null) {
            return null;
        }
        final IRI dt = SimpleValueFactory.getInstance().createIRI(datatypeIri);
        if (XMLSchema.ANYURI.equals(dt)) {
            return new RyaIRI(objectValue);
        }
        return new RyaType(dt, objectValue);
    }

    private static byte[] objectTypeSuffix(final RyaType obj) {
        try {
            return RyaContext.getInstance().serializeType(obj)[1];
        } catch (final Exception e) {
            return null;
        }
    }

    private static KeyRange toKeyRange(final ByteRange byteRange) {
        final byte[] start = byteRange.getStart();
        final byte[] end = byteRange.getEnd();
        final byte[] startKey = start == null || start.length == 0 ? null : start;
        final byte[] endKey = end == null || end.length == 0 ? null : end;
        return KeyRange.rows(startKey, true, endKey, true);
    }

    static String requireOption(final Map<String, String> options, final String key) {
        final String val = option(options, key, null);
        if (val == null || val.isBlank()) {
            throw new IllegalArgumentException("Tripatha Spark DataSource requires option '" + key + "'");
        }
        return val.trim();
    }

    static String option(final Map<String, String> options, final String key, final String fallback) {
        for (final Map.Entry<String, String> e : options.entrySet()) {
            if (e.getKey().equalsIgnoreCase(key)) {
                return e.getValue();
            }
        }
        return fallback;
    }

    static Map<String, String> extractBackendSettings(final Map<String, String> options) {
        final Map<String, String> out = new LinkedHashMap<>();
        for (final Map.Entry<String, String> e : options.entrySet()) {
            final String k = e.getKey();
            final String lower = k.toLowerCase(Locale.ROOT);
            if (lower.equals("backend") || lower.equals("tableprefix") || lower.equals("auths")
                    || lower.equals("maxpartitions") || lower.equals("path") || lower.equals("paths")
                    || lower.equals("writemode") || lower.equals("defaultvisibility")
                    || lower.equals("defaultgraph") || lower.equals("batchsize")
                    || lower.equals("maintainstats") || lower.equals("textindex")
                    || lower.equals("geoindex") || lower.equals("entityindex")) {
                continue;
            }
            out.put(k, e.getValue());
        }
        return out;
    }

    static Properties toProperties(final Map<String, String> settings) {
        final Properties props = new Properties();
        props.putAll(settings);
        return props;
    }

    static Auths parseAuths(final String authsCsv) {
        if (authsCsv == null || authsCsv.isBlank()) {
            return Auths.NONE;
        }
        final List<String> labels = new ArrayList<>();
        for (final String part : authsCsv.split(",")) {
            final String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                labels.add(trimmed);
            }
        }
        return labels.isEmpty() ? Auths.NONE : Auths.of(labels);
    }

    /** Serializable Spark partition describing one split-aligned key range on one Tripatha table. */
    public static final class TripathaPartition implements InputPartition, Serializable {
        private static final long serialVersionUID = 1L;

        final String backend;
        final String tableName;
        final String tablePrefix;
        final String layoutName;
        final String authsCsv;
        final Map<String, String> backendSettings;
        final byte[] start;
        final boolean startInclusive;
        final byte[] end;
        final boolean endInclusive;
        final String graphFilter;
        final byte[] rowSuffix;

        TripathaPartition(final String backend, final String tableName, final String tablePrefix,
                final String layoutName, final String authsCsv, final Map<String, String> backendSettings,
                final byte[] start, final boolean startInclusive, final byte[] end, final boolean endInclusive,
                final String graphFilter, final byte[] rowSuffix) {
            this.backend = backend;
            this.tableName = tableName;
            this.tablePrefix = tablePrefix;
            this.layoutName = layoutName;
            this.authsCsv = authsCsv;
            this.backendSettings = new LinkedHashMap<>(backendSettings);
            this.start = start;
            this.startInclusive = startInclusive;
            this.end = end;
            this.endInclusive = endInclusive;
            this.graphFilter = graphFilter;
            this.rowSuffix = rowSuffix;
        }
    }

    /** Executor-side factory opening a {@link PartitionReader} for each {@link TripathaPartition}. */
    public static final class TripathaReaderFactory implements PartitionReaderFactory, Serializable {
        private static final long serialVersionUID = 1L;

        private final String[] columns;

        TripathaReaderFactory(final String[] columns) {
            this.columns = columns;
        }

        @Override
        public PartitionReader<InternalRow> createReader(final InputPartition partition) {
            return new TripathaPartitionReader((TripathaPartition) partition, columns);
        }
    }

    private static final class TripathaPartitionReader implements PartitionReader<InternalRow> {
        private final Store store;
        private final CellScanner scanner;
        private final TABLE_LAYOUT layout;
        private final RyaTripleContext tripleContext;
        private final String[] columns;
        private final boolean needVisibility;
        private final boolean needTripleDecode;
        private InternalRow current;

        TripathaPartitionReader(final TripathaPartition p, final String[] columns) {
            this.columns = columns;
            boolean vis = false;
            boolean decode = false;
            for (final String col : columns) {
                if (TripathaDataSource.COL_VISIBILITY.equals(col)) {
                    vis = true;
                } else {
                    decode = true;
                }
            }
            this.needVisibility = vis;
            this.needTripleDecode = decode;
            this.layout = TABLE_LAYOUT.valueOf(p.layoutName);
            final StoreRdfConfiguration conf = new StoreRdfConfiguration();
            conf.setTablePrefix(p.tablePrefix);
            this.tripleContext = RyaTripleContext.getInstance(conf);

            this.store = Stores.open(p.backend, toProperties(p.backendSettings));
            try {
                final KeyRange range = (p.start == null && p.end == null)
                        ? KeyRange.all()
                        : KeyRange.rows(p.start, p.startInclusive, p.end, p.endInclusive);
                final ScanSpec.Builder spec = ScanSpec.builder(parseAuths(p.authsCsv));
                if (p.graphFilter != null && !p.graphFilter.isEmpty()) {
                    spec.family(p.graphFilter.getBytes(StandardCharsets.UTF_8));
                }
                if (p.rowSuffix != null && p.rowSuffix.length > 0) {
                    spec.rowSuffix(p.rowSuffix);
                }
                this.scanner = store.scan(p.tableName, range, spec.build());
            } catch (final RuntimeException e) {
                store.close();
                throw e;
            }
        }

        @Override
        public boolean next() throws IOException {
            if (!scanner.hasNext()) {
                return false;
            }
            final Cell cell = scanner.next();
            final Object[] values = new Object[columns.length];
            RyaStatement st = null;
            if (needTripleDecode) {
                try {
                    st = tripleContext.deserializeTriple(layout, new TripleRow(
                            cell.row(), cell.family(), cell.qualifier(),
                            cell.timestamp(), cell.visibility(), cell.value()));
                } catch (final Exception e) {
                    throw new IOException("Failed to deserialize Tripatha cell in " + layout, e);
                }
            }
            for (int i = 0; i < columns.length; i++) {
                values[i] = switch (columns[i]) {
                    case TripathaDataSource.COL_SUBJECT -> UTF8String.fromString(st.getSubject().getData());
                    case TripathaDataSource.COL_PREDICATE -> UTF8String.fromString(st.getPredicate().getData());
                    case TripathaDataSource.COL_OBJECT -> UTF8String.fromString(st.getObject().getData());
                    case TripathaDataSource.COL_DATATYPE -> UTF8String.fromString(st.getObject().getDataType().stringValue());
                    case TripathaDataSource.COL_LANGUAGE -> {
                        final String lang = st.getObject().getLanguage();
                        yield lang == null || lang.isEmpty() ? null : UTF8String.fromString(lang);
                    }
                    case TripathaDataSource.COL_GRAPH -> {
                        final RyaIRI g = st.getContext();
                        yield g == null || g.getData() == null || g.getData().isEmpty()
                                ? null : UTF8String.fromString(g.getData());
                    }
                    case TripathaDataSource.COL_VISIBILITY -> {
                        final byte[] v = cell.visibility();
                        yield v == null || v.length == 0 ? null : UTF8String.fromBytes(v);
                    }
                    default -> null;
                };
            }
            this.current = new GenericInternalRow(values);
            return true;
        }

        @Override
        public InternalRow get() {
            return current;
        }

        @Override
        public void close() throws IOException {
            try {
                if (scanner != null) {
                    scanner.close();
                }
            } finally {
                if (store != null) {
                    store.close();
                }
            }
        }
    }
}
