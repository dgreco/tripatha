package org.tripatha.store;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * 
 *   http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import static com.google.common.base.Preconditions.checkNotNull;
import static org.tripatha.api.RdfCloudTripleStoreConstants.INFO_NAMESPACE;
import static org.tripatha.api.RdfCloudTripleStoreConstants.NUM_THREADS;
import static org.tripatha.api.RdfCloudTripleStoreConstants.VERSION;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.CloseableIteratorIteration;
import org.eclipse.rdf4j.model.Namespace;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.api.RdfCloudTripleStoreConstants.TABLE_LAYOUT;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.layout.TableLayoutStrategy;
import org.tripatha.api.persist.RyaDAO;
import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.api.persist.RyaNamespaceManager;
import org.tripatha.api.resolver.RyaTripleContext;
import org.tripatha.api.RdfCloudTripleStoreConstants;
import org.tripatha.store.index.EntityIndex;
import org.tripatha.store.index.IndexCatalog;
import org.tripatha.store.index.IndexType;
import org.tripatha.store.index.IndexManager;
import org.tripatha.store.query.RyaStoreQueryEngine;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.TableAdmin;
import org.tripatha.store.spi.TableKind;
import org.tripatha.store.spi.TableWriter;
import org.tripatha.store.spi.WriterOptions;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.TraceText;
import org.tripatha.store.tx.TxBatch;
import org.tripatha.store.tx.TxCoordinator;
import org.tripatha.store.tx.TxJournal;

/**
 * Stores Tripatha statements in a {@link Store} (Accumulo, HBase, ...).
 *
 * <p>Tables, all named {@code <prefix><suffix>}:
 * <ul>
 *   <li>{@code spo}, {@code po}, {@code osp}: every statement, once per table, so that any
 *       statement pattern is a range scan on one of them;</li>
 *   <li>{@code ns}: namespace prefixes, plus the storage version and whether the store's
 *       datatype markers are complete;</li>
 *   <li>{@code eval}: cardinality counters used for join ordering (see {@link EvalStatsMutations}),
 *       and the datatype markers (see {@link DatatypeMarkers});</li>
 *   <li>{@code graphs}: one marker per named graph that has received statements;</li>
 *   <li>{@code text}, {@code geo}: the full-text and geospatial indexes, when enabled
 *       (see {@link IndexManager}).</li>
 * </ul>
 *
 * <p>The DAO does not own the {@link Store}: whoever supplied it closes it.
 *
 * <p>A DAO writes only to a store whose storage version is at most its own ({@code VERSION}):
 * a newer store may rely on writes this code doesn't make, such as datatype markers. It can
 * still read one, and every write method throws.
 */
public class RyaStoreDAO implements RyaDAO<StoreRdfConfiguration>, RyaNamespaceManager<StoreRdfConfiguration>, AutoCloseable {
    private static final Logger logger = LoggerFactory.getLogger(RyaStoreDAO.class);

    private static final byte[] NAMESPACE_CF = utf8(INFO_NAMESPACE);
    private static final byte[] EMPTY = new byte[0];

    /** Counters summed in memory before they are written by one {@link #add(Iterator)} call. */
    private static final int MAX_PENDING_COUNTERS = 50_000;

    private final AtomicBoolean isInitialized = new AtomicBoolean();

    private Store store;
    private StoreRdfConfiguration conf = new StoreRdfConfiguration();
    private WriterOptions writerOptions;
    private Map<String, java.util.SortedSet<byte[]>> initialSplits = Map.of();
    private CellWriter writer;
    private TableWriter bwSpo;
    private TableWriter bwPo;
    private TableWriter bwOsp;
    private TableWriter bwNs;
    private StoreMetadata metadata;
    private TableWriter bwEval;
    private TableWriter bwGraphs;
    private boolean flushEachUpdate;
    private boolean maintainStats;
    /** The counters of the current {@link #add(Iterator)} call: empty between calls, kept for its capacity. */
    private EvalStatsMutations.CounterBatch counterBatch;
    private RyaTableMutationsFactory mutationsFactory;
    private TableLayoutStrategy tables;
    private RyaStoreQueryEngine queryEngine;
    private IndexManager indexes;
    private volatile TxCoordinator txCoordinator;
    private java.util.concurrent.ScheduledExecutorService txRecoveryScheduler;
    /** Whether {@link #applyTxBatch} is running and its backend stores the whole commit at once. */
    private boolean atomicCommit;
    /** Optional test-only hook invoked after buffering mutations in {@link #applyTxBatch} and before flush. */
    private volatile Runnable beforeTxFlushHook;
    /** Whether the store's datatype markers are complete: it was created by code that writes them. */
    private volatile boolean datatypeMarkers;
    /** Whether the store's value histograms match {@link ValueHistograms#DEFINITION} and are complete. */
    private volatile boolean valueHistograms;
    /** Why writes are refused (the store is newer than this code), or null. */
    private volatile String writesRefused;
    /** The last subject boundaries read, with how many were asked for and when. */
    private volatile Boundaries boundaries;

    private record Boundaries(int max, long nanos, List<byte[]> subjects) {
    }

    /** How long subject boundaries are kept: split points change rarely, and stale ones only balance worse. */
    private static final long BOUNDARIES_NANOS = java.util.concurrent.TimeUnit.MINUTES.toNanos(1);

    public RyaStoreDAO() {
    }

    public RyaStoreDAO(final Store store, final StoreRdfConfiguration conf) {
        this.store = store;
        this.conf = conf;
    }

    @Override
    public boolean isInitialized() {
        return isInitialized.get();
    }

    /** Flushes pending writes and creates an online store checkpoint if the backend supports it. */
    public boolean checkpoint(final java.nio.file.Path target) {
        if (isInitialized.get()) {
            flush();
        }
        return store != null && store.checkpoint(target);
    }

    /**
     * Flushes pending writes and triggers major compaction on every existing table belonging to
     * this store's prefix, returning the compacted table names.
     */
    public List<String> compact(final boolean wait) {
        if (!isInitialized.get() || store == null || tables == null) {
            return List.of();
        }
        flush();
        final TableAdmin admin = store.tables();
        final List<String> candidates = List.of(
                tables.getSpo(), tables.getPo(), tables.getOsp(),
                tables.getEval(), tables.getGraphs(), tables.getNs(),
                tables.getText(), tables.getTextCount(), tables.getGeo(), tables.getEntity(),
                tables.getTxLog());
        final List<String> compacted = new ArrayList<>();
        for (final String table : candidates) {
            if (table != null && admin.exists(table)) {
                admin.compact(table, wait);
                compacted.add(table);
            }
        }
        return compacted;
    }

    @Override
    public synchronized void init() {
        if (isInitialized.get()) {
            return;
        }
        checkNotNull(conf, "conf");
        checkNotNull(store, "store");
        try {
            if (writerOptions == null) {
                writerOptions = WriterOptions.DEFAULT;
            }
            tables = conf.getTableLayoutStrategy();
            mutationsFactory = new RyaTableMutationsFactory(RyaTripleContext.getInstance(conf));
            flushEachUpdate = conf.flushEachUpdate();
            maintainStats = conf.isMaintainStats();
            final TableAdmin ops = store.tables();
            final boolean storeCreated = ops.create(tables.getSpo(), TableKind.STATEMENTS, initialSplits.get(tables.getSpo()));
            ops.create(tables.getPo(), TableKind.STATEMENTS, initialSplits.get(tables.getPo()));
            ops.create(tables.getOsp(), TableKind.STATEMENTS, initialSplits.get(tables.getOsp()));
            ops.create(tables.getNs(), TableKind.METADATA);
            ops.create(tables.getGraphs(), TableKind.METADATA);
            ops.create(tables.getEval(), TableKind.COUNTERS, initialSplits.get(tables.getEval()));
            ops.ensureSettings(tables.getEval(), TableKind.COUNTERS);

            writer = store.newWriter(writerOptions);
            bwSpo = writer.table(tables.getSpo());
            bwPo = writer.table(tables.getPo());
            bwOsp = writer.table(tables.getOsp());
            bwNs = writer.table(tables.getNs());
            metadata = new StoreMetadata(store, tables.getNs(), bwNs);
            bwEval = writer.table(tables.getEval());
            bwGraphs = writer.table(tables.getGraphs());

            queryEngine = new RyaStoreQueryEngine(store, conf);
            final String version = getVersion();
            writesRefused = isNewer(version, VERSION.stringValue()) ? "This store has storage version " + version
                    + ", newer than " + VERSION.stringValue() + ", the newest this code writes: it may rely on writes"
                    + " this code doesn't make, so it is read-only here. Use a newer Tripatha to write to it." : null;
            if (version == null && storeCreated) {
                // Every statement of a store created now gets its datatype markers, value histograms
                // (when statistics are kept), and its entity postings when that index is on.
                metadata.write(StoreMetadata.Snapshot.fresh(conf.isEntityIndex()));
                writer.flush();
            }
            datatypeMarkers = metadata.hasDatatypeMarkers();
            valueHistograms = ValueHistograms.DEFINITION.equals(metadata.histogramDefinition());
            if (!datatypeMarkers) {
                logger.info("The datatype markers of the store {} are incomplete (it was created before them):"
                        + " comparison filters read their predicates' whole ranges", tables.getSpo());
            }
            indexes = new IndexManager(store, conf, writer, storeCreated, initialSplits);
            txCoordinator = new TxCoordinator(store, tables.getTxLog());
            if (conf.isTxEnabled() && store.eventualScans()) {
                throw new RyaDAOException(
                        "Transactions (tx.enabled=true) cannot be combined with eventual scan consistency "
                                + "(accumulo.scan-consistency=eventual); use immediate scan consistency");
            }
            if (conf.isTxEnabled() && writesRefused == null) {
                txCoordinator.ensureTable();
                if (conf.isTxJournal()) {
                    recoverTransactions(true);
                    final long intervalMs = conf.getTxRecoveryIntervalMs();
                    if (intervalMs > 0) {
                        txRecoveryScheduler = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
                            final Thread t = new Thread(r, "tripatha-tx-recovery");
                            t.setDaemon(true);
                            return t;
                        });
                        txRecoveryScheduler.scheduleWithFixedDelay(() -> {
                            try {
                                recoverTransactions(true);
                            } catch (final RuntimeException e) {
                                logger.warn("Background transaction journal recovery failed: {}", e.getMessage());
                            }
                        }, intervalMs, intervalMs, java.util.concurrent.TimeUnit.MILLISECONDS);
                    }
                }
            }
            if (writesRefused == null) {
                if (indexes.isActive(IndexType.ENTITY)) {
                    // Older writers would omit entity postings.
                    requireVersion(RdfCloudTripleStoreConstants.VERSION_WITH_ENTITY_INDEX);
                }
                if (conf.getIndexRebuildJob() != null && indexes.isBuilding()) {
                    // Older writers would not log deletes for the rebuild to replay.
                    requireVersion(RdfCloudTripleStoreConstants.VERSION_WITH_REBUILD_JOBS);
                }
            }
            if (conf.isPrefixRowsWithHash()) {
                logger.warn("{} uses the hashed row layout (tbl.hashprefix), which is deprecated: it doesn't spread hot keys, costs 33 "
                        + "bytes per spo and po row, and graph sizes and merge joins refuse it (ARCH.md 20.8, O9). "
                        + "It keeps working; leave it off for a new store.", tables.getSpo());
            }
            isInitialized.set(true);
        } catch (final Exception e) {
            if (writer != null) {
                // destroy() skips a DAO that never finished init, so close the writers here.
                try {
                    writer.close();
                } catch (final Exception closing) {
                    e.addSuppressed(closing);
                }
                writer = null;
            }
            throw e instanceof RyaDAOException r ? r : new RyaDAOException(e);
        }
    }

    private void requireVersion(final String minimum) {
        final String version = getVersion();
        if (version == null || isNewer(minimum, version)) {
            metadata.writeVersion(minimum);
            writer.flush();
        }
    }

    /**
     * Whether {@code stored} is a newer storage version than {@code own}, comparing the numbers
     * between dots. A version that isn't such numbers is taken as newer.
     */
    static boolean isNewer(final String stored, final String own) {
        if (stored == null) {
            return false;
        }
        final String[] a = stored.trim().split("\\.", -1);
        final String[] b = own.split("\\.", -1);
        int comparison = 0;
        try {
            // Validate every component before accepting an older version, including any suffix.
            for (int i = 0; i < Math.max(a.length, b.length); i++) {
                final long x = i < a.length ? component(a[i]) : 0;
                final long y = i < b.length ? component(b[i]) : 0;
                if (comparison == 0) {
                    comparison = Long.compare(x, y);
                }
            }
            return comparison > 0;
        } catch (final NumberFormatException e) {
            return true;
        }
    }

    private static long component(final String part) {
        if (part.isEmpty() || !Character.isDigit(part.charAt(0))) {
            throw new NumberFormatException(part);
        }
        return Long.parseLong(part);
    }

    private void checkWritable() {
        final String refused = writesRefused;
        if (refused != null) {
            throw new RyaDAOException(refused);
        }
    }

    /**
     * Subjects that divide the store's subjects into parts of similar size, sorted by their UTF-8
     * bytes: {@code spo}'s split points cut to their subjects (ARCH.md 20.4.2, O24). Merge joins read
     * their lists in the slices between them. Kept a minute.
     *
     * @param slices how many slices are wanted; one fewer boundaries are returned, at most
     * @return the boundaries, or none (one slice) when the backend reports no split points
     */
    public List<byte[]> subjectBoundaries(final int slices) {
        if (slices <= 1) {
            return List.of();
        }
        final Boundaries cached = boundaries;
        if (cached != null && cached.max() == slices && System.nanoTime() - cached.nanos() < BOUNDARIES_NANOS) {
            return cached.subjects();
        }
        final java.util.TreeSet<byte[]> subjects = new java.util.TreeSet<>(Arrays::compareUnsigned);
        for (final byte[] row : store.tables().splitRows(tables.getSpo(), slices - 1)) {
            int end = 0;
            while (end < row.length && row[end] != 0) {
                end++;
            }
            if (end > 0) {
                subjects.add(Arrays.copyOf(row, end));
            }
        }
        final List<byte[]> found = List.copyOf(subjects);
        boundaries = new Boundaries(slices, System.nanoTime(), found);
        return found;
    }

    /**
     * {@code po} split rows strictly inside {@code predicate}'s key range, spread evenly to at
     * most {@code slices - 1} boundaries, for reading a whole predicate {@code ?s <p> ?o} in
     * parallel slices (ARCH.md 20.4.6, O7b).
     */
    public List<byte[]> predicateBoundaries(final RyaIRI predicate, final int slices) {
        if (slices <= 1 || Boolean.TRUE.equals(conf.isPrefixRowsWithHash())) {
            return List.of();
        }
        final byte[] start = (predicate.getData() + RdfCloudTripleStoreConstants.DELIM).getBytes(StandardCharsets.UTF_8);
        final byte[] stop = new byte[start.length + RdfCloudTripleStoreConstants.LAST_BYTES.length];
        System.arraycopy(start, 0, stop, 0, start.length);
        System.arraycopy(RdfCloudTripleStoreConstants.LAST_BYTES, 0, stop, start.length,
                RdfCloudTripleStoreConstants.LAST_BYTES.length);
        final List<byte[]> inside = new ArrayList<>();
        for (final byte[] row : store.tables().splitRows(tables.getPo(), Integer.MAX_VALUE)) {
            if (Arrays.compareUnsigned(row, start) > 0 && Arrays.compareUnsigned(row, stop) < 0) {
                inside.add(row);
            }
        }
        return TableAdmin.spread(inside, slices - 1);
    }

    /**
     * Whether the store's datatype markers are complete, so that {@link #objectDatatypes} can be
     * trusted: the store was created by code that writes them.
     */
    public boolean hasDatatypeMarkers() {
        return datatypeMarkers;
    }

    /** Whether the store's value histograms match {@link ValueHistograms#DEFINITION} and are complete. */
    public boolean hasValueHistograms() {
        return valueHistograms;
    }

    /**
     * The datatypes of the objects of {@code predicate}, among the statements the configuration's
     * labels can see (ARCH.md 20.3.5, O14).
     *
     * @return the datatype IRIs, read from the markers; empty when they are unknown, in a store
     *         created before the markers
     */
    public Optional<Set<String>> objectDatatypes(final RyaIRI predicate, final StoreRdfConfiguration aconf) {
        if (!datatypeMarkers) {
            return Optional.empty();
        }
        final Auths auths = (aconf != null ? aconf : conf).getStoreAuths();
        return Optional.of(DatatypeMarkers.read(store, tables.getEval(), predicate.getData(), auths));
    }

    /**
     * Reads the datatypes of {@code predicate}'s objects and, when the store keeps histograms and
     * {@code aconf.isValueRangeHistograms()} is on, its value histogram (family {@code h}) in one
     * scan of {@code eval} (ARCH.md 20.3.10, O36).
     */
    public Optional<DatatypeMarkers.PredicateData> objectDatatypesAndHistogram(final RyaIRI predicate,
            final StoreRdfConfiguration aconf, final boolean needHistogram) {
        if (!datatypeMarkers) {
            return Optional.empty();
        }
        final StoreRdfConfiguration effective = aconf != null ? aconf : conf;
        final boolean includeHistogram = needHistogram && valueHistograms && effective.isValueRangeHistograms();
        return Optional.of(DatatypeMarkers.read(store, tables.getEval(), predicate.getData(),
                effective.getStoreAuths(), includeHistogram));
    }

    /**
     * Backfills value histograms (family {@code h} in {@code eval}) for an existing store by
     * scanning the {@code po} rows of predicates that have tracked numeric or {@code xsd:dateTime}
     * datatype markers, then writes the {@code valueranges.histograms} record in {@code ns}.
     */
    public synchronized void backfillValueHistograms() {
        checkWritable();
        try {
            flush();
            new HistogramBackfill(store, tables, RyaTripleContext.getInstance(conf),
                    writerOptions == null ? WriterOptions.DEFAULT : writerOptions, MAX_PENDING_COUNTERS).rebuild(bwEval);
            metadata.writeHistogramDefinition(ValueHistograms.DEFINITION);
            writer.flush();
            valueHistograms = true;
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    @Override
    public String getVersion() {
        return metadata.version();
    }

    @Override
    public void add(final RyaStatement statement) {
        add(Collections.singletonList(statement).iterator());
    }

    /**
     * Adds statements. Within one call the statistics counters are summed in memory and written
     * as one cell per counter, and each graph marker is written once, so passing many statements
     * per call is much cheaper than one call per statement.
     */
    @Override
    public synchronized void add(final Iterator<RyaStatement> statements) {
        add(statements, EvalStatsMutations.CounterPolicy.ALL);
    }

    /**
     * Adds statements like {@link #add(Iterator)}, leaving out the counters {@code policy} skips.
     *
     * <p>With {@link EvalStatsMutations.CounterPolicy#ALL} the counters are written early once
     * 50,000 are pending, so memory stays bounded. With any other policy
     * the counters of the whole call are summed before any is written, so the policy sees each
     * counter's total for the call: pass bounded batches that hold every statement of their
     * subjects (the loader passes whole blocks of entities).
     */
    public synchronized void add(final Iterator<RyaStatement> statements, final EvalStatsMutations.CounterPolicy policy) {
        checkWritable();
        final boolean writeEarly = policy == EvalStatsMutations.CounterPolicy.ALL;
        final EvalStatsMutations.CounterBatch counts = maintainStats ? counterBatch() : null;
        final ValueHistograms.Batch histograms = maintainStats ? new ValueHistograms.Batch() : null;
        final Set<GraphMarkerKey> markers = new HashSet<>();
        final Set<DatatypeMarkers.Key> datatypes = new HashSet<>();
        Exception failure = null;
        try {
            while (statements.hasNext()) {
                final RyaStatement stmt = statements.next();
                checkStorable(stmt);
                indexes.check(stmt);
                final Map<TABLE_LAYOUT, RowMutation> rows = mutationsFactory.serialize(stmt);
                // Buffered before the rows it stands for. Not a guarantee that it lands first: a
                // failed flush can leave rows without it, until they are added again.
                final RowMutation spoRow = rows.get(TABLE_LAYOUT.SPO);
                final DatatypeMarkers.Key datatype = DatatypeMarkers.Key.of(stmt, spoRow == null ? null : spoRow.row());
                if (datatypes.add(datatype)) {
                    bwEval.write(datatype.mutation());
                }
                bwSpo.write(spoRow);
                bwPo.write(rows.get(TABLE_LAYOUT.PO));
                bwOsp.write(rows.get(TABLE_LAYOUT.OSP));
                if (stmt.getContext() != null && markers.add(GraphMarkerKey.of(stmt))) {
                    bwGraphs.write(EvalStatsMutations.graphMarker(stmt));
                }
                if (counts != null) {
                    counts.add(stmt, 1);
                    histograms.add(stmt, 1);
                    if (writeEarly && counts.size() >= MAX_PENDING_COUNTERS) {
                        bwEval.write(counts.drain());
                    }
                    if (writeEarly && histograms.size() >= MAX_PENDING_COUNTERS) {
                        histograms.writeTo(bwEval);
                    }
                }
                indexes.add(stmt);
            }
            indexes.flushCounts();
        } catch (final Exception e) {
            failure = e;
        }
        // Count what was handed to the writers, even if a later statement failed. Always drained,
        // so the next call starts with an empty batch.
        if (counts != null) {
            try {
                final List<RowMutation> summed = counts.drain(policy);
                if (!summed.isEmpty()) {
                    bwEval.write(summed);
                }
                histograms.writeTo(bwEval);
            } catch (final Exception e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure == null && flushEachUpdate) {
            try {
                writer.flush();
            } catch (final Exception e) {
                failure = e;
            }
        }
        if (failure != null) {
            throw failure instanceof RyaDAOException r ? r : new RyaDAOException(failure);
        }
    }

    /**
     * Streams N-Triples or N-Quads directly through the backend's fast live streaming path when
     * supported (O56, e.g. RocksDB parallel WAL-backed {@code WriteBatch}es), returning the number
     * of ingested statements or {@code -1} if the caller should fall back to {@link #add(Iterator)}.
     */
    public long ingestLines(final java.io.InputStream input, final RyaIRI defaultGraph, final boolean forceGraph,
            final byte[] visibility, final java.util.function.Function<String, RyaStatement> fallback)
            throws java.io.IOException {
        checkWritable();
        if (!(store instanceof org.tripatha.store.bulk.FastStreamIngester fast)) {
            return -1L;
        }
        indexes.checkCurrent();
        if (indexes.isActive(IndexType.TEXT) || indexes.isActive(IndexType.GEO) || indexes.isBuilding()
                || Boolean.TRUE.equals(conf.isPrefixRowsWithHash())) {
            return -1L;
        }
        return fast.ingestLines(conf, input, defaultGraph, forceGraph, visibility, fallback);
    }

    private EvalStatsMutations.CounterBatch counterBatch() {
        if (counterBatch == null) {
            counterBatch = new EvalStatsMutations.CounterBatch();
        }
        return counterBatch;
    }

    /**
     * The graph IRI and the qualifier become column names; the byte 00 separates column names on
     * HBase, so neither may contain it, whatever the backend (statements stay portable).
     */
    private static void checkStorable(final RyaStatement stmt) {
        if (stmt.getContext() != null && stmt.getContext().getData().indexOf('\u0000') >= 0) {
            throw new RyaDAOException(new org.tripatha.api.resolver.UnsupportedValueException(
                    "A graph IRI may not contain the character U+0000: "
                            + stmt.getContext().getData().replace('\u0000', '?')));
        }
        if (stmt.getQualifer() != null && stmt.getQualifer().indexOf('\u0000') >= 0) {
            throw new RyaDAOException(new org.tripatha.api.resolver.UnsupportedValueException(
                    "A statement qualifier may not contain the character U+0000"));
        }
    }

    /**
     * Validates every statement, graph IRI, visibility expression, and index constraint in
     * {@code batch} BEFORE it is written to {@code <prefix>txlog}. Rejecting invalid data here
     * prevents poison-pill records from entering the commit journal and surfaces HTTP 400 cleanly.
     */
    public void validateTxBatch(final TxBatch batch) {
        checkWritable();
        if (batch == null || batch.isEmpty()) {
            return;
        }
        try {
            indexes.checkCurrent();
            for (final TxBatch.Entry entry : batch.entries()) {
                switch (entry) {
                    case TxBatch.Add add -> {
                        final RyaStatement stmt = add.statement();
                        checkStorable(stmt);
                        indexes.check(stmt);
                        final byte[] cv = stmt.getColumnVisibility();
                        if (cv != null && cv.length > 0) {
                            org.tripatha.store.visibility.VisibilityExpression.parse(cv);
                        }
                        mutationsFactory.serialize(stmt);
                    }
                    case TxBatch.Delete del -> mutationsFactory.serializeDelete(del.statement());
                    case TxBatch.Clear clear -> {
                        for (final RyaIRI g : clear.graphs()) {
                            if (g != null && g.getData().indexOf('\u0000') >= 0) {
                                throw new RyaDAOException(new org.tripatha.api.resolver.UnsupportedValueException(
                                        "A graph IRI may not contain the character U+0000: "
                                                + g.getData().replace('\u0000', '?')));
                            }
                        }
                    }
                }
            }
        } catch (final org.tripatha.api.resolver.UnsupportedValueException e) {
            throw e;
        } catch (final IllegalArgumentException e) {
            throw new RyaDAOException(new org.tripatha.api.resolver.UnsupportedValueException(e.getMessage()));
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    /** A graph marker cell: written once per call for each graph and visibility. */
    private record GraphMarkerKey(String graph, String visibility) {
        static GraphMarkerKey of(final RyaStatement stmt) {
            final byte[] cv = stmt.getColumnVisibility();
            return new GraphMarkerKey(stmt.getContext().getData(), cv == null ? "" : new String(cv, StandardCharsets.UTF_8));
        }
    }

    @Override
    public void delete(final RyaStatement stmt, final StoreRdfConfiguration aconf) {
        delete(Collections.singletonList(stmt).iterator(), aconf);
    }

    /**
     * Deletes every stored statement matching each pattern and visible with the conf's auths.
     */
    @Override
    public synchronized void delete(final Iterator<RyaStatement> patterns, final StoreRdfConfiguration aconf) {
        checkWritable();
        while (patterns.hasNext()) {
            deleteMatches(patterns.next(), st -> true, aconf);
        }
        flushIfNeeded();
    }

    @Override
    public synchronized void delete(final RyaStatement pattern, final Predicate<RyaStatement> filter,
            final StoreRdfConfiguration aconf) {
        checkWritable();
        deleteMatches(pattern, filter, aconf);
        flushIfNeeded();
    }

    private void deleteMatches(final RyaStatement pattern, final Predicate<RyaStatement> filter,
            final StoreRdfConfiguration aconf) {
        try {
            // Find the exact stored cells (visibility and timestamp included) before deleting.
            final List<RyaStatement> matches = new ArrayList<>();
            final StoreTrace.Reason why = StoreTrace.reason(() -> "delete: find the stored matches of "
                    + TraceText.pattern(pattern));
            try (why; CloseableIteration<RyaStatement> found = queryEngine.query(pattern, aconf)) {
                while (found.hasNext()) {
                    final RyaStatement st = found.next();
                    if (filter.test(st)) {
                        matches.add(st);
                    }
                }
            }
            indexes.checkCurrent();
            final List<Map<TABLE_LAYOUT, RowMutation>> deletes = new ArrayList<>(matches.size());
            for (final RyaStatement match : matches) {
                deletes.add(mutationsFactory.serializeDelete(match));
            }
            if (!matches.isEmpty() && indexes.isBuilding()) {
                // Recorded, and flushed, before the deletes: a rebuild that read them finds them (O5).
                indexes.logDeletes(deletes.stream().map(rows -> rows.get(TABLE_LAYOUT.SPO)).toList());
            }
            final ValueHistograms.Batch deletedHistograms = maintainStats ? new ValueHistograms.Batch() : null;
            for (int i = 0; i < matches.size(); i++) {
                final RyaStatement match = matches.get(i);
                final Map<TABLE_LAYOUT, RowMutation> rows = deletes.get(i);
                bwSpo.write(rows.get(TABLE_LAYOUT.SPO));
                bwPo.write(rows.get(TABLE_LAYOUT.PO));
                bwOsp.write(rows.get(TABLE_LAYOUT.OSP));
                if (maintainStats) {
                    bwEval.write(EvalStatsMutations.counters(match, false));
                    deletedHistograms.add(match, -1);
                }
                indexes.delete(match);
            }
            if (deletedHistograms != null) {
                deletedHistograms.writeTo(bwEval);
            }
            indexes.flushCounts();
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    /**
     * Applies a concrete transactional batch in exact arrival order and flushes all tables. Where
     * the backend can ({@link CellWriter#beginAtomic}), it becomes visible all at once.
     *
     * @param batch concrete adds, deletes, and graph clears
     * @param aconf connection configuration (auths for graph clears)
     * @param updateCounters {@code true} on normal commit; {@code false} during crash recovery
     *        replay so {@code eval} counters are never double-counted while {@code spo}/{@code po}/
     *        {@code osp}/{@code graphs}/secondary indexes converge idempotently
     */
    public synchronized void applyTxBatch(final TxBatch batch, final StoreRdfConfiguration aconf,
            final boolean updateCounters) {
        checkWritable();
        if (batch == null || batch.isEmpty()) {
            return;
        }
        final boolean trackCounters = updateCounters && maintainStats;
        final EvalStatsMutations.CounterBatch counts = trackCounters ? new EvalStatsMutations.CounterBatch() : null;
        final ValueHistograms.Batch histograms = trackCounters ? new ValueHistograms.Batch() : null;
        final Set<GraphMarkerKey> markers = new HashSet<>();
        final Set<DatatypeMarkers.Key> datatypes = new HashSet<>();
        final long batchMaxAddTs = batch.maxAddTimestamp();
        long addTimestampFloor = Long.MIN_VALUE;
        /** The highest timestamp deleted in each graph (null: the default graph) by single deletes. */
        final Map<RyaIRI, Long> deletedTimestamps = new LinkedHashMap<>();
        try {
            org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
            indexes.checkCurrent();
            atomicCommit = writer.beginAtomic(removesAfterWriting(batch));
            // A store that applies the commit as one removes the cells: no delete is left to hide later ones.
            final TableWriter deletedMarks = atomicCommit || !store.tables().exists(tables.getTxLog())
                    ? null : writer.table(tables.getTxLog());
            for (final TxBatch.Entry entry : batch.entries()) {
                org.tripatha.store.tx.TxLeaseFence.checkFast();
                switch (entry) {
                    case TxBatch.Add add -> {
                        final RyaStatement stmt = effectiveAddStatement(add.statement(), addTimestampFloor);
                        checkStorable(stmt);
                        indexes.check(stmt);
                        final Map<TABLE_LAYOUT, RowMutation> rows = mutationsFactory.serialize(stmt);
                        final RowMutation spoRow = rows.get(TABLE_LAYOUT.SPO);
                        final DatatypeMarkers.Key datatype = DatatypeMarkers.Key.of(stmt,
                                spoRow == null ? null : spoRow.row());
                        if (datatypes.add(datatype)) {
                            bwEval.write(datatype.mutation());
                        }
                        bwSpo.write(spoRow);
                        bwPo.write(rows.get(TABLE_LAYOUT.PO));
                        bwOsp.write(rows.get(TABLE_LAYOUT.OSP));
                        if (stmt.getContext() != null && markers.add(GraphMarkerKey.of(stmt))) {
                            bwGraphs.write(EvalStatsMutations.graphMarker(stmt));
                        }
                        if (counts != null) {
                            counts.add(stmt, 1);
                            histograms.add(stmt, 1);
                        }
                        indexes.add(stmt);
                    }
                    case TxBatch.Delete del -> {
                        final RyaStatement match = del.statement();
                        if (match.getTimestamp() != null) {
                            addTimestampFloor = Math.max(addTimestampFloor, match.getTimestamp() + 1L);
                            deletedTimestamps.merge(match.getContext(), match.getTimestamp(), Math::max);
                        }
                        final Map<TABLE_LAYOUT, RowMutation> rows = mutationsFactory.serializeDelete(match);
                        if (indexes.isBuilding()) {
                            indexes.logDeletes(List.of(rows.get(TABLE_LAYOUT.SPO)));
                        }
                        bwSpo.write(rows.get(TABLE_LAYOUT.SPO));
                        bwPo.write(rows.get(TABLE_LAYOUT.PO));
                        bwOsp.write(rows.get(TABLE_LAYOUT.OSP));
                        if (trackCounters) {
                            bwEval.write(EvalStatsMutations.counters(match, false));
                            histograms.add(match, -1);
                        }
                        indexes.delete(match);
                    }
                    case TxBatch.Clear clear -> {
                        if (counts != null) {
                            final List<RowMutation> drained = counts.drain();
                            if (!drained.isEmpty()) {
                                bwEval.write(drained);
                            }
                            histograms.writeTo(bwEval);
                        }
                        indexes.flushCounts();
                        org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
                        writer.flush();
                        markers.clear();
                        datatypes.clear();
                        org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
                        final long clearedMax = dropGraphReturningMaxTimestamp(
                                aconf, clear.graphs().toArray(RyaIRI[]::new));
                        if (clearedMax != Long.MIN_VALUE) {
                            if (deletedMarks != null) {
                                // At once: a replay after a crash would find nothing left to delete.
                                if (clear.graphs().isEmpty()) {
                                    deletedMarks.write(TxJournal.deletedMark(null, true, clearedMax));
                                }
                                for (final RyaIRI graph : clear.graphs()) {
                                    deletedMarks.write(TxJournal.deletedMark(graph, false, clearedMax));
                                }
                                writer.flush();
                            }
                            final long nextFloor = clearedMax + 1L;
                            if (nextFloor > addTimestampFloor) {
                                addTimestampFloor = nextFloor;
                            }
                            if (batchMaxAddTs != Long.MIN_VALUE && addTimestampFloor > batchMaxAddTs
                                    && txCoordinator != null && store.tables().exists(tables.getTxLog())) {
                                txCoordinator.journal().recordMinAddTimestamp(batch.txId(), addTimestampFloor);
                            }
                        }
                    }
                }
            }
            if (counts != null) {
                final List<RowMutation> drained = counts.drain();
                if (!drained.isEmpty()) {
                    bwEval.write(drained);
                }
                histograms.writeTo(bwEval);
            }
            indexes.flushCounts();
            if (deletedMarks != null) {
                for (final Map.Entry<RyaIRI, Long> deleted : deletedTimestamps.entrySet()) {
                    deletedMarks.write(TxJournal.deletedMark(deleted.getKey(), false, deleted.getValue()));
                }
            }
            final Runnable hook = beforeTxFlushHook;
            if (hook != null) {
                hook.run();
            }
            org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
            if (atomicCommit) {
                writer.endAtomic();
            } else {
                writer.flush();
            }
        } catch (final Throwable e) {
            writer.discard();
            indexes.discardCounts();
            if (e instanceof RyaDAOException r) {
                throw r;
            }
            if (e instanceof Error err) {
                throw err;
            }
            throw new RyaDAOException(e);
        } finally {
            atomicCommit = false;
        }
    }

    /** Whether the batch clears a graph after another write, or deletes a statement after an add. */
    private static boolean removesAfterWriting(final TxBatch batch) {
        boolean added = false;
        boolean wrote = false;
        for (final TxBatch.Entry entry : batch.entries()) {
            if ((entry instanceof TxBatch.Clear && wrote) || (entry instanceof TxBatch.Delete && added)) {
                return true;
            }
            added |= entry instanceof TxBatch.Add;
            wrote |= !(entry instanceof TxBatch.Clear);
        }
        return false;
    }

    /**
     * Returns {@code stmt} if its timestamp is already at or above {@code addTimestampFloor}, or a
     * shallow copy stamped with {@code addTimestampFloor} so Accumulo/HBase never shadow a newly
     * added cell under a same-timestamp {@code Delete} tombstone from a preceding {@code CLEAR}.
     */
    private static RyaStatement effectiveAddStatement(final RyaStatement stmt, final long addTimestampFloor) {
        if (addTimestampFloor == Long.MIN_VALUE) {
            return stmt;
        }
        final Long ts = stmt.getTimestamp();
        if (ts != null && ts >= addTimestampFloor) {
            return stmt;
        }
        return new RyaStatement(stmt.getSubject(), stmt.getPredicate(), stmt.getObject(),
                stmt.getContext(), stmt.getQualifer(), stmt.getColumnVisibility(),
                stmt.getValue(), addTimestampFloor);
    }

    /** Deletes what the spec selects: within the commit being applied if it is atomic, at once otherwise. */
    private long deleteVisible(final String table, final List<KeyRange> ranges, final ScanSpec spec,
            final boolean trackMaxTimestamp) {
        if (atomicCommit) {
            return writer.deleteVisible(table, ranges, spec);
        }
        if (trackMaxTimestamp) {
            return store.deleteVisibleReturningMaxTimestamp(table, ranges, spec, writerOptions);
        }
        store.deleteVisible(table, ranges, spec, writerOptions);
        return Long.MIN_VALUE;
    }

    /**
     * Replays a committed {@link TxBatch} idempotently during crash recovery (without re-counting
     * {@code eval} counters), restoring the transaction's recorded {@code auths}.
     */
    public void replayTxBatch(final TxBatch batch) {
        final StoreRdfConfiguration replayConf = (StoreRdfConfiguration) conf.clone();
        if (!batch.auths().isEmpty()) {
            replayConf.setAuths(batch.auths().split(","));
        }
        applyTxBatch(batch, replayConf, false);
    }

    /**
     * Replays any surviving {@code COMMITTED} journal records in {@code <prefix>txlog} oldest-first
     * under exclusive recovery locks, advancing optimistic version counters before releasing locks.
     *
     * @param onlyExpired {@code true} to recover only entries past their lease expiry (safe while
     *        other writers may be running); {@code false} to recover all pending entries
     * @return number of recovered transactions
     */
    public int recoverTransactions(final boolean onlyExpired) {
        if (!isInitialized.get() || tables == null || !store.tables().exists(tables.getTxLog())) {
            return 0;
        }
        return txCoordinator().recover(this::replayTxBatch, onlyExpired, conf.getTxLockLeaseMs());
    }

    /** Lists surviving {@code COMMITTED} journal entries in {@code <prefix>txlog}. */
    public List<org.tripatha.store.tx.TxJournal.PendingEntry> pendingTransactions(final boolean onlyExpired) {
        if (!isInitialized.get() || tables == null || !store.tables().exists(tables.getTxLog())) {
            return List.of();
        }
        return txCoordinator().journal().listPending(onlyExpired, System.currentTimeMillis());
    }

    /** Test-only hook invoked inside {@link #applyTxBatch} after writes are buffered and before flush. */
    public void setBeforeTxFlushHookForTest(final Runnable hook) {
        this.beforeTxFlushHook = hook;
    }

    /** Coordinator for Level 2 commit journal and Level 3 optimistic locks on {@code <prefix>txlog}. */
    public TxCoordinator txCoordinator() {
        TxCoordinator coord = txCoordinator;
        if (coord == null && store != null && tables != null) {
            coord = new TxCoordinator(store, tables.getTxLog());
            txCoordinator = coord;
        }
        return coord;
    }

    private void flushIfNeeded() {
        if (flushEachUpdate) {
            flush();
        }
    }

    @Override
    public synchronized void dropGraph(final StoreRdfConfiguration aconf, final RyaIRI... graphs) {
        dropGraphInternal(aconf, false, graphs);
    }

    private synchronized long dropGraphReturningMaxTimestamp(final StoreRdfConfiguration aconf,
            final RyaIRI... graphs) {
        return dropGraphInternal(aconf, true, graphs);
    }

    private long dropGraphInternal(final StoreRdfConfiguration aconf, final boolean trackMaxTimestamp,
            final RyaIRI... graphs) {
        checkWritable();
        indexes.refuseWhileRebuilding("drop graphs");
        final Auths auths = (aconf != null ? aconf : conf).getStoreAuths();
        long maxDeletedTs = Long.MIN_VALUE;
        try {
            writer.flush();
            final boolean all = graphs == null || graphs.length == 0;
            final StoreTrace.Reason why = StoreTrace.reason(() -> all ? "drop every graph" : "drop graph"
                    + (graphs.length == 1 ? " " : "s ") + Arrays.stream(graphs)
                            .map(g -> g == null ? "(default)" : "<" + g.getData() + ">").collect(Collectors.joining(", ")));
            try (why) {
                // The text and geo indexes use the graph as column family too, so the same deletes
                // clear them. The entity index files postings under their term: they are found by
                // the graph in their qualifier instead.
                final List<String> statementTables = new ArrayList<>(List.of(tables.getSpo(), tables.getPo(), tables.getOsp()));
                statementTables.addAll(indexes.activeTables());
                if (!all && indexes.isActive(IndexType.ENTITY)) {
                    statementTables.remove(tables.getEntity());
                    for (final RyaIRI graph : graphs) {
                        final ScanSpec postings = ScanSpec.builder(auths).threads(NUM_THREADS)
                                .qualifierRegex(EntityIndex.graphQualifierRegex(graph)).build();
                        maxDeletedTs = Math.max(maxDeletedTs,
                                deleteVisible(tables.getEntity(), List.of(KeyRange.all()), postings, trackMaxTimestamp));
                    }
                }
                final ScanSpec.Builder statements = ScanSpec.builder(auths).threads(NUM_THREADS);
                if (!all) {
                    for (final RyaIRI graph : graphs) {
                        statements.family(graph == null ? EMPTY : utf8(graph.getData()));
                    }
                }
                final ScanSpec statementSpec = statements.build();
                for (final String table : statementTables) {
                    org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
                    maxDeletedTs = Math.max(maxDeletedTs,
                            deleteVisible(table, List.of(KeyRange.all()), statementSpec, trackMaxTimestamp));
                }
                final List<KeyRange> markerRows = new ArrayList<>();
                if (all) {
                    markerRows.add(KeyRange.all());
                } else {
                    for (final RyaIRI graph : graphs) {
                        if (graph != null) {
                            markerRows.add(KeyRange.row(utf8(graph.getData())));
                        }
                    }
                }
                final ScanSpec plain = ScanSpec.builder(auths).threads(NUM_THREADS).build();
                if (!markerRows.isEmpty()) {
                    maxDeletedTs = Math.max(maxDeletedTs,
                            deleteVisible(tables.getGraphs(), markerRows, plain, trackMaxTimestamp));
                }
                if (all) {
                    // Everything visible is gone, so are the counters for it. Not the datatype
                    // markers: a writer adding statements meanwhile may have written its own already.
                    final ScanSpec.Builder counters = ScanSpec.builder(auths).threads(NUM_THREADS);
                    for (final String family : EvalStatsMutations.COUNTER_FAMILIES) {
                        counters.family(utf8(family));
                    }
                    counters.family(ValueHistograms.FAMILY_BYTES);
                    deleteVisible(tables.getEval(), List.of(KeyRange.all()), counters.build(), false);
                    // So are the text index's posting counts (O6). A drop of some graphs leaves them, as the counters above.
                    if (store.tables().exists(tables.getTextCount())) {
                        deleteVisible(tables.getTextCount(), List.of(KeyRange.all()), plain, false);
                    }
                }
            }
            return maxDeletedTs;
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    @Override
    public CloseableIteration<RyaIRI> getContextIDs(final StoreRdfConfiguration aconf) {
        final StoreRdfConfiguration eff = aconf != null ? aconf : conf;
        final Auths auths = eff.getStoreAuths();
        final org.tripatha.store.spi.StoreSnapshot snapshot = eff.getReadSnapshot();
        try {
            flush();
            final StoreTrace.Reason why = StoreTrace.reason(() -> "list the named graphs");
            try (why) {
                // Graph IRI -> marker cells seen for it (one per visibility label).
                final Map<String, List<Cell>> markers = new LinkedHashMap<>();
                final ScanSpec spec = ScanSpec.builder(auths).family(EvalStatsMutations.GRAPH_CF_BYTES)
                        .snapshot(snapshot).build();
                try (CellScanner scanner = store.scan(tables.getGraphs(), KeyRange.all(), spec)) {
                    while (scanner.hasNext()) {
                        final Cell c = scanner.next();
                        markers.computeIfAbsent(new String(c.row(), StandardCharsets.UTF_8), k -> new ArrayList<>()).add(c);
                    }
                }
                final List<RyaIRI> graphs = new ArrayList<>();
                final List<Cell> stale = new ArrayList<>();
                for (final Map.Entry<String, List<Cell>> graph : markers.entrySet()) {
                    if (graphHasData(graph.getKey(), auths, snapshot)) {
                        graphs.add(new RyaIRI(graph.getKey()));
                    } else if (writesRefused == null
                            && (snapshot == null || !graphHasData(graph.getKey(), auths, null))) {
                        // Nothing visible is left in this graph: forget the markers we can see.
                        stale.addAll(graph.getValue());
                    }
                }
                if (!stale.isEmpty()) {
                    deleteMarkers(stale);
                }
                return new CloseableIteratorIteration<>(graphs.iterator());
            }
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    private synchronized void deleteMarkers(final List<Cell> markers) throws Exception {
        for (final Cell key : markers) {
            bwGraphs.write(new RowMutation(key.row()).delete(key.family(), key.qualifier(), key.visibility(),
                    key.timestamp()));
        }
        writer.flush();
    }

    private boolean graphHasData(final String graph, final Auths auths, final org.tripatha.store.spi.StoreSnapshot snapshot) {
        final ScanSpec spec = ScanSpec.builder(auths).family(utf8(graph)).batchSize(1).snapshot(snapshot).build();
        try (CellScanner scanner = store.scan(tables.getSpo(), KeyRange.all(), spec)) {
            return scanner.hasNext();
        }
    }

    @Override
    public long size(final StoreRdfConfiguration aconf, final RyaIRI... contexts) {
        final StoreRdfConfiguration eff = aconf != null ? aconf : conf;
        final Auths auths = eff.getStoreAuths();
        try {
            flush();
            final ScanSpec.Builder spec = ScanSpec.builder(auths).threads(NUM_THREADS).snapshot(eff.getReadSnapshot());
            for (final RyaIRI context : contexts) {
                spec.family(context == null ? EMPTY : utf8(context.getData()));
            }
            try (StoreTrace.Reason why = StoreTrace.reason(() -> "count the statements (a full scan of spo)");
                    CellScanner scanner = store.batchScan(tables.getSpo(), List.of(KeyRange.all()), spec.build())) {
                long count = 0;
                while (scanner.hasNext()) {
                    scanner.next();
                    count++;
                }
                return count;
            }
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    @Override
    public synchronized void addNamespace(final String pfx, final String namespace) {
        checkWritable();
        try {
            bwNs.write(new RowMutation(utf8(pfx)).put(NAMESPACE_CF, EMPTY, EMPTY, utf8(namespace)));
            if (flushEachUpdate) {
                writer.flush();
            }
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    @Override
    public String getNamespace(final String pfx) {
        final ScanSpec spec = ScanSpec.builder(Auths.NONE).column(NAMESPACE_CF, EMPTY).build();
        try (StoreTrace.Reason why = StoreTrace.reason(() -> "namespace of the prefix '" + pfx + "'");
                CellScanner scanner = store.scan(tables.getNs(), KeyRange.row(utf8(pfx)), spec)) {
            return scanner.hasNext() ? new String(scanner.next().value(), StandardCharsets.UTF_8) : null;
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    @Override
    public synchronized void removeNamespace(final String pfx) {
        checkWritable();
        try {
            bwNs.write(new RowMutation(utf8(pfx)).delete(NAMESPACE_CF, EMPTY, EMPTY));
            if (flushEachUpdate) {
                writer.flush();
            }
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    @Override
    public CloseableIteration<Namespace> iterateNamespace() {
        try {
            return new NamespaceIterator(store.scan(tables.getNs(), KeyRange.all(),
                    ScanSpec.builder(Auths.NONE).family(NAMESPACE_CF).build()));
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    @Override
    public RyaNamespaceManager<StoreRdfConfiguration> getNamespaceManager() {
        return this;
    }

    /**
     * Deletes all data visible with the configuration's auths from every Tripatha table, then
     * rewrites the storage version and the datatype-marker flag as they were. Statements under
     * labels the auths don't cover stay, and so do their markers.
     */
    @Override
    public synchronized void purge(final RdfCloudTripleStoreConfiguration configuration) {
        checkWritable();
        if (isInitialized.get()) {
            indexes.refuseWhileRebuilding("purge the store");
        }
        final ScanSpec spec = ScanSpec.builder(Auths.of(configuration.getAuths())).threads(NUM_THREADS).build();
        try {
            flush();
            final StoreMetadata.Snapshot saved = isInitialized.get() ? metadata.snapshot() : null;
            for (final String table : getTables()) {
                if (store.tables().exists(table)) {
                    store.deleteVisible(table, List.of(KeyRange.all()), spec,
                            writerOptions == null ? WriterOptions.DEFAULT : writerOptions);
                }
            }
            if (saved != null) {
                metadata.write(saved);
                writer.flush();
                indexes.rewriteRecords();
            }
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    @Override
    public synchronized void dropAndDestroy() {
        destroy();
        for (final String table : getTables()) {
            try {
                store.tables().delete(table);
            } catch (final RyaDAOException e) {
                throw e;
            } catch (final Exception e) {
                throw new RyaDAOException(e);
            }
        }
    }

    @Override
    public synchronized void flush() {
        try {
            if (writer != null) {
                writer.flush();
            }
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    @Override
    public synchronized void destroy() {
        if (!isInitialized.getAndSet(false)) {
            return;
        }
        if (txRecoveryScheduler != null) {
            txRecoveryScheduler.shutdownNow();
            txRecoveryScheduler = null;
        }
        if (indexes != null) {
            indexes.close();
        }
        try {
            writer.close();
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        } finally {
            writer = null;
        }
    }

    /** Same as {@link #destroy()}. */
    @Override
    public void close() {
        destroy();
    }

    /** @return the names of every table this DAO uses (index tables included, enabled or not). */
    public List<String> getTables() {
        final TableLayoutStrategy t = tables != null ? tables : conf.getTableLayoutStrategy();
        return List.of(t.getSpo(), t.getPo(), t.getOsp(), t.getNs(), t.getEval(), t.getGraphs(), t.getText(), t.getGeo(),
                t.getEntity(), t.getTextCount(), t.getTxLog());
    }

    /** The secondary indexes, for queries. */
    public IndexCatalog getIndexCatalog() {
        final IndexManager current = indexes;
        return current == null ? IndexCatalog.NONE : current;
    }

    /** Rebuilds every enabled index from the statement tables. */
    public synchronized void rebuildIndexes() {
        checkWritable();
        indexes.refuseWhileRebuilding("rebuild the indexes in this process");
        try {
            flush();
            indexes.rebuildAll();
        } catch (final RyaDAOException e) {
            throw e;
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    public Store getStore() {
        return store;
    }

    public void setStore(final Store store) {
        this.store = store;
    }

    public WriterOptions getWriterOptions() {
        return writerOptions;
    }

    /** How writes are buffered; set it before {@link #init()}. */
    public void setWriterOptions(final WriterOptions writerOptions) {
        this.writerOptions = writerOptions;
    }

    /** Optional initial split points per table name, passed to table creation; set before {@link #init()}. */
    public void setInitialSplits(final Map<String, java.util.SortedSet<byte[]>> initialSplits) {
        this.initialSplits = initialSplits == null ? Map.of() : Map.copyOf(initialSplits);
    }

    @Override
    public synchronized StoreRdfConfiguration getConf() {
        return conf;
    }

    @Override
    public synchronized void setConf(final StoreRdfConfiguration conf) {
        this.conf = conf;
    }

    @Override
    public RyaStoreQueryEngine getQueryEngine() {
        return queryEngine;
    }

    private static byte[] utf8(final String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
