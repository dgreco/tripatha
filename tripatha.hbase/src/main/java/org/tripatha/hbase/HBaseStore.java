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
package org.tripatha.hbase;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.SortedSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.TableExistsException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TableNotFoundException;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.BufferedMutator;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Query;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.client.security.SecurityCapability;
import org.apache.hadoop.hbase.filter.ColumnPrefixFilter;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.filter.MultipleColumnPrefixFilter;
import org.apache.hadoop.hbase.filter.QualifierFilter;
import org.apache.hadoop.hbase.filter.RegexStringComparator;
import org.apache.hadoop.hbase.filter.RowFilter;
import org.apache.hadoop.hbase.io.encoding.DataBlockEncoding;
import org.apache.hadoop.hbase.regionserver.BloomType;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.security.visibility.Authorizations;
import org.apache.hadoop.hbase.security.visibility.CellVisibility;
import org.apache.hadoop.hbase.util.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Capabilities;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.StoreAccess;
import org.tripatha.store.spi.TableAdmin;
import org.tripatha.store.spi.TableKind;
import org.tripatha.store.spi.WriterOptions;
import org.tripatha.store.trace.TracedScans;

/**
 * The HBase backend (BACKENDS-STUDY.md, sections 3 and 4).
 * <ul>
 *   <li>Cells map onto HBase as {@link HBaseCodec} describes: one family, the visibility inside the
 *       qualifier and, for enforcement, in HBase's cell visibility tags.</li>
 *   <li>Reads translate Tripatha's labels into HBase's: "no labels" is sent as the reserved label
 *       {@value #NONE_LABEL} (HBase reads an empty set as "every label I hold"), "every label I
 *       hold" as no labels at all.</li>
 *   <li>A single range is a {@link Scan}, an exact row a {@link Get}; several ranges are read in
 *       parallel, one bounded scan per region ({@link HBaseBatchScan}).</li>
 *   <li>Counters are HBase increments of 8-byte longs.</li>
 * </ul>
 * When the store opens it checks that labels are enforced for its account: a superuser, or a
 * cluster without {@code hbase.security.authorization}, sees every cell whatever it asks for, so
 * Tripatha refuses to run there with labels (see {@link HBaseLabels}).
 */
public final class HBaseStore implements Store {
    private static final Logger log = LoggerFactory.getLogger(HBaseStore.class);

    /** The reserved label every reading account holds and no cell carries. */
    public static final String NONE_LABEL = "tripatha.none";

    /** The region observer that sums counter deltas (module tripatha.hbase.coprocessor). */
    public static final String COUNTER_COPROCESSOR = "org.tripatha.hbase.coprocessor.CounterObserver";

    /**
     * The endpoint that intersects the entity index's shards in the region servers (module
     * tripatha.hbase.coprocessor, ARCH.md 20.4.4, O23), attached to every index table.
     */
    public static final String INTERSECTION_ENDPOINT = "org.tripatha.hbase.coprocessor.IntersectionEndpoint";

    /**
     * The endpoint that counts ranges in the region servers (module tripatha.hbase.coprocessor,
     * ARCH.md 20.2.7, O26), attached to every statement table.
     */
    public static final String COUNT_ENDPOINT = "org.tripatha.hbase.coprocessor.RangeCountEndpoint";

    /** How counter deltas are written. */
    public enum CounterMode {
        /**
         * Plain puts, summed by {@link #COUNTER_COPROCESSOR} on the region servers: blind writes that
         * join the write batches. The coprocessor's jar must be on the region servers' classpath (or
         * given as {@link Options#coprocessorJar()}).
         */
        COPROCESSOR,
        /** HBase increments: no coprocessor, but each one locks its row, reads, and syncs the WAL alone. */
        INCREMENT
    }

    /**
     * Store settings.
     *
     * @param labelsTable the label canary table
     * @param counters how new counter tables store deltas (an existing table keeps its own way)
     * @param coprocessorJar where region servers load the coprocessor from (an hdfs: path); null when
     *        it is on their classpath
     * @param checkLabels whether opening the store checks that labels are enforced for its account;
     *        off only for label administration, which needs a superuser
     */
    public record Options(String labelsTable, CounterMode counters, String coprocessorJar, boolean checkLabels) {
        public static final Options DEFAULT = new Options(HBaseLabels.DEFAULT_TABLE, CounterMode.COPROCESSOR, null, true);

        public Options withCounters(final CounterMode mode) {
            return new Options(labelsTable, mode, coprocessorJar, checkLabels);
        }

        /** For label administration as a superuser: no check that labels are enforced. */
        public Options forAdministration() {
            return new Options(labelsTable, counters, coprocessorJar, false);
        }
    }

    /** Shared by every store: batched reads and concurrent flushes. Threads are daemons. */
    static final ExecutorService POOL = Executors.newCachedThreadPool(r -> {
        final Thread t = new Thread(r, "tripatha-hbase");
        t.setDaemon(true);
        return t;
    });

    private final Connection connection;
    private final boolean ownsConnection;
    private final String user;
    /** The connection's user; null for the process's own. */
    private final User hbaseUser;
    private final boolean labels;
    private final Options options;
    private final Capabilities capabilities;
    /** The counter mode of each counter table, as its descriptor says. */
    private final java.util.Map<String, CounterMode> counterModes = new java.util.concurrent.ConcurrentHashMap<>();
    /** The tables created or checked as counter tables. */
    private final java.util.Set<String> counterTables = java.util.concurrent.ConcurrentHashMap.newKeySet();
    /**
     * The cells that a compare-and-set of this store deleted, with the timestamp of the delete: the
     * latest {@value #MAX_CAS_DELETES}. Transactions delete only cells of rows that are never used again.
     */
    private final java.util.Map<java.nio.ByteBuffer, Long> casDeletes = java.util.Collections.synchronizedMap(
            new java.util.LinkedHashMap<>() {
                private static final long serialVersionUID = 1L;

                @Override
                protected boolean removeEldestEntry(final java.util.Map.Entry<java.nio.ByteBuffer, Long> eldest) {
                    return size() > MAX_CAS_DELETES;
                }
            });
    private static final int MAX_CAS_DELETES = 10_000;
    private final TableAdmin tables = new Admin_();
    private final StoreAccess access = new Access();

    private HBaseStore(final Connection connection, final boolean ownsConnection, final User user, final Options options) {
        this.connection = connection;
        this.ownsConnection = ownsConnection;
        this.options = options;
        this.hbaseUser = user;
        try {
            this.user = (user != null ? user : UserProvider.instantiate(connection.getConfiguration()).getCurrent()).getShortName();
            try (Admin admin = connection.getAdmin()) {
                this.labels = admin.getSecurityCapabilities().contains(SecurityCapability.CELL_VISIBILITY);
            }
        } catch (final IOException e) {
            throw new RyaDAOException(e);
        }
        // A lookup costs about 20 cells read in sequence (ARCH.md 20.4.1, O22). Measured on an 8-region-server
        // cluster (Phase 8.18): lookupThreads=4 with prefetchAhead=true cut multi-window queries by 33% and
        // raised 8-client HTTP throughput by +34% (-39% p99) alongside adaptive-lookups.
        this.capabilities = new Capabilities(labels, options.counters() == CounterMode.COPROCESSOR, true, true,
                HBaseCodec.MAX_ROW_BYTES, 20, 4);
        if (labels) {
            if (options.checkLabels()) {
                HBaseLabels.probe(this, options.labelsTable());
            }
        } else {
            log.warn("HBase doesn't enforce cell visibility (VisibilityController with hbase.security.authorization=true): "
                    + "Tripatha will refuse to write labelled statements");
        }
    }

    /**
     * A store on a connection the caller owns (and closes), checked with the canaries of
     * {@link HBaseLabels#DEFAULT_TABLE}.
     *
     * @param user the connection's user; null for the current user
     */
    public static HBaseStore wrap(final Connection connection, final User user) {
        return new HBaseStore(connection, false, user, Options.DEFAULT);
    }

    /** A store on a connection the caller owns, with these settings. */
    public static HBaseStore wrap(final Connection connection, final User user, final Options options) {
        return new HBaseStore(connection, false, user, options);
    }

    /**
     * The bulk build's import (ARCH.md 20.6.4, O10), from {@code tripatha.hbase.bulk} when it is on
     * the classpath: it needs hbase-server, which this module leaves out.
     */
    @Override
    public java.util.Optional<org.tripatha.store.spi.BulkImport> bulk() {
        return java.util.ServiceLoader.load(HBaseBulkImportProvider.class).findFirst().map(p -> p.create(this));
    }

    /** The connection's user, null for the process's own: work done for this store outside its connection runs as it. */
    User hbaseUser() {
        return hbaseUser;
    }

    /** The label canary table. */
    String labelsTable() {
        return options.labelsTable();
    }

    /** A store that closes its connection when it is closed. */
    public static HBaseStore owning(final Connection connection, final User user, final Options options) {
        return new HBaseStore(connection, true, user, options);
    }

    /**
     * How a counter table stores deltas: what its descriptor says (a coprocessor table must get
     * puts, an increment table increments), else the configured mode when the account may not read
     * descriptors.
     */
    public CounterMode counterMode(final String table) {
        return counterModes.computeIfAbsent(table, t -> {
            try (Admin admin = connection.getAdmin()) {
                return admin.getDescriptor(name(t)).hasCoprocessor(COUNTER_COPROCESSOR) ? CounterMode.COPROCESSOR
                        : CounterMode.INCREMENT;
            } catch (final IOException e) {
                log.debug("Can't read the descriptor of {} ({}); assuming {} counters", t, e.toString(), options.counters());
                return options.counters();
            }
        });
    }

    /** The connection, for HBase-only code. */
    public Connection connection() {
        return connection;
    }

    /** Whether the cluster enforces cell visibility for this store. */
    public boolean enforcesLabels() {
        return labels;
    }

    @Override
    public String backend() {
        return HBaseStoreProvider.ID;
    }

    @Override
    public Capabilities capabilities() {
        return capabilities;
    }

    @Override
    public TableAdmin tables() {
        return tables;
    }

    @Override
    public StoreAccess access() {
        return access;
    }

    @Override
    public CellWriter newWriter(final WriterOptions options) {
        return new HBaseCellWriter(this, options);
    }

    @Override
    public CellScanner scan(final String table, final KeyRange range, final ScanSpec spec) {
        checkSpec(spec);
        if (HBaseCodec.beyondRowLimit(range)) {
            return EMPTY;
        }
        final boolean get = range.kind() == KeyRange.Kind.ROW || range.kind() == KeyRange.Kind.CELL;
        return TracedScans.open(get ? "Get" : "Scan", table, List.of(range), spec, describe(spec),
                () -> get ? get(table, range, spec) : scanner(table, range, spec));
    }

    @Override
    public CellScanner batchScan(final String table, final Collection<KeyRange> given, final ScanSpec spec) {
        checkSpec(spec);
        final List<KeyRange> ranges = storable(given);
        if (ranges.isEmpty()) {
            return EMPTY;
        }
        return TracedScans.open("BatchScan", table, ranges, spec, describe(spec),
                () -> new HBaseBatchScan(this, table, ranges, spec));
    }

    /** Whether each table's regions serve the intersection endpoint, asked once. */
    private final java.util.Map<String, Boolean> intersecting = new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Whether this table's region servers intersect: its regions answer the endpoint's call. Asked
     * once per table, by calling it, so an account that can't read descriptors gets the same answer,
     * and so does an endpoint loaded on every region ({@code hbase.coprocessor.region.classes}).
     */
    @Override
    public boolean canIntersect(final String table) {
        final Boolean known = intersecting.get(table);
        if (known != null) {
            return known;
        }
        if (!tables().exists(table)) {
            return false; // asked again once it exists
        }
        return intersecting.computeIfAbsent(table, this::answersIntersections);
    }

    private boolean answersIntersections(final String table) {
        final org.tripatha.hbase.coprocessor.protobuf.IntersectionProtos.IntersectRequest probe =
                org.tripatha.hbase.coprocessor.protobuf.IntersectionProtos.IntersectRequest.newBuilder()
                        .setRow(org.apache.hbase.thirdparty.com.google.protobuf.ByteString.copyFrom(HBaseCodec.row(new byte[0]))).build();
        try {
            connection.toAsyncConnection().getTable(name(table))
                    .<org.tripatha.hbase.coprocessor.protobuf.IntersectionProtos.EntityIntersection.Stub,
                            org.tripatha.hbase.coprocessor.protobuf.IntersectionProtos.IntersectResponse>coprocessorService(
                            org.tripatha.hbase.coprocessor.protobuf.IntersectionProtos.EntityIntersection::newStub,
                            (stub, controller, done) -> stub.intersect(controller, probe, done), HBaseCodec.row(new byte[0]))
                    .get(5, TimeUnit.MINUTES);
            return true;
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RyaDAOException(e);
        } catch (final java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            log.info("The region servers of {} don't intersect ({}): stars are intersected on the client. Put the "
                    + "tripatha.hbase.coprocessor jar on every region server, and attach {} to the table: alter '{}', "
                    + "METHOD => 'table_att', 'coprocessor' => '|{}|1073741823|'", table, String.valueOf(e.getCause()),
                    INTERSECTION_ENDPOINT, table, INTERSECTION_ENDPOINT);
            return false;
        }
    }

    /** Whether each table's regions answer the count endpoint, asked once. */
    private final java.util.Map<String, Boolean> rangeCounting = new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * In the region servers, when this table's regions answer the count endpoint: asked once per
     * table by calling it, so an older jar (whose regions intersect but don't count) answers no.
     */
    @Override
    public boolean countsWithoutReading(final String table) {
        final Boolean known = rangeCounting.get(table);
        if (known != null) {
            return known;
        }
        if (!tables().exists(table)) {
            return false; // asked again once it exists
        }
        return rangeCounting.computeIfAbsent(table, this::answersCounts);
    }

    private boolean answersCounts(final String table) {
        final org.tripatha.hbase.coprocessor.protobuf.IntersectionProtos.CountRequest probe =
                org.tripatha.hbase.coprocessor.protobuf.IntersectionProtos.CountRequest.getDefaultInstance();
        try {
            connection.toAsyncConnection().getTable(name(table))
                    .<org.tripatha.hbase.coprocessor.protobuf.IntersectionProtos.RangeCount.Stub,
                            org.tripatha.hbase.coprocessor.protobuf.IntersectionProtos.CountResponse>coprocessorService(
                            org.tripatha.hbase.coprocessor.protobuf.IntersectionProtos.RangeCount::newStub,
                            (stub, controller, done) -> stub.count(controller, probe, done), HBaseCodec.row(new byte[0]))
                    .get(5, TimeUnit.MINUTES);
            return true;
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RyaDAOException(e);
        } catch (final java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            log.info("The region servers of {} don't count ({}): lookups are counted on the client. Put the "
                    + "tripatha.hbase.coprocessor jar on every region server, and attach {} to the table: alter '{}', "
                    + "METHOD => 'table_att', 'coprocessor' => '|{}|1073741823|'", table, String.valueOf(e.getCause()),
                    COUNT_ENDPOINT, table, COUNT_ENDPOINT);
            return false;
        }
    }

    /**
     * Each range counted by the region holding it, the regions at once ({@link HBaseRangeCount}).
     * A spec with row or qualifier filters, or a table whose regions don't count, is counted by
     * scanning (the default).
     */
    @Override
    public long[] countRanges(final String table, final List<KeyRange> ranges, final ScanSpec spec) {
        checkSpec(spec);
        if (ranges.isEmpty() || !HBaseRangeCount.handles(spec) || !countsWithoutReading(table)) {
            return Store.super.countRanges(table, ranges, spec);
        }
        final java.util.function.LongConsumer done = TracedScans.counting("Count", table, ranges, spec, describe(spec));
        final long[] counts = new HBaseRangeCount(connection.toAsyncConnection(), name(table), connection.getConfiguration(), spec,
                authorizations(spec.auths())).count(ranges);
        done.accept(counts.length);
        return counts;
    }

    /** Each shard row asked of its region's endpoint, page after page ({@link HBaseIntersection}). */
    @Override
    public CellScanner intersect(final String table, final List<byte[]> rows, final List<byte[]> families, final ScanSpec spec) {
        return intersecting(table, rows, families, spec, false);
    }

    /** The same calls, the endpoint counting each page: a count per page comes back. */
    @Override
    public org.tripatha.store.spi.IntersectionCount countIntersection(final String table, final List<byte[]> rows,
            final List<byte[]> families, final ScanSpec spec) {
        org.tripatha.store.spi.IntersectionCount total = org.tripatha.store.spi.IntersectionCount.NONE;
        try (CellScanner cells = intersecting(table, rows, families, spec, true)) {
            while (cells.hasNext()) {
                final String[] parts = new String(cells.next().value(), java.nio.charset.StandardCharsets.US_ASCII).split(",");
                total = total.plus(new org.tripatha.store.spi.IntersectionCount(Long.parseLong(parts[0]), Long.parseLong(parts[1])));
            }
        }
        return total;
    }

    private CellScanner intersecting(final String table, final List<byte[]> rows, final List<byte[]> families, final ScanSpec spec,
            final boolean count) {
        checkSpec(spec);
        final List<KeyRange> ranges = new ArrayList<>(rows.size());
        for (final byte[] row : rows) {
            ranges.add(KeyRange.row(row));
        }
        final List<String> filters = new ArrayList<>(describe(spec));
        filters.add(0, "IntersectionEndpoint" + (count ? " count" : "") + " terms=" + families.size());
        return TracedScans.open("Intersect", table, ranges, spec, filters,
                () -> new HBaseIntersection(connection.toAsyncConnection().getTable(name(table)), connection.getConfiguration(), rows,
                        families, authorizations(spec.auths()), spec, count));
    }

    @Override
    public void deleteVisible(final String table, final Collection<KeyRange> given, final ScanSpec spec,
            final WriterOptions options) {
        deleteVisibleReturningMaxTimestamp(table, given, spec, options);
    }

    @Override
    public long deleteVisibleReturningMaxTimestamp(final String table, final Collection<KeyRange> given,
            final ScanSpec spec, final WriterOptions options) {
        checkSpec(spec);
        final List<KeyRange> ranges = storable(given);
        if (ranges.isEmpty()) {
            return Long.MIN_VALUE;
        }
        // An increment is stamped max(now, previous + 1), so a busy counter's timestamp runs ahead of
        // the clock, and a delete there would hide the next increments until the clock catches up.
        // Increment counters are set back to zero instead.
        final boolean zero = counterTables.contains(table) && counterMode(table) == CounterMode.INCREMENT;
        final Runnable done = TracedScans.started(zero ? "BatchZeroer" : "BatchDeleter", table, ranges, spec, describe(spec));
        long maxDeletedTs = Long.MIN_VALUE;
        try (CellScanner cells = new HBaseBatchScan(this, table, ranges, spec);
                BufferedMutator mutator = connection.getBufferedMutator(HBaseCellWriter.params(name(table), options))) {
            final List<org.apache.hadoop.hbase.client.Mutation> batch = new ArrayList<>();
            while (cells.hasNext()) {
                final Cell c = cells.next();
                final byte[] qualifier = HBaseCodec.qualifier(c.family(), c.qualifier(), c.visibility());
                final org.apache.hadoop.hbase.client.Mutation d;
                if (zero) {
                    final long value = counterValue(c.value());
                    if (value == 0) {
                        continue;
                    }
                    d = new org.apache.hadoop.hbase.client.Increment(HBaseCodec.row(c.row()))
                            .addColumn(HBaseCodec.FAMILY, qualifier, -value);
                } else {
                    final long ts = c.timestamp();
                    if (ts > maxDeletedTs) {
                        maxDeletedTs = ts;
                    }
                    d = new Delete(HBaseCodec.row(c.row())).addColumns(HBaseCodec.FAMILY, qualifier, ts);
                }
                final CellVisibility v = HBaseCodec.visibility(c.visibility());
                if (v != null) {
                    d.setCellVisibility(v);
                }
                batch.add(d);
                if (batch.size() >= 1000) {
                    org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
                    mutator.mutate(batch);
                    batch.clear();
                }
            }
            if (!batch.isEmpty()) {
                org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
                mutator.mutate(batch);
            }
            mutator.flush();
            return maxDeletedTs;
        } catch (final IOException e) {
            throw new RyaDAOException(e);
        } finally {
            done.run();
        }
    }

    @Override
    public boolean compareAndSet(final String table, final byte[] row, final byte[] family, final byte[] qualifier,
            final byte[] expectedValue, final byte[] newValue) {
        final byte[] hRow = HBaseCodec.row(row);
        final byte[] hQual = HBaseCodec.qualifier(family, qualifier, new byte[0]);
        final org.apache.hadoop.hbase.client.CheckAndMutate.Builder builder =
                org.apache.hadoop.hbase.client.CheckAndMutate.newBuilder(hRow);
        if (expectedValue == null) {
            builder.ifNotExists(HBaseCodec.FAMILY, hQual);
        } else {
            builder.ifEquals(HBaseCodec.FAMILY, hQual, expectedValue);
        }
        try (Table t = connection.getTable(name(table))) {
            final org.apache.hadoop.hbase.client.CheckAndMutate cas;
            if (newValue == null) {
                // At the cell's own timestamp: this server's clock may be behind the one that wrote
                // it, and a delete stamped lower would leave it, one stamped higher hide later writes.
                final org.apache.hadoop.hbase.client.Result stored =
                        t.get(new org.apache.hadoop.hbase.client.Get(hRow).addColumn(HBaseCodec.FAMILY, hQual));
                if (stored.isEmpty()) {
                    return expectedValue == null;
                }
                final long ts = stored.rawCells()[0].getTimestamp();
                casDeletes.put(casKey(table, hRow, hQual), ts);
                cas = builder.build(new Delete(hRow).addColumns(HBaseCodec.FAMILY, hQual, ts));
            } else if (expectedValue == null && casDeletes.get(casKey(table, hRow, hQual)) instanceof Long deleted) {
                // Above the delete, which hides a put in the same millisecond, or from a slower clock.
                cas = builder.build(new org.apache.hadoop.hbase.client.Put(hRow).addColumn(HBaseCodec.FAMILY, hQual,
                        Math.max(System.currentTimeMillis(), deleted + 1L), newValue));
            } else {
                // No timestamp: the region server gives it one that isn't below the cell it replaces.
                // One from this server's clock could be, and the old value would then stay visible.
                // That goes for an insert too: HBase takes an empty value for none, so it can replace
                // one, and a lock or journal slot freed while this call was under way holds one that
                // is newer than any timestamp chosen here.
                cas = builder.build(new org.apache.hadoop.hbase.client.Put(hRow)
                        .addColumn(HBaseCodec.FAMILY, hQual, newValue));
            }
            return t.checkAndMutate(cas).isSuccess();
        } catch (final IOException e) {
            throw new RyaDAOException(e);
        }
    }

    private static java.nio.ByteBuffer casKey(final String table, final byte[] row, final byte[] qualifier) {
        final byte[] name = table.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        return java.nio.ByteBuffer.allocate(2 * Integer.BYTES + name.length + row.length + qualifier.length)
                .putInt(name.length).put(name).putInt(row.length).put(row).put(qualifier).flip();
    }

    @Override
    public long counterValue(final byte[] value) {
        if (value.length != Bytes.SIZEOF_LONG) {
            throw new RyaDAOException("Not an HBase counter value: " + value.length + " bytes");
        }
        return Bytes.toLong(value);
    }

    @Override
    public void close() {
        if (ownsConnection) {
            try {
                connection.close();
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }
    }

    // ------------------------------------------------------------------ reads

    TableName name(final String table) {
        return TableName.valueOf(table);
    }

    Table table(final String table) {
        try {
            return connection.getTable(name(table));
        } catch (final IOException e) {
            throw new RyaDAOException(e);
        }
    }

    /** The ranges that may hold stored rows. */
    private static List<KeyRange> storable(final Collection<KeyRange> ranges) {
        final List<KeyRange> out = new ArrayList<>(ranges.size());
        for (final KeyRange r : ranges) {
            if (!HBaseCodec.beyondRowLimit(r)) {
                out.add(r);
            }
        }
        return out;
    }

    private static void checkSpec(final ScanSpec spec) {
        if (!spec.iterators().isEmpty()) {
            throw new UnsupportedOperationException("HBase has no Accumulo scan iterators: " + spec.iterators());
        }
    }

    private CellScanner get(final String table, final KeyRange range, final ScanSpec spec) {
        final Get get = get(range, spec);
        try (Table t = table(table)) {
            return cells(t.get(get));
        } catch (final IOException e) {
            throw new RyaDAOException(e);
        }
    }

    /** The {@link Get} of an exact row (or cell) range. */
    Get get(final KeyRange range, final ScanSpec spec) {
        final Get get = new Get(HBaseCodec.row(range.start())).addFamily(HBaseCodec.FAMILY);
        configure(get, spec, range.kind() == KeyRange.Kind.CELL
                ? new ColumnPrefixFilter(HBaseCodec.columnPrefix(range.family(), range.qualifier())) : null);
        try {
            get.setTimeRange(minTs(spec), maxTs(spec));
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
        return get;
    }

    private CellScanner scanner(final String table, final KeyRange range, final ScanSpec spec) {
        final Scan scan = new Scan().addFamily(HBaseCodec.FAMILY);
        bounds(scan, range.start(), range.startInclusive(), range.end(), range.endInclusive());
        configure(scan, spec, null);
        try {
            scan.setTimeRange(minTs(spec), maxTs(spec));
        } catch (final IOException e) {
            throw new RyaDAOException(e);
        }
        if (spec.batchSize() != null) {
            scan.setCaching(spec.batchSize());
            if (spec.batchSize() <= 1) {
                scan.setReadType(Scan.ReadType.PREAD);
            }
        }
        final Table t = table(table);
        try {
            return new Scanned(t, t.getScanner(scan));
        } catch (final IOException | RuntimeException e) {
            try {
                t.close();
            } catch (final IOException closing) {
                e.addSuppressed(closing);
            }
            throw e instanceof IOException io ? new RyaDAOException(io) : (RuntimeException) e;
        }
    }

    /** Start and stop rows of a scan; null is unbounded. */
    static void bounds(final Scan scan, final byte[] start, final boolean startInclusive, final byte[] end,
            final boolean endInclusive) {
        if (start != null) {
            scan.withStartRow(HBaseCodec.bound(start), startInclusive);
        }
        if (end != null) {
            scan.withStopRow(HBaseCodec.bound(end), endInclusive);
        }
    }

    static long minTs(final ScanSpec spec) {
        return spec.minTimestamp() == null ? 0 : Math.max(0, spec.minTimestamp());
    }

    static long maxTs(final ScanSpec spec) {
        final Long max = spec.maxTimestamp();
        return max == null || max >= Long.MAX_VALUE - 1 ? Long.MAX_VALUE : max + 1;
    }

    /** Labels and server-side filters of a read, plus an extra filter (a cell range's column). */
    void configure(final Query query, final ScanSpec spec, final Filter extra) {
        final Authorizations auths = authorizations(spec.auths());
        if (auths != null) {
            query.setAuthorizations(auths);
        }
        final List<Filter> filters = filters(spec);
        if (extra != null) {
            filters.add(0, extra);
        }
        if (filters.size() == 1) {
            query.setFilter(filters.get(0));
        } else if (!filters.isEmpty()) {
            query.setFilter(new FilterList(FilterList.Operator.MUST_PASS_ALL, filters));
        }
    }

    /** Tripatha's labels as HBase's: none becomes the reserved label, "all held" no labels. */
    Authorizations authorizations(final Auths auths) {
        if (!labels || auths.isAllHeld()) {
            return null;
        }
        return auths.isNone() ? new Authorizations(NONE_LABEL) : new Authorizations(auths.labels());
    }

    /** The column restrictions and regex filters of a spec. */
    static List<Filter> filters(final ScanSpec spec) {
        final List<Filter> filters = new ArrayList<>();
        final List<byte[]> prefixes = new ArrayList<>();
        for (final ScanSpec.Column c : spec.columns()) {
            prefixes.add(HBaseCodec.columnPrefix(c.family(), c.qualifier()));
        }
        for (final byte[] f : spec.families()) {
            prefixes.add(HBaseCodec.familyPrefix(f));
        }
        if (prefixes.size() == 1) {
            filters.add(new ColumnPrefixFilter(prefixes.get(0)));
        } else if (!prefixes.isEmpty()) {
            filters.add(new MultipleColumnPrefixFilter(prefixes.toArray(new byte[0][])));
        }
        if (spec.qualifierRegex() != null) {
            // The qualifier is family 00 qualifier 00 visibility; match the middle part as a whole.
            filters.add(new QualifierFilter(CompareOperator.EQUAL,
                    new RegexStringComparator("\\A[^\\x00]*\\x00(?:" + spec.qualifierRegex() + ")\\x00[^\\x00]*\\z", 0)));
        }
        if (spec.rowFilterRegex() != null) {
            filters.add(new RowFilter(CompareOperator.EQUAL, new RegexStringComparator("\\A(?:" + spec.rowFilterRegex() + ")\\z", 0)));
        }
        return filters;
    }

    /** The server-side filters of a spec, readable, for traces. */
    private static List<String> describe(final ScanSpec spec) {
        final List<String> out = new ArrayList<>();
        if (spec.qualifierRegex() != null) {
            out.add("QualifierFilter regex=" + spec.qualifierRegex());
        }
        if (spec.minTimestamp() != null || spec.maxTimestamp() != null) {
            out.add("TimeRange [" + (spec.minTimestamp() == null ? "-∞" : spec.minTimestamp()) + ", "
                    + (spec.maxTimestamp() == null ? "+∞" : spec.maxTimestamp()) + "]");
        }
        if (spec.rowFilterRegex() != null) {
            out.add("RowFilter regex=" + spec.rowFilterRegex());
        }
        return out;
    }

    static CellScanner cells(final Result result) {
        final org.apache.hadoop.hbase.Cell[] raw = result.rawCells();
        return new CellScanner() {
            private int i;

            @Override
            public boolean hasNext() {
                return raw != null && i < raw.length;
            }

            @Override
            public Cell next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return HBaseCodec.decode(raw[i++]);
            }

            @Override
            public void close() {
            }
        };
    }

    static final CellScanner EMPTY = cells(Result.EMPTY_RESULT);

    /** The cells of a {@link ResultScanner}, read lazily. */
    private static final class Scanned implements CellScanner {
        private final Table table;
        private final ResultScanner scanner;
        private org.apache.hadoop.hbase.Cell[] row;
        private int i;
        private boolean done;

        Scanned(final Table table, final ResultScanner scanner) {
            this.table = table;
            this.scanner = scanner;
        }

        @Override
        public boolean hasNext() {
            while (!done && (row == null || i >= row.length)) {
                final Result r;
                try {
                    r = scanner.next();
                } catch (final IOException e) {
                    throw new RyaDAOException(e);
                }
                if (r == null) {
                    done = true;
                    return false;
                }
                row = r.rawCells();
                i = 0;
            }
            return !done;
        }

        @Override
        public Cell next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return HBaseCodec.decode(row[i++]);
        }

        @Override
        public void close() {
            scanner.close();
            try {
                table.close();
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }
    }

    /** How many times a failed region lookup is tried in all, and the pause before the second try. */
    static final int REGION_LOOKUP_TRIES = 5;
    static final long REGION_LOOKUP_PAUSE_MS = 200;

    /**
     * Region boundaries of a table, for batched reads. The lookup scans {@code hbase:meta}, and right
     * after a region server dies that scan can fail at once, with an error the client doesn't retry
     * (a {@code LeaseException}, which it also logs as a NullPointerException "locs is null"): it is
     * tried again here, so the request waits for the lookup rather than being refused.
     */
    List<HRegionLocation> regions(final String table) {
        final TableName name = name(table);
        return retrying(() -> {
            try (var locator = connection.getRegionLocator(name)) {
                return locator.getAllRegionLocations();
            }
        }, REGION_LOOKUP_TRIES, REGION_LOOKUP_PAUSE_MS);
    }

    /** A call that may fail with an {@link IOException}. */
    @FunctionalInterface
    interface IoCall<T> {
        T call() throws IOException;
    }

    /**
     * The call's result, calling it up to {@code tries} times: after a failure it waits
     * {@code pauseMs}, twice as long each time. A missing table is not tried again, and an
     * interrupted thread stops waiting; the last failure is thrown as a {@link RyaDAOException}.
     */
    static <T> T retrying(final IoCall<T> call, final int tries, final long pauseMs) {
        long pause = pauseMs;
        for (int attempt = 1;; attempt++) {
            try {
                return call.call();
            } catch (final org.apache.hadoop.hbase.TableNotFoundException e) {
                throw new RyaDAOException(e);
            } catch (final IOException e) {
                if (attempt >= tries) {
                    throw new RyaDAOException(e);
                }
                log.warn("Region lookup failed (try {} of {}), trying again in {} ms: {}", attempt, tries, pause,
                        e.toString().lines().findFirst().orElse(""));
                try {
                    Thread.sleep(pause);
                } catch (final InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RyaDAOException(e);
                }
                pause *= 2;
            }
        }
    }

    // ------------------------------------------------------------------ tables

    private final class Admin_ implements TableAdmin {
        @Override
        public boolean exists(final String table) {
            try (Admin admin = connection.getAdmin()) {
                return admin.tableExists(name(table));
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        @Override
        public boolean create(final String table, final TableKind kind) {
            return create(table, kind, null);
        }

        @Override
        public boolean create(final String table, final TableKind kind, final SortedSet<byte[]> splits) {
            if (kind == TableKind.COUNTERS) {
                counterTables.add(table);
            }
            try (Admin admin = connection.getAdmin()) {
                if (admin.tableExists(name(table))) {
                    return false;
                }
                final byte[][] splitKeys = encodeSplitKeys(splits);
                log.debug("Creating HBase table {} ({}, {} initial splits)", table, kind,
                        splitKeys == null ? 0 : splitKeys.length);
                final boolean summed = kind == TableKind.COUNTERS && options.counters() == CounterMode.COPROCESSOR;
                final TableDescriptorBuilder descriptor = TableDescriptorBuilder.newBuilder(name(table))
                        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(HBaseCodec.FAMILY)
                                // Coprocessor counters keep every delta until a flush or major compaction adds them up.
                                .setMaxVersions(summed ? Integer.MAX_VALUE : 1)
                                .setBloomFilterType(BloomType.ROW)
                                .setDataBlockEncoding(DataBlockEncoding.FAST_DIFF)
                                .build());
                if (summed) {
                    descriptor.setCoprocessor(coprocessor(COUNTER_COPROCESSOR));
                }
                // The endpoints of Tripatha's jar: stars intersected on index tables, lookups counted on statement tables.
                final String endpoint = kind == TableKind.INDEX ? INTERSECTION_ENDPOINT
                        : kind == TableKind.STATEMENTS ? COUNT_ENDPOINT : null;
                if (endpoint != null) {
                    descriptor.setCoprocessor(coprocessor(endpoint));
                }
                try {
                    try {
                        createTable(admin, descriptor.build(), splitKeys);
                    } catch (final org.apache.hadoop.hbase.DoNotRetryIOException e) {
                        if (endpoint == null || !String.valueOf(e.getMessage()).contains(endpoint)) {
                            throw e;
                        }
                        // A cluster without Tripatha's jar (increment counters): the table works without it.
                        log.info("HBase can't load {} on {} ({}): the client will do its work. Put the "
                                + "tripatha.hbase.coprocessor jar on the region servers to do it there.", endpoint, table,
                                e.getMessage());
                        descriptor.removeCoprocessor(endpoint);
                        createTable(admin, descriptor.build(), splitKeys);
                    }
                } catch (final org.apache.hadoop.hbase.DoNotRetryIOException e) {
                    if (summed && String.valueOf(e.getMessage()).contains(COUNTER_COPROCESSOR)) {
                        throw new RyaDAOException("HBase can't load Tripatha's counter coprocessor " + COUNTER_COPROCESSOR
                                + ": put the tripatha.hbase.coprocessor jar on the region servers' classpath, give its hdfs path "
                                + "(hbase.counters.jar), or use increment counters (hbase.counters=increment)", e);
                    }
                    throw e;
                }
                if (kind == TableKind.COUNTERS) {
                    counterModes.put(table, summed ? CounterMode.COPROCESSOR : CounterMode.INCREMENT);
                    counterTables.add(table);
                }
                return true;
            } catch (final TableExistsException e) {
                return false;
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        private void createTable(final Admin admin, final org.apache.hadoop.hbase.client.TableDescriptor desc,
                final byte[][] splitKeys) throws IOException {
            if (splitKeys == null || splitKeys.length == 0) {
                admin.createTable(desc);
            } else {
                admin.createTable(desc, splitKeys);
            }
        }

        /** A coprocessor of Tripatha's jar: from the region servers' classpath, or the configured path. */
        private org.apache.hadoop.hbase.client.CoprocessorDescriptor coprocessor(final String className) {
            final var cp = org.apache.hadoop.hbase.client.CoprocessorDescriptorBuilder.newBuilder(className);
            if (options.coprocessorJar() != null) {
                cp.setJarPath(options.coprocessorJar());
            }
            return cp.build();
        }

        @Override
        public void ensureSettings(final String table, final TableKind kind) {
            if (kind == TableKind.COUNTERS) {
                counterTables.add(table);
                final CounterMode mode = counterMode(table);
                if (mode != options.counters()) {
                    log.info("Counter table {} uses {} counters (configured: {}); writing it that way", table, mode,
                            options.counters());
                }
            }
        }

        @Override
        public void delete(final String table) {
            try (Admin admin = connection.getAdmin()) {
                final TableName name = name(table);
                if (!admin.tableExists(name)) {
                    return;
                }
                if (admin.isTableEnabled(name)) {
                    admin.disableTable(name);
                }
                admin.deleteTable(name);
            } catch (final TableNotFoundException e) {
                log.debug("Table {} already gone", table);
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        @Override
        public void deleteRows(final String table) {
            try (Admin admin = connection.getAdmin()) {
                final TableName name = name(table);
                if (admin.isTableEnabled(name)) {
                    admin.disableTable(name);
                }
                admin.truncateTable(name, true);
                counterModes.remove(table);
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        @Override
        public List<String> list() {
            try (Admin admin = connection.getAdmin()) {
                final List<String> out = new ArrayList<>();
                for (final TableName n : admin.listTableNames()) {
                    out.add(n.getNameAsString());
                }
                return out;
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        /**
         * In rounds: each round splits every region that holds planned points at the middle one,
         * all at once, then waits for those splits. So n points take about log2(n) waits instead of
         * one each: 2,100 points, a 1T table at 10 GB regions, take 12 rounds. Points that are
         * already region boundaries are skipped.
         * <p>
         * A region just split from one that held data refers to its parent's files, and HBase won't
         * split it again until a compaction has rewritten them (an empty table, as before a load,
         * has none). A round in which no region could split compacts the table and tries again,
         * for up to 10 minutes.
         */
        @Override
        public void addSplits(final String table, final SortedSet<byte[]> splits) {
            try (Admin admin = connection.getAdmin()) {
                final TableName name = name(table);
                final java.util.TreeSet<byte[]> pending = new java.util.TreeSet<>(Bytes.BYTES_COMPARATOR);
                for (final byte[] point : splits) {
                    pending.add(HBaseCodec.row(point));
                }
                final long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(10);
                while (!pending.isEmpty()) {
                    final List<org.apache.hadoop.hbase.client.RegionInfo> regions = admin.getRegions(name);
                    final List<java.util.concurrent.Future<Void>> round = new ArrayList<>();
                    for (final org.apache.hadoop.hbase.client.RegionInfo region : regions) {
                        pending.remove(region.getStartKey());
                        final byte[] start = region.getStartKey();
                        final byte[] end = region.getEndKey();
                        final java.util.NavigableSet<byte[]> inside = end.length == 0 ? pending.tailSet(start, false)
                                : pending.subSet(start, false, end, false);
                        if (inside.isEmpty()) {
                            continue;
                        }
                        final byte[] middle = new ArrayList<>(inside).get(inside.size() / 2);
                        try {
                            round.add(admin.splitRegionAsync(region.getRegionName(), middle));
                        } catch (final IOException refused) {
                            log.debug("{}: region not split this round: {}", table, refused.toString());
                        }
                    }
                    if (pending.isEmpty()) {
                        break;
                    }
                    int split = 0;
                    Exception last = null;
                    for (final java.util.concurrent.Future<Void> f : round) {
                        try {
                            f.get(2, TimeUnit.MINUTES);
                            split++;
                        } catch (final java.util.concurrent.ExecutionException refused) {
                            last = refused;
                        }
                    }
                    if (split == 0) {
                        if (System.nanoTime() > deadline) {
                            throw new RyaDAOException("could not split " + table + " at " + pending.size()
                                    + " more points", last);
                        }
                        // The regions still refer to their parents' files: rewrite them, then try again.
                        admin.majorCompact(name);
                        Thread.sleep(500);
                        while (compactionState(admin, name) != org.apache.hadoop.hbase.client.CompactionState.NONE
                                && System.nanoTime() < deadline) {
                            Thread.sleep(250);
                        }
                    }
                }
                // Daughter regions stay on their parent's server until HBase's periodic balancer runs
                // (which can wait minutes or be paused by an unrelated RIT); spread them now so the
                // immediately following load or query hits every region server.
                spreadRegions(admin, name);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RyaDAOException(e);
            } catch (final IOException | java.util.concurrent.TimeoutException e) {
                throw new RyaDAOException(e);
            }
        }

        private void spreadRegions(final Admin admin, final TableName name) {
            try {
                final List<org.apache.hadoop.hbase.ServerName> servers = new ArrayList<>(admin.getRegionServers(true));
                if (servers.size() <= 1) {
                    return;
                }
                servers.sort(java.util.Comparator.naturalOrder());
                final List<HRegionLocation> locations;
                try (var locator = connection.getRegionLocator(name)) {
                    locations = locator.getAllRegionLocations();
                }
                final List<RegionMove> moves = planRegionMoves(locations, servers);
                if (moves.isEmpty()) {
                    return;
                }
                int moved = 0;
                for (final RegionMove m : moves) {
                    try {
                        admin.move(m.encodedRegionName(), m.destination());
                        moved++;
                    } catch (final IOException e) {
                        log.debug("{}: could not move region to {} ({})",
                                name.getNameAsString(), m.destination(), e.toString());
                    }
                }
                log.info("{}: spread {} of {} regions across {} servers", name.getNameAsString(),
                        moved, locations.size(), servers.size());
            } catch (final IOException e) {
                log.warn("{}: could not spread newly split regions across servers ({})",
                        name.getNameAsString(), e.toString());
            }
        }

        @Override
        public void setTargetSize(final String table, final long bytes) {
            try (Admin admin = connection.getAdmin()) {
                final TableName name = name(table);
                final org.apache.hadoop.hbase.client.TableDescriptor current = admin.getDescriptor(name);
                if (current.getMaxFileSize() != bytes) {
                    admin.modifyTable(TableDescriptorBuilder.newBuilder(current).setMaxFileSize(bytes).build());
                }
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        @Override
        public long targetSize(final String table) {
            try (Admin admin = connection.getAdmin()) {
                return admin.getDescriptor(name(table)).getMaxFileSize();
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        private static final String COMPACTION_HOLD = "tripatha.compaction.hold";

        @Override
        public void setCompactionsHeld(final String table, final boolean held) {
            try (Admin admin = connection.getAdmin()) {
                final TableName name = name(table);
                final org.apache.hadoop.hbase.client.TableDescriptor current = admin.getDescriptor(name);
                final boolean ours = "true".equals(current.getValue(COMPACTION_HOLD));
                if (held && !ours && current.isCompactionEnabled()) {
                    admin.modifyTable(TableDescriptorBuilder.newBuilder(current)
                            .setValue(COMPACTION_HOLD, "true").setCompactionEnabled(false).build());
                } else if (!held && ours) {
                    admin.modifyTable(TableDescriptorBuilder.newBuilder(current)
                            .removeValue(COMPACTION_HOLD).setCompactionEnabled(true).build());
                }
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        @Override
        public boolean isCompactionsHeld(final String table) {
            try (Admin admin = connection.getAdmin()) {
                return "true".equals(admin.getDescriptor(name(table)).getValue(COMPACTION_HOLD));
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        @Override
        public void compact(final String table, final boolean wait) {
            try (Admin admin = connection.getAdmin()) {
                final TableName name = name(table);
                if (!admin.getDescriptor(name).isCompactionEnabled()) {
                    throw new RyaDAOException("Compactions are disabled for " + table);
                }
                admin.majorCompact(name);
                if (wait) {
                    // HBase queues the request. An immediate NONE can precede its start, and an
                    // empty table or a fast compaction may never be observed as active.
                    final long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(10);
                    int idle = 0;
                    while (idle < 4) {
                        if (System.nanoTime() >= deadline) {
                            throw new RyaDAOException("Timed out waiting for major compaction of " + table);
                        }
                        Thread.sleep(250);
                        idle = compactionState(admin, name) == org.apache.hadoop.hbase.client.CompactionState.NONE
                                ? idle + 1 : 0;
                    }
                }
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RyaDAOException(e);
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        /**
         * Polls compaction state while tolerating transient {@code RegionMovedException}s when
         * the HBase balancer moves a region mid-compaction.
         */
        private static org.apache.hadoop.hbase.client.CompactionState compactionState(final Admin admin,
                final TableName name) throws IOException {
            try {
                return admin.getCompactionState(name);
            } catch (final IOException e) {
                if (isRegionMoved(e)) {
                    log.debug("{}: transient RegionMovedException while polling compaction state; retrying",
                            name.getNameAsString());
                    return org.apache.hadoop.hbase.client.CompactionState.MAJOR;
                }
                throw e;
            }
        }

        private static boolean isRegionMoved(final Throwable e) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (t instanceof org.apache.hadoop.hbase.exceptions.RegionMovedException) {
                    return true;
                }
                final String msg = t.getMessage();
                if (msg != null && (msg.contains("RegionMovedException") || msg.contains("region is not on "))) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public void setCompression(final String table, final String codec) {
            if (codec == null || codec.isBlank()) {
                throw new IllegalArgumentException("Compression codec must not be blank");
            }
            final org.apache.hadoop.hbase.io.compress.Compression.Algorithm algo = switch (codec.trim().toLowerCase(java.util.Locale.ROOT)) {
                case "gz", "gzip" -> org.apache.hadoop.hbase.io.compress.Compression.Algorithm.GZ;
                case "snappy" -> org.apache.hadoop.hbase.io.compress.Compression.Algorithm.SNAPPY;
                case "zstd" -> org.apache.hadoop.hbase.io.compress.Compression.Algorithm.ZSTD;
                case "lz4" -> org.apache.hadoop.hbase.io.compress.Compression.Algorithm.LZ4;
                case "none" -> org.apache.hadoop.hbase.io.compress.Compression.Algorithm.NONE;
                default -> throw new IllegalArgumentException("Unsupported HBase compression codec: " + codec);
            };
            try (Admin admin = connection.getAdmin()) {
                final TableName name = name(table);
                final org.apache.hadoop.hbase.client.TableDescriptor current = admin.getDescriptor(name);
                final org.apache.hadoop.hbase.client.ColumnFamilyDescriptor cf = current.getColumnFamily(HBaseCodec.FAMILY);
                if (cf != null && cf.getCompressionType() != algo) {
                    admin.modifyTable(TableDescriptorBuilder.newBuilder(current)
                            .modifyColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(cf).setCompressionType(algo).build())
                            .build());
                }
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        @Override
        public String compression(final String table) {
            try (Admin admin = connection.getAdmin()) {
                final org.apache.hadoop.hbase.client.ColumnFamilyDescriptor cf = admin.getDescriptor(name(table))
                        .getColumnFamily(HBaseCodec.FAMILY);
                return cf == null ? null : cf.getCompressionType().getName().toLowerCase(java.util.Locale.ROOT);
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        @Override
        public int splitCount(final String table) {
            try (Admin admin = connection.getAdmin()) {
                return admin.getRegions(name(table)).size() - 1;
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        @Override
        public List<byte[]> splitRows(final String table, final int max) {
            if (max <= 0) {
                return List.of();
            }
            try (var locator = connection.getRegionLocator(name(table))) {
                final List<byte[]> rows = new ArrayList<>();
                for (final byte[] start : locator.getStartKeys()) {
                    // The first region starts at the empty row, stored as 00.
                    if (start.length > 0 && !(start.length == 1 && start[0] == 0)) {
                        rows.add(start);
                    }
                }
                rows.sort(Arrays::compareUnsigned);
                return TableAdmin.spread(rows, max);
            } catch (final IOException | RuntimeException e) {
                log.debug("No split points for {}: {}", table, e.toString());
                return List.of();
            }
        }

        @Override
        public int serverCount() {
            try (Admin admin = connection.getAdmin()) {
                return admin.getRegionServers().size();
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }
    }

    /**
     * Encodes and sorts split points for {@link Admin#createTable(org.apache.hadoop.hbase.client.TableDescriptor, byte[][])},
     * deduplicating and omitting any empty row key (which HBase rejects as a split boundary).
     */
    static byte[][] encodeSplitKeys(final SortedSet<byte[]> splits) {
        if (splits == null || splits.isEmpty()) {
            return null;
        }
        final java.util.TreeSet<byte[]> sorted = new java.util.TreeSet<>(Bytes.BYTES_COMPARATOR);
        for (final byte[] point : splits) {
            if (point == null || point.length == 0) {
                continue;
            }
            sorted.add(HBaseCodec.row(point));
        }
        return sorted.isEmpty() ? null : sorted.toArray(new byte[0][]);
    }

    /** A planned region move when spreading freshly split regions across servers. */
    record RegionMove(byte[] encodedRegionName, org.apache.hadoop.hbase.ServerName destination) {
    }

    /**
     * Plans the minimum moves needed to bring every server's region count for one table to at most
     * {@code ceil(regions / servers)}. Returns an empty list when the table is already balanced or
     * fewer than two servers are live.
     */
    static List<RegionMove> planRegionMoves(final List<HRegionLocation> locations,
            final List<org.apache.hadoop.hbase.ServerName> servers) {
        if (servers.size() <= 1 || locations.size() <= 1) {
            return List.of();
        }
        final int target = (locations.size() + servers.size() - 1) / servers.size();
        final java.util.Map<org.apache.hadoop.hbase.ServerName, List<HRegionLocation>> byServer = new java.util.LinkedHashMap<>();
        for (final org.apache.hadoop.hbase.ServerName s : servers) {
            byServer.put(s, new ArrayList<>());
        }
        final List<HRegionLocation> excess = new ArrayList<>();
        for (final HRegionLocation loc : locations) {
            final org.apache.hadoop.hbase.ServerName s = loc.getServerName();
            final List<HRegionLocation> held = s == null ? null : byServer.get(s);
            if (held == null || held.size() >= target) {
                excess.add(loc);
            } else {
                held.add(loc);
            }
        }
        if (excess.isEmpty()) {
            return List.of();
        }
        final List<RegionMove> moves = new ArrayList<>(excess.size());
        int idx = 0;
        for (final org.apache.hadoop.hbase.ServerName dest : servers) {
            final List<HRegionLocation> held = byServer.get(dest);
            while (held.size() < target && idx < excess.size()) {
                final HRegionLocation loc = excess.get(idx++);
                moves.add(new RegionMove(loc.getRegion().getEncodedNameAsBytes(), dest));
                held.add(loc);
            }
        }
        return moves;
    }

    // ------------------------------------------------------------------ security

    private final class Access implements StoreAccess {
        @Override
        public String whoami() {
            return user;
        }

        @Override
        public Optional<List<String>> heldLabels() {
            // HBase doesn't tell a normal account its labels (getAuths returns nothing).
            return Optional.empty();
        }

        @Override
        public List<String> unreadableLabels(final Collection<String> labels) {
            return HBaseLabels.missingCanaries(HBaseStore.this, options.labelsTable(), labels);
        }

        @Override
        public boolean mayCreateTables() {
            return true;
        }

        @Override
        public void registerLabels(final Collection<String> names) {
            HBaseLabels.register(connection, names);
        }

        @Override
        public void grantLabels(final String account, final Collection<String> names) {
            HBaseLabels.register(connection, names);
            HBaseLabels.grant(connection, account, names);
        }
    }
}
