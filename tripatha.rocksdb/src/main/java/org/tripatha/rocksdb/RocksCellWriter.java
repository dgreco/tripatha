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
package org.tripatha.rocksdb;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.rocksdb.RocksDBException;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.Durability;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.TableWriter;
import org.tripatha.store.spi.WriterOptions;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.Trace;
import org.tripatha.store.trace.TracedScans;
import org.tripatha.store.visibility.VisibilityExpression;

/**
 * Buffers the writes of every table in one RocksDB write batch. A flush writes the batch as a
 * whole: all of it is stored, or none of it.
 *
 * <p>Of the {@link WriterOptions}, {@code maxMemoryBytes} is the size at which the batch is written
 * without waiting for a flush, and the durability chooses the write-ahead log: none for
 * {@link Durability#NONE}, synced to disk for {@link Durability#SYNC}, written but not synced
 * otherwise. The latency, timeout and thread settings mean nothing for a local database.
 *
 * <p>An atomic commit ({@link #beginAtomic}) is one write batch whatever its size, up to
 * {@link #ATOMIC_BYTES}: a batch is held in memory, and dropping a graph of millions of statements
 * would not fit. A larger commit is stored in several batches. Snapshots opened meanwhile show the
 * state before it, so readers still see all of it or nothing. Only if it fails or the process dies
 * halfway is a part of it visible, until the commit journal replays it.
 */
final class RocksCellWriter implements CellWriter {
    /** The largest atomic commit stored as one write batch. */
    static final long ATOMIC_BYTES = 256L * 1024 * 1024;
    /** A batch keeps the memory it grew to: one that grew past this is replaced. */
    private static final long KEPT_BYTES = 64L * 1024 * 1024;

    private final RocksDatabase database;
    private final long maxBytes;
    private final long atomicBytes;
    private final WriteOptions options;
    private WriteBatch batch = new WriteBatch();
    private final Map<String, TableWriter> tables = new HashMap<>();
    private long approxBytes;
    private boolean hasBufferedPuts;
    private byte[] lastValidVisibility = new byte[0];
    private boolean closed;
    private boolean atomic;
    /** Whether the atomic commit grew too large for one batch, so readers are held at the state before it. */
    private boolean holding;
    /**
     * The cells the open atomic commit wrote and that are not stored yet, by table and key: the
     * timestamp of a put or counter delta, {@code null} for a delete. {@code null} when no delete
     * of the commit needs them.
     */
    private Map<String, Map<ByteBuffer, Long>> own;

    RocksCellWriter(final RocksDatabase database, final WriterOptions options) {
        this(database, options, ATOMIC_BYTES);
    }

    RocksCellWriter(final RocksDatabase database, final WriterOptions options, final long atomicBytes) {
        this.atomicBytes = atomicBytes;
        this.database = database;
        this.maxBytes = options.maxMemoryBytes();
        this.options = new WriteOptions().setDisableWAL(options.durability() == Durability.NONE)
                .setSync(options.durability() == Durability.SYNC);
        database.retain();
    }

    @Override
    public TableWriter table(final String table) {
        return tables.computeIfAbsent(table, Writer::new);
    }

    @Override
    public boolean beginAtomic(final boolean readsOwnWrites) {
        if (atomic) {
            throw new IllegalStateException("An atomic commit is already open");
        }
        flush();
        atomic = true;
        own = readsOwnWrites ? new HashMap<>() : null;
        return true;
    }

    @Override
    public void endAtomic() {
        if (!atomic) {
            throw new IllegalStateException("No atomic commit is open");
        }
        atomic = false;
        try {
            flush();
        } finally {
            closeAtomic();
        }
    }

    private void closeAtomic() {
        atomic = false;
        own = null;
        if (holding) {
            holding = false;
            database.releaseReaders();
        }
    }

    @Override
    public long deleteVisible(final String table, final Collection<KeyRange> given, final ScanSpec spec) {
        if (!atomic) {
            throw new IllegalStateException("No atomic commit is open");
        }
        final List<KeyRange> ranges = List.copyOf(given);
        if (ranges.isEmpty()) {
            return Long.MIN_VALUE;
        }
        final org.rocksdb.ColumnFamilyHandle cf = database.family(table);
        final Runnable done = TracedScans.started("BatchDeleter", table, ranges, spec, RocksStore.describe(spec));
        long maxDeletedTs = Long.MIN_VALUE;
        try (RocksScan cells = new RocksScan(database, table, ranges, spec)) {
            // The scan reads the stored cells only: first those of this commit, still in the batch.
            final Map<ByteBuffer, Long> unstored = own == null ? null : own.get(table);
            if (unstored != null) {
                final boolean counters = database.isCounters(table);
                for (final Map.Entry<ByteBuffer, Long> cell : unstored.entrySet()) {
                    final byte[] key = cell.getKey().array();
                    final Long ts = cell.getValue();
                    if (ts != null && cells.selects(key,
                            counters ? RocksCodec.counter(0) : RocksCodec.value(ts, new byte[0]))) {
                        if (!counters && ts > maxDeletedTs) {
                            maxDeletedTs = ts;
                        }
                        batch.delete(cf, key);
                        approxBytes += key.length + 16L;
                        cell.setValue(null);
                    }
                }
            }
            long deleted = 0;
            while (cells.hasNext()) {
                final Cell c = cells.next();
                final long ts = c.timestamp();
                if (ts > maxDeletedTs) {
                    maxDeletedTs = ts;
                }
                final byte[] key = RocksCodec.key(c.row(), c.family(), c.qualifier(), c.visibility());
                batch.delete(cf, key);
                approxBytes += key.length + 16L;
                if (++deleted % 1000 == 0) {
                    org.tripatha.store.tx.TxLeaseFence.checkFast();
                }
                writeIfFull();
            }
            return maxDeletedTs;
        } catch (final RocksDBException e) {
            throw new RyaDAOException(e);
        } finally {
            done.run();
        }
    }

    /** Writes a batch that reached its limit, first keeping readers from seeing half of an atomic commit. */
    private void writeIfFull() {
        if (approxBytes < (atomic ? atomicBytes : maxBytes)) {
            return;
        }
        if (atomic && !holding) {
            database.holdReaders();
            holding = true;
        }
        write();
        if (own != null) {
            own.clear();
        }
    }

    @Override
    public void flush() {
        if (atomic) {
            return;
        }
        final Trace trace = StoreTrace.current();
        final long t0 = System.nanoTime();
        try {
            write();
        } finally {
            if (trace != null) {
                trace.flushed(System.nanoTime() - t0);
            }
        }
    }

    @Override
    public void discard() {
        clearBatch();
        closeAtomic();
    }

    private void clearBatch() {
        if (approxBytes > KEPT_BYTES) {
            batch.close();
            batch = new WriteBatch();
        } else {
            batch.clear();
        }
        approxBytes = 0;
        hasBufferedPuts = false;
    }

    private void write() {
        if (approxBytes == 0 && batch.count() == 0) {
            return;
        }
        try {
            org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
            database.db().write(options, batch);
            clearBatch();
        } catch (final RuntimeException | Error e) {
            discard();
            throw e;
        } catch (final RocksDBException e) {
            discard();
            throw new RyaDAOException(e);
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (atomic) {
                discard();
            }
            flush();
        } finally {
            batch.close();
            options.close();
            database.release();
        }
    }

    /** One table's writes. */
    private final class Writer implements TableWriter {
        private final String table;
        private long cachedGen = -1L;
        private org.rocksdb.ColumnFamilyHandle cachedCf;
        private boolean cachedCounters;

        Writer(final String table) {
            this.table = table;
        }

        private org.rocksdb.ColumnFamilyHandle resolveCf() {
            final long gen = database.familyGeneration();
            if (cachedCf == null || cachedGen != gen) {
                cachedCf = database.family(table);
                cachedCounters = database.isCounters(table);
                cachedGen = gen;
            }
            return cachedCf;
        }

        @Override
        public void write(final RowMutation m) {
            final org.rocksdb.ColumnFamilyHandle cf = resolveCf();
            final boolean counters = cachedCounters;
            final Trace trace = StoreTrace.current();
            final long before = trace != null ? batch.getDataSize() : 0L;
            int deletes = 0;
            long now = 0L;
            try {
                for (final RowMutation.Update u : m.updates()) {
                    final byte[] vis = u.visibility();
                    if (vis.length > 0 && !java.util.Arrays.equals(vis, lastValidVisibility)) {
                        // Refuses a malformed label here, rather than storing a cell no read could judge.
                        VisibilityExpression.parse(vis);
                        lastValidVisibility = vis;
                    }
                    final byte[] key = RocksCodec.key(m.row(), u.family(), u.qualifier(), vis);
                    switch (u.op()) {
                        case PUT -> {
                            if (counters) {
                                // The add operator would count on from a value that isn't a sum.
                                throw new RyaDAOException("The counter table " + table + " only takes counter deltas");
                            }
                            final long timestamp;
                            if (u.timestamp() == RowMutation.SERVER_TIME) {
                                if (now == 0L) {
                                    now = System.currentTimeMillis();
                                }
                                timestamp = now;
                            } else {
                                timestamp = u.timestamp();
                            }
                            final byte[] val = RocksCodec.value(timestamp, u.value());
                            batch.put(cf, key, val);
                            approxBytes += key.length + val.length + 16L;
                            hasBufferedPuts = true;
                            remember(key, timestamp);
                        }
                        case DELETE -> {
                            if (counters || u.timestamp() == RowMutation.SERVER_TIME || atOrBefore(cf, key, u.timestamp())) {
                                batch.delete(cf, key);
                                approxBytes += key.length + 16L;
                                deletes++;
                                remember(key, null);
                            }
                        }
                        case COUNTER -> {
                            if (!counters) {
                                throw new RyaDAOException("The table " + table + " isn't a counter table");
                            }
                            final byte[] val = RocksCodec.counter(u.delta());
                            batch.merge(cf, key, val);
                            remember(key, 0L);
                            approxBytes += key.length + val.length + 16L;
                        }
                    }
                }
            } catch (final RocksDBException e) {
                throw new RyaDAOException(e);
            }
            if (trace != null) {
                trace.wrote(table, m.updates().size(), deletes, batch.getDataSize() - before);
            }
            writeIfFull();
        }

        private void remember(final byte[] key, final Long timestamp) {
            if (own != null) {
                own.computeIfAbsent(table, t -> new HashMap<>()).put(ByteBuffer.wrap(key), timestamp);
            }
        }

        /**
         * Whether the stored cell is at or before a timestamp, which is what a timestamped delete
         * removes. Only flushes first when earlier buffered puts exist in this batch (deletes
         * alone across spo/po/osp/indexes stay inside one atomic {@link WriteBatch}). An atomic
         * commit never does: it looks at its own unstored cells instead.
         */
        private boolean atOrBefore(final org.rocksdb.ColumnFamilyHandle cf, final byte[] key, final long timestamp)
                throws RocksDBException {
            if (atomic) {
                final Map<ByteBuffer, Long> unstored = own == null ? null : own.get(table);
                final ByteBuffer wrapped = ByteBuffer.wrap(key);
                if (unstored != null && unstored.containsKey(wrapped)) {
                    final Long put = unstored.get(wrapped);
                    return put != null && put <= timestamp;
                }
            } else if (hasBufferedPuts) {
                RocksCellWriter.this.write();
            }
            final byte[] stored = database.db().get(cf, key);
            return stored != null && RocksCodec.timestamp(stored) <= timestamp;
        }
    }
}
