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

import java.util.HashMap;
import java.util.Map;

import org.rocksdb.RocksDBException;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.Durability;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.TableWriter;
import org.tripatha.store.spi.WriterOptions;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.Trace;
import org.tripatha.store.visibility.VisibilityExpression;

/**
 * Buffers the writes of every table in one RocksDB write batch. A flush writes the batch as a
 * whole: all of it is stored, or none of it.
 *
 * <p>Of the {@link WriterOptions}, {@code maxMemoryBytes} is the size at which the batch is written
 * without waiting for a flush, and the durability chooses the write-ahead log: none for
 * {@link Durability#NONE}, synced to disk for {@link Durability#SYNC}, written but not synced
 * otherwise. The latency, timeout and thread settings mean nothing for a local database.
 */
final class RocksCellWriter implements CellWriter {
    private final RocksDatabase database;
    private final long maxBytes;
    private final WriteOptions options;
    private final WriteBatch batch = new WriteBatch();
    private final Map<String, TableWriter> tables = new HashMap<>();
    private long approxBytes;
    private boolean hasBufferedPuts;
    private byte[] lastValidVisibility = new byte[0];
    private boolean closed;

    RocksCellWriter(final RocksDatabase database, final WriterOptions options) {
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
    public void flush() {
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
        batch.clear();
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
            batch.clear();
            approxBytes = 0;
            hasBufferedPuts = false;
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
                        }
                        case DELETE -> {
                            if (counters || u.timestamp() == RowMutation.SERVER_TIME || atOrBefore(cf, key, u.timestamp())) {
                                batch.delete(cf, key);
                                approxBytes += key.length + 16L;
                                deletes++;
                            }
                        }
                        case COUNTER -> {
                            if (!counters) {
                                throw new RyaDAOException("The table " + table + " isn't a counter table");
                            }
                            final byte[] val = RocksCodec.counter(u.delta());
                            batch.merge(cf, key, val);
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
            if (approxBytes >= maxBytes) {
                RocksCellWriter.this.write();
            }
        }

        /**
         * Whether the stored cell is at or before a timestamp, which is what a timestamped delete
         * removes. Only flushes first when earlier buffered puts exist in this batch (deletes
         * alone across spo/po/osp/indexes stay inside one atomic {@link WriteBatch}).
         */
        private boolean atOrBefore(final org.rocksdb.ColumnFamilyHandle cf, final byte[] key, final long timestamp)
                throws RocksDBException {
            if (hasBufferedPuts) {
                RocksCellWriter.this.write();
            }
            final byte[] stored = database.db().get(cf, key);
            return stored != null && RocksCodec.timestamp(stored) <= timestamp;
        }
    }
}
