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
package org.tripatha.accumulo;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import org.apache.accumulo.core.client.AccumuloException;
import org.apache.accumulo.core.client.AccumuloSecurityException;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.MultiTableBatchWriter;
import org.apache.accumulo.core.client.MutationsRejectedException;
import org.apache.accumulo.core.client.TableNotFoundException;
import org.apache.accumulo.core.data.ColumnUpdate;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.security.ColumnVisibility;

import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.LostWrites;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.TableWriter;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.Trace;

/**
 * A {@link CellWriter} on a {@link MultiTableBatchWriter}: one {@link Mutation} per row mutation,
 * and a counter delta is a put of its decimal text, which the table's combiner adds up.
 *
 * <p>An Accumulo writer that failed once, for example because no server answered in time, refuses
 * everything after that. So a failure closes it, and the next write opens another. What the failed
 * writer still held is lost, and {@link LostWrites} tells the threads it came from.
 */
final class AccumuloCellWriter implements CellWriter {
    private static final ColumnVisibility EMPTY_CV = new ColumnVisibility(new byte[0]);
    private static final int FENCED_FLUSH_CHUNK = 10_000;

    private record StagedMutation(String table, Mutation mutation) {
    }

    private final Supplier<MultiTableBatchWriter> opener;
    /** Null until the first write, and after a failure. */
    private MultiTableBatchWriter writer;
    /** What {@link #writer} has handed out, by table. */
    private final Map<String, BatchWriter> batchWriters = new HashMap<>();
    private boolean closed;
    private final Map<String, TableWriter> tables = new HashMap<>();
    /** About the writes in {@link #writer}, other than staged ones. */
    private final LostWrites losses = new LostWrites();
    /**
     * Staged mutations held locally while a transactional {@code TxLeaseFence} is active so
     * {@link #discard()} drops them cleanly without touching {@link MultiTableBatchWriter}.
     */
    private final List<StagedMutation> staged = new ArrayList<>();

    AccumuloCellWriter(final Supplier<MultiTableBatchWriter> opener) {
        this.opener = opener;
    }

    @Override
    public synchronized TableWriter table(final String table) {
        return tables.computeIfAbsent(table, this::open);
    }

    private MultiTableBatchWriter writer() {
        if (closed) {
            throw new IllegalStateException("The writer is closed");
        }
        if (writer == null) {
            writer = opener.get();
        }
        return writer;
    }

    private BatchWriter batchWriter(final String table) {
        final MultiTableBatchWriter current = writer();
        final BatchWriter known = batchWriters.get(table);
        if (known != null) {
            return known;
        }
        try {
            final BatchWriter opened = current.getBatchWriter(table);
            batchWriters.put(table, opened);
            return opened;
        } catch (final AccumuloException | AccumuloSecurityException | TableNotFoundException e) {
            throw new RyaDAOException(e);
        }
    }

    /** Drops the failed writer and what it held. The current thread learns of it from {@code e}. */
    private RyaDAOException failed(final MutationsRejectedException e) {
        losses.lost(e);
        staged.clear();
        final MultiTableBatchWriter old = writer;
        writer = null;
        batchWriters.clear();
        if (old != null) {
            try {
                old.close();
            } catch (final MutationsRejectedException | RuntimeException again) {
                // It reports the same failure once more.
                if (again != e) {
                    e.addSuppressed(again);
                }
            }
        }
        return new RyaDAOException(e);
    }

    private TableWriter open(final String table) {
        // Fails now if there is no such table.
        batchWriter(table);
        return m -> write(table, m);
    }

    private synchronized void write(final String table, final RowMutation m) {
        final Mutation mutation = toMutation(m);
        final Trace trace = StoreTrace.current();
        if (trace != null) {
            int deletes = 0;
            for (final ColumnUpdate u : mutation.getUpdates()) {
                if (u.isDeleted()) {
                    deletes++;
                }
            }
            trace.wrote(table, mutation.getUpdates().size(), deletes, mutation.numBytes());
        }
        org.tripatha.store.tx.TxLeaseFence.checkFast();
        if (org.tripatha.store.tx.TxLeaseFence.current() != null) {
            staged.add(new StagedMutation(table, mutation));
            return;
        }
        losses.beforeWrite();
        try {
            batchWriter(table).addMutation(mutation);
        } catch (final MutationsRejectedException e) {
            throw failed(e);
        }
    }

    static Mutation toMutation(final RowMutation rm) {
        final Mutation m = new Mutation(rm.row());
        for (final RowMutation.Update u : rm.updates()) {
            final ColumnVisibility cv = u.visibility().length == 0 ? EMPTY_CV : new ColumnVisibility(u.visibility());
            switch (u.op()) {
                case PUT -> {
                    if (u.timestamp() == RowMutation.SERVER_TIME) {
                        m.put(u.family(), u.qualifier(), cv, u.value());
                    } else {
                        m.put(u.family(), u.qualifier(), cv, u.timestamp(), u.value());
                    }
                }
                case DELETE -> {
                    if (u.timestamp() == RowMutation.SERVER_TIME) {
                        m.putDelete(u.family(), u.qualifier(), cv);
                    } else {
                        m.putDelete(u.family(), u.qualifier(), cv, u.timestamp());
                    }
                }
                case COUNTER -> m.put(u.family(), u.qualifier(), cv,
                        Long.toString(u.delta()).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
        }
        return m;
    }

    @Override
    public synchronized void discard() {
        staged.clear();
    }

    @Override
    public synchronized void flush() {
        final Trace trace = StoreTrace.current();
        final long t0 = System.nanoTime();
        try {
            if (!staged.isEmpty()) {
                flushStaged();
                return;
            }
            org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
            if (org.tripatha.store.tx.TxLeaseFence.current() == null) {
                losses.beforeFlush();
            }
            flushWriter();
        } catch (final RuntimeException | Error e) {
            discard();
            throw e;
        } catch (final MutationsRejectedException e) {
            throw failed(e);
        } finally {
            if (trace != null) {
                trace.flushed(System.nanoTime() - t0);
            }
        }
    }

    private void flushWriter() throws MutationsRejectedException {
        writer().flush();
        losses.confirmed();
    }

    private void flushStaged() throws MutationsRejectedException {
        final int total = staged.size();
        for (int start = 0; start < total; start += FENCED_FLUSH_CHUNK) {
            org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
            final int end = Math.min(total, start + FENCED_FLUSH_CHUNK);
            for (int i = start; i < end; i++) {
                final StagedMutation sm = staged.get(i);
                batchWriter(sm.table()).addMutation(sm.mutation());
            }
            flushWriter();
        }
        staged.clear();
    }

    @Override
    public synchronized void close() {
        final Trace trace = StoreTrace.current();
        final long t0 = System.nanoTime();
        closed = true;
        try {
            if (writer != null) {
                writer.close();
            }
            losses.throwUntold();
        } catch (final MutationsRejectedException e) {
            throw new RyaDAOException(e);
        } finally {
            if (trace != null) {
                trace.flushed(System.nanoTime() - t0);
            }
        }
    }
}
