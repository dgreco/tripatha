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
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.TableWriter;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.Trace;

/**
 * A {@link CellWriter} on a {@link MultiTableBatchWriter}: one {@link Mutation} per row mutation,
 * and a counter delta is a put of its decimal text, which the table's combiner adds up.
 */
final class AccumuloCellWriter implements CellWriter {
    private static final ColumnVisibility EMPTY_CV = new ColumnVisibility(new byte[0]);
    private static final int FENCED_FLUSH_CHUNK = 10_000;

    private record StagedMutation(BatchWriter writer, Mutation mutation) {
    }

    private final MultiTableBatchWriter writer;
    private final Map<String, TableWriter> tables = new HashMap<>();
    /**
     * Staged mutations held locally while a transactional {@code TxLeaseFence} is active so
     * {@link #discard()} drops them cleanly without touching {@link MultiTableBatchWriter}.
     */
    private final List<StagedMutation> staged = new ArrayList<>();

    AccumuloCellWriter(final MultiTableBatchWriter writer) {
        this.writer = writer;
    }

    @Override
    public TableWriter table(final String table) {
        return tables.computeIfAbsent(table, this::open);
    }

    private TableWriter open(final String table) {
        final BatchWriter bw;
        try {
            bw = writer.getBatchWriter(table);
        } catch (final AccumuloException | AccumuloSecurityException | TableNotFoundException e) {
            throw new RyaDAOException(e);
        }
        return m -> {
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
                staged.add(new StagedMutation(bw, mutation));
                return;
            }
            try {
                bw.addMutation(mutation);
            } catch (final MutationsRejectedException e) {
                throw new RyaDAOException(e);
            }
        };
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
    public void discard() {
        staged.clear();
    }

    @Override
    public void flush() {
        final Trace trace = StoreTrace.current();
        final long t0 = System.nanoTime();
        try {
            if (!staged.isEmpty()) {
                flushStaged();
                return;
            }
            org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
            writer.flush();
        } catch (final RuntimeException | Error e) {
            discard();
            throw e;
        } catch (final MutationsRejectedException e) {
            discard();
            throw new RyaDAOException(e);
        } finally {
            if (trace != null) {
                trace.flushed(System.nanoTime() - t0);
            }
        }
    }

    private void flushStaged() throws MutationsRejectedException {
        final int total = staged.size();
        for (int start = 0; start < total; start += FENCED_FLUSH_CHUNK) {
            org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
            final int end = Math.min(total, start + FENCED_FLUSH_CHUNK);
            for (int i = start; i < end; i++) {
                final StagedMutation sm = staged.get(i);
                sm.writer().addMutation(sm.mutation());
            }
            writer.flush();
        }
        staged.clear();
    }

    @Override
    public void close() {
        final Trace trace = StoreTrace.current();
        final long t0 = System.nanoTime();
        try {
            writer.close();
        } catch (final MutationsRejectedException e) {
            throw new RyaDAOException(e);
        } finally {
            if (trace != null) {
                trace.flushed(System.nanoTime() - t0);
            }
        }
    }
}
