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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.BufferedMutator;
import org.apache.hadoop.hbase.client.BufferedMutatorParams;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RetriesExhaustedWithDetailsException;
import org.apache.hadoop.hbase.security.visibility.CellVisibility;

import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.TableWriter;
import org.tripatha.store.spi.WriterOptions;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.Trace;

/**
 * A {@link CellWriter} with one {@link BufferedMutator} per table. A flush sends every table's
 * buffer at the same time and waits for all of them, so writing to seven tables costs one round
 * trip, not seven.
 * <p>
 * HBase carries one visibility per mutation, not per cell, so a row's changes become one
 * {@link Put}, {@link Delete} or {@link Increment} per operation and label.
 */
final class HBaseCellWriter implements CellWriter {
    private static final int FENCED_FLUSH_CHUNK = 10_000;

    private record StagedBatch(Writer writer, List<Mutation> mutations) {
    }

    private final HBaseStore store;
    private final WriterOptions options;
    private final Map<String, Writer> tables = new HashMap<>();
    /**
     * Staged mutations held locally while a transactional {@code TxLeaseFence} is active so
     * {@link #discard()} drops them cleanly without touching any {@link BufferedMutator}.
     */
    private final List<StagedBatch> staged = new ArrayList<>();

    HBaseCellWriter(final HBaseStore store, final WriterOptions options) {
        this.store = store;
        this.options = options;
    }

    static BufferedMutatorParams params(final TableName name, final WriterOptions options) {
        return params(name, options, null);
    }

    /**
     * Share of {@link WriterOptions#maxMemoryBytes()} given to each table's {@link BufferedMutator}.
     * Accumulo and RocksDB share one buffer across all tables; HBase allocates one mutator per table
     * (up to ~8 active tables with indexes enabled), so dividing keeps the writer's total memory
     * within {@code maxMemoryBytes} and prevents OOMs under multi-threaded loads.
     */
    static final int PER_TABLE_BUFFER_DIVISOR = 8;

    static long perTableWriteBufferSize(final WriterOptions options) {
        return Math.max(1L, options.maxMemoryBytes() / PER_TABLE_BUFFER_DIVISOR);
    }

    /**
     * Builds {@link BufferedMutatorParams} without periodic timer flushes: HBase's periodic flush
     * timer can race with explicit {@code flush()}/{@code close()} and silently drop mutations.
     * Explicit {@code flush()} calls and {@code writeBufferSize} govern flushing instead.
     */
    static BufferedMutatorParams params(final TableName name, final WriterOptions options,
            final AtomicReference<RetriesExhaustedWithDetailsException> asyncError) {
        final BufferedMutatorParams p = new BufferedMutatorParams(name)
                .writeBufferSize(perTableWriteBufferSize(options))
                .operationTimeout((int) Math.min(Integer.MAX_VALUE, options.timeoutMs()));
        if (asyncError != null) {
            p.listener((exception, mutator) -> {
                asyncError.compareAndSet(null, exception);
                throw exception;
            });
        }
        return p;
    }

    @Override
    public TableWriter table(final String table) {
        return tables.computeIfAbsent(table, this::open);
    }

    private Writer open(final String table) {
        final AtomicReference<RetriesExhaustedWithDetailsException> asyncError = new AtomicReference<>();
        try {
            return new Writer(table,
                    store.connection().getBufferedMutator(params(store.name(table), options, asyncError)),
                    asyncError);
        } catch (final IOException e) {
            throw new RyaDAOException(e);
        }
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
            flushMutators();
        } catch (final RuntimeException | Error e) {
            discard();
            throw e;
        } catch (final InterruptedException e) {
            discard();
            Thread.currentThread().interrupt();
            throw new RyaDAOException(e);
        } catch (final IOException e) {
            discard();
            throw new RyaDAOException(e);
        } finally {
            if (trace != null) {
                trace.flushed(System.nanoTime() - t0);
            }
        }
    }

    private void flushStaged() throws IOException, InterruptedException {
        final int total = staged.size();
        int idx = 0;
        while (idx < total) {
            org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
            int count = 0;
            while (idx < total && count < FENCED_FLUSH_CHUNK) {
                final StagedBatch sb = staged.get(idx++);
                sb.writer().mutator.mutate(sb.mutations());
                count += sb.mutations().size();
            }
            flushMutators();
        }
        staged.clear();
    }

    private void flushMutators() throws IOException, InterruptedException {
        final List<Writer> writers = new ArrayList<>(tables.values());
        if (writers.size() == 1) {
            writers.get(0).flushAndCheck();
        } else if (!writers.isEmpty()) {
            final List<Future<?>> flushes = new ArrayList<>(writers.size());
            for (final Writer w : writers) {
                flushes.add(HBaseStore.POOL.submit(() -> {
                    w.flushAndCheck();
                    return null;
                }));
            }
            Throwable failure = null;
            for (final Future<?> f : flushes) {
                try {
                    f.get();
                } catch (final ExecutionException e) {
                    failure = failure == null ? e.getCause() : failure;
                }
            }
            if (failure != null) {
                throw failure instanceof RyaDAOException r ? r : new RyaDAOException(failure);
            }
        }
    }

    @Override
    public void close() {
        try {
            flush();
        } finally {
            RyaDAOException failure = null;
            for (final Writer w : tables.values()) {
                try {
                    w.mutator.close();
                } catch (final IOException e) {
                    failure = failure == null ? new RyaDAOException(e) : failure;
                }
            }
            tables.clear();
            if (failure != null) {
                throw failure;
            }
        }
    }

    private static org.apache.hadoop.hbase.client.Durability durability(final WriterOptions options) {
        return switch (options.durability()) {
            case DEFAULT -> org.apache.hadoop.hbase.client.Durability.USE_DEFAULT;
            case NONE -> org.apache.hadoop.hbase.client.Durability.SKIP_WAL;
            case LOG -> org.apache.hadoop.hbase.client.Durability.ASYNC_WAL;
            case FLUSH -> org.apache.hadoop.hbase.client.Durability.SYNC_WAL;
            case SYNC -> org.apache.hadoop.hbase.client.Durability.FSYNC_WAL;
        };
    }

    /** One table's buffer. */
    private final class Writer implements TableWriter {
        private final String table;
        private final BufferedMutator mutator;
        private final AtomicReference<RetriesExhaustedWithDetailsException> asyncError;
        /** Looked up on the first counter delta, so tables without counters never read their descriptor. */
        private HBaseStore.CounterMode counterMode;

        private HBaseStore.CounterMode counterMode() {
            if (counterMode == null) {
                counterMode = store.counterMode(table);
            }
            return counterMode;
        }

        Writer(final String table, final BufferedMutator mutator,
                final AtomicReference<RetriesExhaustedWithDetailsException> asyncError) {
            this.table = table;
            this.mutator = mutator;
            this.asyncError = asyncError;
        }

        void flushAndCheck() throws IOException {
            mutator.flush();
            checkAsyncError();
        }

        private void checkAsyncError() {
            final RetriesExhaustedWithDetailsException err = asyncError.getAndSet(null);
            if (err != null) {
                throw new RyaDAOException(err);
            }
        }

        @Override
        public void write(final RowMutation m) {
            checkAsyncError();
            final List<Mutation> out = toMutations(m);
            final Trace trace = StoreTrace.current();
            if (trace != null) {
                int deletes = 0;
                long bytes = 0;
                for (final Mutation x : out) {
                    if (x instanceof Delete) {
                        deletes += x.size();
                    }
                    bytes += x.heapSize();
                }
                trace.wrote(table, m.updates().size(), deletes, bytes);
            }
            org.tripatha.store.tx.TxLeaseFence.checkFast();
            if (org.tripatha.store.tx.TxLeaseFence.current() != null) {
                staged.add(new StagedBatch(this, out));
                return;
            }
            try {
                mutator.mutate(out);
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        }

        private List<Mutation> toMutations(final RowMutation m) {
            final byte[] row = HBaseCodec.row(m.row());
            final Map<String, Mutation> byOpAndLabel = new LinkedHashMap<>();
            for (final RowMutation.Update u : m.updates()) {
                final byte[] qualifier = HBaseCodec.qualifier(u.family(), u.qualifier(), u.visibility());
                final String key = u.op().name() + '\u0000' + new String(u.visibility(), java.nio.charset.StandardCharsets.ISO_8859_1);
                final Mutation target = byOpAndLabel.computeIfAbsent(key, k -> newMutation(u, row));
                switch (u.op()) {
                    case PUT -> ((Put) target).addColumn(HBaseCodec.FAMILY, qualifier,
                            u.timestamp() == RowMutation.SERVER_TIME ? HConstants.LATEST_TIMESTAMP : u.timestamp(), u.value());
                    case DELETE -> {
                        if (u.timestamp() == RowMutation.SERVER_TIME) {
                            ((Delete) target).addColumns(HBaseCodec.FAMILY, qualifier);
                        } else {
                            ((Delete) target).addColumns(HBaseCodec.FAMILY, qualifier, u.timestamp());
                        }
                    }
                    case COUNTER -> {
                        if (target instanceof Put p) {
                            // Coprocessor counters: a blind put of the delta; the server gives it a unique timestamp.
                            p.addColumn(HBaseCodec.FAMILY, qualifier, HConstants.LATEST_TIMESTAMP,
                                    org.apache.hadoop.hbase.util.Bytes.toBytes(u.delta()));
                        } else {
                            ((Increment) target).addColumn(HBaseCodec.FAMILY, qualifier, u.delta());
                        }
                    }
                }
            }
            return new ArrayList<>(byOpAndLabel.values());
        }

        private Mutation newMutation(final RowMutation.Update u, final byte[] row) {
            final Mutation m = switch (u.op()) {
                case PUT -> new Put(row);
                case DELETE -> new Delete(row);
                case COUNTER -> counterMode() == HBaseStore.CounterMode.COPROCESSOR ? new Put(row) : new Increment(row);
            };
            final CellVisibility v = HBaseCodec.visibility(u.visibility());
            if (v != null) {
                if (!store.enforcesLabels()) {
                    throw new RyaDAOException("HBase doesn't enforce cell visibility here (VisibilityController with "
                            + "hbase.security.authorization=true), so Tripatha refuses to write the label " + v.getExpression());
                }
                m.setCellVisibility(v);
            }
            m.setDurability(durability(options));
            return m;
        }
    }
}
