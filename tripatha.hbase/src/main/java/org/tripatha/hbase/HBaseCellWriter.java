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
import java.util.function.Function;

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
import org.tripatha.store.spi.LostWrites;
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
 * <p>
 * After a failure the next write starts with new, empty buffers: what a failed commit left in the old
 * ones must not be sent with a later one, nor its error be reported to a later caller. Writes of
 * other threads in them are lost too, and {@link LostWrites} tells those threads.
 */
final class HBaseCellWriter implements CellWriter {
    private static final int FENCED_FLUSH_CHUNK = 10_000;

    private record StagedBatch(Writer writer, List<Mutation> mutations) {
    }

    private final HBaseStore store;
    private final WriterOptions options;
    private final Function<BufferedMutatorParams, BufferedMutator> opener;
    private final Map<String, Writer> tables = new HashMap<>();
    /** About the writes in the tables' buffers, other than staged ones. */
    private final LostWrites losses = new LostWrites();
    /**
     * Staged mutations held locally while a transactional {@code TxLeaseFence} is active so
     * {@link #discard()} drops them cleanly without touching any {@link BufferedMutator}.
     */
    private final List<StagedBatch> staged = new ArrayList<>();

    HBaseCellWriter(final HBaseStore store, final WriterOptions options) {
        this(store, options, params -> {
            try {
                return store.connection().getBufferedMutator(params);
            } catch (final IOException e) {
                throw new RyaDAOException(e);
            }
        });
    }

    HBaseCellWriter(final HBaseStore store, final WriterOptions options,
            final Function<BufferedMutatorParams, BufferedMutator> opener) {
        this.store = store;
        this.options = options;
        this.opener = opener;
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
    public synchronized TableWriter table(final String table) {
        return tables.computeIfAbsent(table, Writer::new);
    }

    /**
     * Drops every table's buffer with what it still holds. The mutators are not closed, as that would
     * send it; they own nothing that needs closing.
     */
    private void failed(final Exception e) {
        losses.lost(e);
        staged.clear();
        for (final Writer w : tables.values()) {
            w.buffer = null;
        }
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
            flushMutators();
        } catch (final RuntimeException | Error e) {
            discard();
            throw e;
        } finally {
            if (trace != null) {
                trace.flushed(System.nanoTime() - t0);
            }
        }
    }

    private void flushStaged() {
        final int total = staged.size();
        int idx = 0;
        while (idx < total) {
            org.tripatha.store.tx.TxLeaseFence.checkBeforeWrite();
            int count = 0;
            try {
                while (idx < total && count < FENCED_FLUSH_CHUNK) {
                    final StagedBatch sb = staged.get(idx++);
                    sb.writer().buffer().mutator().mutate(sb.mutations());
                    count += sb.mutations().size();
                }
            } catch (final IOException | RuntimeException e) {
                failed(e);
                throw e instanceof RyaDAOException r ? r : new RyaDAOException(e);
            }
            flushMutators();
        }
        staged.clear();
    }

    /** Sends every table's buffer. If any of it fails, all of it counts as lost. */
    private void flushMutators() {
        try {
            sendBuffers();
        } catch (final InterruptedException e) {
            failed(e);
            Thread.currentThread().interrupt();
            throw new RyaDAOException(e);
        } catch (final IOException | RuntimeException e) {
            failed(e);
            throw e instanceof RyaDAOException r ? r : new RyaDAOException(e);
        }
        losses.confirmed();
    }

    private void sendBuffers() throws IOException, InterruptedException {
        final List<Buffer> buffers = new ArrayList<>(tables.size());
        for (final Writer w : tables.values()) {
            if (w.buffer != null) {
                buffers.add(w.buffer);
            }
        }
        if (buffers.size() == 1) {
            buffers.get(0).flushAndCheck();
        } else if (!buffers.isEmpty()) {
            final List<Future<?>> flushes = new ArrayList<>(buffers.size());
            for (final Buffer b : buffers) {
                flushes.add(HBaseStore.POOL.submit(() -> {
                    b.flushAndCheck();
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
    public synchronized void close() {
        try {
            flush();
        } finally {
            RyaDAOException failure = null;
            for (final Writer w : tables.values()) {
                if (w.buffer == null) {
                    continue;
                }
                try {
                    w.buffer.mutator().close();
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

    /** A mutator, and the error of a buffer it sent on its own. */
    private record Buffer(BufferedMutator mutator, AtomicReference<RetriesExhaustedWithDetailsException> asyncError) {
        void flushAndCheck() throws IOException {
            mutator.flush();
            checkAsyncError();
        }

        void checkAsyncError() {
            final RetriesExhaustedWithDetailsException err = asyncError.getAndSet(null);
            if (err != null) {
                throw new RyaDAOException(err);
            }
        }
    }

    /** One table. */
    private final class Writer implements TableWriter {
        private final String table;
        /** Null until the first write, and after a failure. */
        private Buffer buffer;
        /** Looked up on the first counter delta, so tables without counters never read their descriptor. */
        private HBaseStore.CounterMode counterMode;

        private HBaseStore.CounterMode counterMode() {
            if (counterMode == null) {
                counterMode = store.counterMode(table);
            }
            return counterMode;
        }

        Writer(final String table) {
            this.table = table;
        }

        private Buffer buffer() {
            if (buffer == null) {
                final AtomicReference<RetriesExhaustedWithDetailsException> asyncError = new AtomicReference<>();
                buffer = new Buffer(opener.apply(params(TableName.valueOf(table), options, asyncError)), asyncError);
            }
            return buffer;
        }

        @Override
        public void write(final RowMutation m) {
            synchronized (HBaseCellWriter.this) {
                doWrite(m);
            }
        }

        private void doWrite(final RowMutation m) {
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
            losses.beforeWrite();
            try {
                final Buffer current = buffer();
                current.checkAsyncError();
                current.mutator().mutate(out);
            } catch (final RyaDAOException e) {
                failed(e);
                throw e;
            } catch (final IOException e) {
                failed(e);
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
