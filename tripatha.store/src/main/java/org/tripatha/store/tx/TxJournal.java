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
package org.tripatha.store.tx;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.Durability;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.WriterOptions;

/**
 * Storage-backed Write-Ahead Commit Journal in {@code <prefix>txlog} (Level 2, JanusGraph-style).
 *
 * <p>Each committed transaction writes one durable {@code COMMITTED} record under row
 * {@code tx:<txId>} before applying mutations to {@code spo}, {@code po}, {@code osp},
 * {@code graphs}, {@code eval}, and secondary indexes. Once applied and flushed, the journal row
 * is deleted. If the process crashes mid-apply, recovery replays any surviving {@code COMMITTED}
 * records idempotently so all tables and indexes converge.
 */
public final class TxJournal {
    private static final Logger log = LoggerFactory.getLogger(TxJournal.class);

    private static final byte STATUS_COMMITTED = 1;
    private static final int HEADER_BYTES = 1 + Long.BYTES + Long.BYTES;
    private static final byte[] TX_PREFIX = "tx:".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CF = "j".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CQ = "entry".getBytes(StandardCharsets.UTF_8);
    private static final ScanSpec JOURNAL_SCAN = ScanSpec.builder(Auths.NONE).column(CF, CQ).build();
    private static final WriterOptions JOURNAL_WRITER = new WriterOptions(
            WriterOptions.DEFAULT.maxMemoryBytes(), WriterOptions.DEFAULT.maxLatencyMs(),
            WriterOptions.DEFAULT.timeoutMs(), 1, Durability.SYNC);

    private final Store store;
    private final String txLogTable;

    public TxJournal(final Store store, final String txLogTable) {
        this.store = store;
        this.txLogTable = txLogTable;
    }

    /** A surviving committed journal entry awaiting crash replay. */
    public record PendingEntry(String txId, long createdAtMs, long leaseExpiresAtMs, TxBatch batch) {
    }

    /**
     * Atomically persists {@code batch} as {@code COMMITTED} in {@code <prefix>txlog}. This is the
     * durability commit point of the transaction.
     */
    public void writeCommitted(final TxBatch batch, final long leaseMs) {
        final long now = System.currentTimeMillis();
        writeCommittedAt(batch, now, now + leaseMs);
    }

    /** Persists a {@code COMMITTED} entry with explicit timestamps (also used by crash-recovery tests). */
    public void writeCommittedAt(final TxBatch batch, final long createdAtMs, final long leaseExpiresAtMs) {
        final byte[] serialized = TxSerializer.serialize(batch);
        final byte[] payload = ByteBuffer.allocate(HEADER_BYTES + serialized.length)
                .put(STATUS_COMMITTED)
                .putLong(createdAtMs)
                .putLong(leaseExpiresAtMs)
                .put(serialized)
                .array();
        final byte[] row = txRow(batch.txId());
        if (!store.compareAndSet(txLogTable, row, CF, CQ, null, payload)) {
            throw new RyaDAOException("Duplicate transaction journal entry for " + batch.txId());
        }
    }

    /** Removes a completed transaction record after all tables have been flushed. */
    public void markComplete(final String txId) {
        store.deleteVisible(txLogTable, List.of(KeyRange.row(txRow(txId))), JOURNAL_SCAN, JOURNAL_WRITER);
    }

    /** Lists pending {@code COMMITTED} entries in {@code <prefix>txlog}. */
    public List<PendingEntry> listPending(final boolean onlyExpired, final long nowMs) {
        final List<PendingEntry> out = new ArrayList<>();
        try (CellScanner cells = store.scan(txLogTable, KeyRange.prefix(TX_PREFIX), JOURNAL_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] val = cell.value();
                if (val == null || val.length <= HEADER_BYTES || val[0] != STATUS_COMMITTED) {
                    continue;
                }
                final ByteBuffer buf = ByteBuffer.wrap(val);
                buf.get(); // status
                final long createdAt = buf.getLong();
                final long expiresAt = buf.getLong();
                if (onlyExpired && expiresAt >= nowMs) {
                    continue;
                }
                final byte[] payload = Arrays.copyOfRange(val, HEADER_BYTES, val.length);
                final TxBatch batch = TxSerializer.deserialize(payload);
                out.add(new PendingEntry(batch.txId(), createdAt, expiresAt, batch));
            }
        }
        return out;
    }

    /**
     * Replays pending committed entries using {@code applier} and deletes each entry once its
     * replay has flushed. Returns the number of recovered transactions.
     */
    public int recover(final java.util.function.Consumer<TxBatch> applier, final boolean onlyExpired) {
        final List<PendingEntry> pending = listPending(onlyExpired, System.currentTimeMillis());
        int recovered = 0;
        for (final PendingEntry entry : pending) {
            log.warn("Recovering uncommitted/incomplete journaled transaction {} ({} operations)",
                    entry.txId(), entry.batch().entries().size());
            applier.accept(entry.batch());
            markComplete(entry.txId());
            recovered++;
        }
        return recovered;
    }

    private static byte[] txRow(final String txId) {
        return ("tx:" + txId).getBytes(StandardCharsets.UTF_8);
    }
}
