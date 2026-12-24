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
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.Durability;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.WriterOptions;

/**
 * Storage-backed Write-Ahead Commit Journal in {@code <prefix>txlog} (Level 2, JanusGraph-style).
 *
 * <p>Each committed transaction writes one durable {@code COMMITTED} record under row
 * {@code tx:<txId>} (family {@code j}, qualifier {@code entry}) before applying mutations to
 * {@code spo}, {@code po}, {@code osp}, {@code graphs}, {@code eval}, and secondary indexes. While
 * applying a long-running commit, heartbeat renewals advance an 8-byte {@code lease} column on the
 * same row so neither lock takeover nor background recovery treats a live writer as expired. Once
 * applied and flushed, the entire journal row is deleted. If the process crashes mid-apply,
 * recovery acquires exclusive recovery leases on all affected scopes, re-verifies that the journal
 * record still exists under lock, replays pending records oldest-first while advancing optimistic
 * version counters, and deletes each entry before releasing locks so a later commit can never be
 * clobbered by a delayed replay.
 *
 * <p>A large entry is stored in two parts. Every consistent read and every commit reads the entries
 * of all running commits to learn which scopes they touch, and would read megabytes for a commit
 * that writes thousands of statements. So an entry above {@link #inlineBytes} keeps only its
 * <em>head</em> there (id, labels, scopes and versions: {@link TxSerializer#serializeHead}), and
 * its <em>body</em>, the whole entry, goes to a row of its own, {@code txb:<txId>}, written first.
 * A head therefore always has its body, and the head alone still marks the commit as started, as
 * the entry does. The body is deleted after the head is cleared. One left behind by a crash
 * between the two writes belongs to no entry, and {@link #recover} deletes it once it is
 * {@link #ORPHAN_BODY_AGE_MS} old, far longer than a commit may take between writing its body and
 * its head. Versions before 1.2.17 don't know heads: they leave them alone and treat every lock
 * holder as busy while one is there.
 */
public final class TxJournal {
    private static final Logger log = LoggerFactory.getLogger(TxJournal.class);

    static final long DEFAULT_RECOVERY_LEASE_MS = 30_000L;
    /** Starts the id under which a recovery holds its locks. */
    static final String RECOVERY_ID_PREFIX = "recover:";

    private static final byte STATUS_COMMITTED = 1;
    private static final int HEADER_BYTES = 1 + Long.BYTES + Long.BYTES;
    static final byte[] TX_PREFIX = "tx:".getBytes(StandardCharsets.UTF_8);
    private static final byte[] TX_SLOT_PREFIX = "tx:s:".getBytes(StandardCharsets.UTF_8);
    private static final int JOURNAL_SLOT_COUNT = 32;
    private static final byte[][] JOURNAL_SLOT_ROWS = new byte[JOURNAL_SLOT_COUNT][];
    static {
        for (int i = 0; i < JOURNAL_SLOT_COUNT; i++) {
            JOURNAL_SLOT_ROWS[i] = String.format("tx:s:%02d", i).getBytes(StandardCharsets.UTF_8);
        }
    }
    /** Starts the row of a large entry's body; not under {@link #TX_PREFIX}, so that journal scans skip it. */
    static final byte[] BODY_PREFIX = "txb:".getBytes(StandardCharsets.UTF_8);
    /** When a body was written, in a column of its own: finding old ones doesn't read them. */
    static final byte[] CQ_CREATED = "created".getBytes(StandardCharsets.UTF_8);
    /** The age at which a body without an entry is deleted. */
    public static final long ORPHAN_BODY_AGE_MS = 3_600_000L;
    /** How often one process looks for such bodies. */
    private static final long ORPHAN_BODY_CHECK_MS = 600_000L;
    /**
     * The largest serialized entry stored in one piece (16 KiB, about a hundred statements).
     * {@code -Dtripatha.test.txJournalInline=0} splits every entry, to run the tests that way.
     */
    static final int DEFAULT_INLINE_BYTES = Integer.getInteger("tripatha.test.txJournalInline", 16 * 1024);
    private static final byte[] EMPTY = new byte[0];
    static final byte[] CF = "j".getBytes(StandardCharsets.UTF_8);
    static final byte[] CQ_ENTRY = "entry".getBytes(StandardCharsets.UTF_8);
    static final byte[] CQ_LEASE = "lease".getBytes(StandardCharsets.UTF_8);
    static final byte[] CQ_MIN_TS = "mints".getBytes(StandardCharsets.UTF_8);
    private static final String DELETED_PREFIX = "del:";
    private static final byte[] DELETED_CF = "d".getBytes(StandardCharsets.UTF_8);
    private static final byte[] DELETED_CQ = "ts".getBytes(StandardCharsets.UTF_8);
    private static final ScanSpec DELETED_SCAN = ScanSpec.builder(Auths.NONE).column(DELETED_CF, DELETED_CQ).build();
    private static final byte[] FAILED_CF = "f".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FAILED_CQ_ENTRY = "entry".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FAILED_CQ_ERROR = "error".getBytes(StandardCharsets.UTF_8);
    private static final ScanSpec JOURNAL_FAMILY_SCAN = ScanSpec.builder(Auths.NONE).family(CF).build();
    private static final ScanSpec ENTRY_COL_SCAN = ScanSpec.builder(Auths.NONE).column(CF, CQ_ENTRY).build();
    private static final ScanSpec FAILED_ENTRY_SCAN = ScanSpec.builder(Auths.NONE).column(FAILED_CF, FAILED_CQ_ENTRY).build();
    private static final ScanSpec LEASE_COL_SCAN = ScanSpec.builder(Auths.NONE).column(CF, CQ_LEASE).build();
    private static final ScanSpec MIN_TS_COL_SCAN = ScanSpec.builder(Auths.NONE).column(CF, CQ_MIN_TS).build();
    private static final ScanSpec CREATED_COL_SCAN = ScanSpec.builder(Auths.NONE).column(CF, CQ_CREATED).build();
    private static final WriterOptions JOURNAL_WRITER = new WriterOptions(
            WriterOptions.DEFAULT.maxMemoryBytes(), WriterOptions.DEFAULT.maxLatencyMs(),
            WriterOptions.DEFAULT.timeoutMs(), 1, Durability.SYNC);

    private record SlotClaim(byte[] row, byte[] payload, boolean fixedSlot) {
    }

    private final Store store;
    private final String txLogTable;
    private final TxLockManager locks;
    private final ConcurrentHashMap<String, SlotClaim> activeClaims = new ConcurrentHashMap<>();
    private volatile int inlineBytes = DEFAULT_INLINE_BYTES;
    private volatile long lastOrphanBodyCheckMs;

    public TxJournal(final Store store, final String txLogTable) {
        this(store, txLogTable, new TxLockManager(store, txLogTable));
    }

    public TxJournal(final Store store, final String txLogTable, final TxLockManager locks) {
        this.store = store;
        this.txLogTable = txLogTable;
        this.locks = locks;
    }

    /**
     * A surviving committed journal entry awaiting crash replay.
     *
     * @param batch the entry; of a large one read without its body, only the id, labels, scopes
     *        and versions ({@code headOnly}): {@link #getPending} gives the operations too
     * @param headOnly whether {@code batch} lacks the operations: such a batch must not be applied
     * @param operations how many operations the entry has
     */
    public record PendingEntry(String txId, long createdAtMs, long leaseExpiresAtMs, TxBatch batch,
            boolean headOnly, int operations) {
        public PendingEntry(final String txId, final long createdAtMs, final long leaseExpiresAtMs,
                final TxBatch batch) {
            this(txId, createdAtMs, leaseExpiresAtMs, batch, false, batch.entries().size());
        }
    }

    /** Sets the largest entry stored in one piece; for tests. */
    public void setInlineBytesForTest(final int bytes) {
        this.inlineBytes = bytes;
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
        final byte[] whole = TxSerializer.serialize(batch);
        // Only with its scopes written out: a head has no operations to infer them from.
        final boolean split = whole.length > inlineBytes && !batch.lockScopes().isEmpty()
                && !batch.bumpScopes().isEmpty();
        if (split) {
            // First, and durably: from the moment its head is there, the entry must be replayable.
            writeBody(batch.txId(), whole);
        }
        final byte[] serialized = split ? TxSerializer.serializeHead(batch) : whole;
        final byte[] payload = ByteBuffer.allocate(HEADER_BYTES + serialized.length)
                .put(STATUS_COMMITTED)
                .putLong(createdAtMs)
                .putLong(leaseExpiresAtMs)
                .put(serialized)
                .array();
        // Fast path: claim one of the 32 bounded fixed slots (tx:s:00..tx:s:31) reset to EMPTY on
        // completion so normal commits never accumulate delete tombstones under tx: on LSM stores.
        final int start = Math.floorMod(batch.txId().hashCode(), JOURNAL_SLOT_COUNT);
        for (int i = 0; i < JOURNAL_SLOT_COUNT; i++) {
            final byte[] row = JOURNAL_SLOT_ROWS[(start + i) % JOURNAL_SLOT_COUNT];
            if (store.compareAndSet(txLogTable, row, CF, CQ_ENTRY, EMPTY, payload)
                    || store.compareAndSet(txLogTable, row, CF, CQ_ENTRY, null, payload)) {
                activeClaims.put(batch.txId(), new SlotClaim(row, payload, true));
                return;
            }
        }
        // Overflow (> JOURNAL_SLOT_COUNT simultaneous live commits): dedicated tx:<txId> row.
        final byte[] row = txRow(batch.txId());
        if (!store.compareAndSet(txLogTable, row, CF, CQ_ENTRY, null, payload)) {
            throw new RyaDAOException("Duplicate transaction journal entry for " + batch.txId());
        }
        activeClaims.put(batch.txId(), new SlotClaim(row, payload, false));
    }

    private static byte[] bodyRow(final String txId) {
        return ("txb:" + txId).getBytes(StandardCharsets.UTF_8);
    }

    private void writeBody(final String txId, final byte[] whole) {
        // The time of this write, not the entry's: it says how long the body may be without a head.
        final long nowMs = System.currentTimeMillis();
        try (CellWriter writer = store.newWriter(JOURNAL_WRITER)) {
            writer.table(txLogTable).write(new RowMutation(bodyRow(txId))
                    .put(CF, CQ_CREATED, EMPTY, ByteBuffer.allocate(Long.BYTES).putLong(nowMs).array())
                    .put(CF, CQ_ENTRY, EMPTY, whole));
            writer.flush();
        }
    }

    /** The whole entry of a head, or {@code null} if its body is not there. */
    private TxBatch readBody(final String txId) {
        try (CellScanner cells = store.scan(txLogTable, KeyRange.row(bodyRow(txId)), ENTRY_COL_SCAN)) {
            if (!cells.hasNext()) {
                return null;
            }
            final TxBatch batch = TxSerializer.deserialize(cells.next().value());
            if (!txId.equals(batch.txId())) {
                throw new RyaDAOException("The body of journal entry " + txId + " belongs to " + batch.txId());
            }
            return batch;
        }
    }

    /** Deletes a body, after its head was cleared. Left behind if this fails: {@link #recover} removes it. */
    private void deleteBody(final String txId) {
        try (CellWriter writer = store.newWriter(JOURNAL_WRITER)) {
            writer.table(txLogTable).write(new RowMutation(bodyRow(txId))
                    .delete(CF, CQ_ENTRY, EMPTY).delete(CF, CQ_CREATED, EMPTY));
            writer.flush();
        } catch (final RuntimeException e) {
            log.warn("Could not delete the body of completed journal entry {}; it is removed later: {}", txId,
                    e.toString());
        }
    }

    /** The transactions whose bodies are stored: those of the large entries, and any a crash left. */
    public List<String> bodyIds() {
        final List<String> ids = new ArrayList<>();
        try (CellScanner cells = store.scan(txLogTable, KeyRange.prefix(BODY_PREFIX), CREATED_COL_SCAN)) {
            while (cells.hasNext()) {
                final byte[] row = cells.next().row();
                ids.add(new String(row, BODY_PREFIX.length, row.length - BODY_PREFIX.length, StandardCharsets.UTF_8));
            }
        }
        return ids;
    }

    /** Whether a journal cell holds the head of a large entry. */
    private static boolean holdsHead(final byte[] cell) {
        return cell != null && cell.length > HEADER_BYTES && cell[HEADER_BYTES] == TxSerializer.HEAD_VERSION;
    }

    /**
     * Deletes the bodies that no entry refers to and that are {@link #ORPHAN_BODY_AGE_MS} old: a
     * crash left them, before their head was written or after it was cleared. Looked for every
     * {@link #ORPHAN_BODY_CHECK_MS} at most; {@code force} looks now.
     *
     * @return how many were deleted
     */
    public int deleteOrphanBodies(final long nowMs, final boolean force) {
        if (!force && nowMs - lastOrphanBodyCheckMs < ORPHAN_BODY_CHECK_MS) {
            return 0;
        }
        lastOrphanBodyCheckMs = nowMs;
        final List<String> old = new ArrayList<>();
        try (CellScanner cells = store.scan(txLogTable, KeyRange.prefix(BODY_PREFIX), CREATED_COL_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] created = cell.value();
                if (created != null && created.length == Long.BYTES
                        && ByteBuffer.wrap(created).getLong() <= nowMs - ORPHAN_BODY_AGE_MS) {
                    old.add(new String(cell.row(), BODY_PREFIX.length, cell.row().length - BODY_PREFIX.length,
                            StandardCharsets.UTF_8));
                }
            }
        }
        if (old.isEmpty()) {
            return 0;
        }
        // Read after the bodies: a head written since then has a body younger than these.
        final Set<String> live = new java.util.HashSet<>();
        for (final PendingEntry e : scanPending(KeyRange.prefix(TX_PREFIX), false, 0L)) {
            live.add(e.txId());
        }
        int deleted = 0;
        for (final String txId : old) {
            if (!live.contains(txId)) {
                log.warn("Deleting the body of journal entry {}, which no entry refers to", txId);
                deleteBody(txId);
                deleted++;
            }
        }
        return deleted;
    }

    /**
     * Extends the lease expiry of a live committed journal row via a CAS on column
     * {@code (j, lease)} (encoding {@code newExpiresAtMs + txId} so reused fixed slots never
     * inherit a prior transaction's lease renewal) without rewriting the serialized batch payload.
     */
    public void renewLease(final String txId, final long newExpiresAtMs) {
        final SlotClaim claim = findSlotClaim(txId);
        if (claim == null) {
            return;
        }
        final byte[] row = claim.row();
        byte[] current = null;
        try (CellScanner cells = store.scan(txLogTable, KeyRange.row(row), LEASE_COL_SCAN)) {
            if (cells.hasNext()) {
                current = cells.next().value();
            }
        }
        final long existingForTx = decodeLeaseForTx(current, txId);
        if (existingForTx >= newExpiresAtMs) {
            return;
        }
        final byte[] next = encodeTimestampForTx(newExpiresAtMs, txId);
        store.compareAndSet(txLogTable, row, CF, CQ_LEASE, current, next);
    }

    /**
     * Durably raises the minimum {@link TxBatch.Add} timestamp floor recorded on {@code txId}'s
     * journal row to at least {@code minTs}. Called only when a transactional {@code CLEAR}/{@code DROP}
     * deletes a cell at or above the batch's planned timestamp (clock skew or recovery) so even a
     * crash before the subsequent {@code Add}s flush cannot lose them on the next recovery attempt.
     */
    public void recordMinAddTimestamp(final String txId, final long minTs) {
        if (txId == null || txId.isEmpty() || minTs == Long.MIN_VALUE) {
            return;
        }
        final SlotClaim claim = findSlotClaim(txId);
        if (claim == null) {
            return;
        }
        final byte[] row = claim.row();
        for (int attempt = 0; attempt < 3; attempt++) {
            byte[] current = null;
            try (CellScanner cells = store.scan(txLogTable, KeyRange.row(row), MIN_TS_COL_SCAN)) {
                if (cells.hasNext()) {
                    current = cells.next().value();
                }
            }
            if (decodeMinTsForTx(current, txId) >= minTs) {
                return;
            }
            if (store.compareAndSet(txLogTable, row, CF, CQ_MIN_TS, current, encodeTimestampForTx(minTs, txId))) {
                return;
            }
        }
    }

    /**
     * Advances and durably records a strictly greater {@link TxBatch.Add} timestamp floor for a
     * recovery replay of {@code txId}. On Accumulo and HBase, {@code Delete(ts)} beats {@code Put(ts)}
     * on a timestamp tie; persisting a monotonically advancing floor before every replay guarantees
     * that re-inserted cells strictly outrank tombstones written by earlier attempts (even across
     * multiple consecutive crashes between {@code CLEAR} and {@code INSERT}).
     */
    private long advanceRecoveryMinAddTimestamp(final String txId, final TxBatch batch) {
        if (batch.maxAddTimestamp() == Long.MIN_VALUE) {
            return Long.MIN_VALUE;
        }
        final long batchMax = Math.max(batch.maxAddTimestamp(), maxDeletedTimestamp(batch.addedGraphs()));
        final SlotClaim claim = findSlotClaim(txId);
        if (claim == null) {
            return Math.max(System.currentTimeMillis(), batchMax + 1L);
        }
        final byte[] row = claim.row();
        for (int attempt = 0; attempt < 3; attempt++) {
            byte[] current = null;
            try (CellScanner cells = store.scan(txLogTable, KeyRange.row(row), MIN_TS_COL_SCAN)) {
                if (cells.hasNext()) {
                    current = cells.next().value();
                }
            }
            final long existing = decodeMinTsForTx(current, txId);
            final long base = Math.max(batchMax, existing);
            final long next = Math.max(System.currentTimeMillis(), base + 1L);
            if (store.compareAndSet(txLogTable, row, CF, CQ_MIN_TS, current, encodeTimestampForTx(next, txId))) {
                return next;
            }
        }
        return Math.max(System.currentTimeMillis(), batchMax + 1L);
    }

    /**
     * The write that records {@code timestamp} as deleted in a graph ({@code null}: the default
     * graph), or in every graph when {@code everyGraph}. On Accumulo and HBase a delete hides every
     * version of its cell up to its timestamp, also one written afterwards, so a later commit from
     * a server whose clock is behind must know it (see {@link #maxDeletedTimestamp}).
     *
     * <p>The cell carries the timestamp it records, so the highest one wins without a
     * compare-and-set, whatever the order in which commits write theirs.
     */
    public static RowMutation deletedMark(final RyaIRI graph, final boolean everyGraph, final long timestamp) {
        return new RowMutation(deletedRow(graph, everyGraph)).put(DELETED_CF, DELETED_CQ, EMPTY, timestamp,
                ByteBuffer.allocate(Long.BYTES).putLong(timestamp).array());
    }

    private static byte[] deletedRow(final RyaIRI graph, final boolean everyGraph) {
        final String suffix = everyGraph ? "all" : graph == null ? "default" : "g:" + graph.getData();
        return (DELETED_PREFIX + suffix).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * The highest timestamp that commits have deleted in these graphs ({@code null}: the default
     * graph), or {@link Long#MIN_VALUE}. New cells there must be stamped above it. Read it with the
     * commit's locks held, so that no other commit is deleting there.
     */
    public long maxDeletedTimestamp(final Set<RyaIRI> graphs) {
        if (graphs.isEmpty() || !store.tables().exists(txLogTable)) {
            return Long.MIN_VALUE;
        }
        final List<KeyRange> rows = new ArrayList<>(graphs.size() + 1);
        rows.add(KeyRange.row(deletedRow(null, true)));
        for (final RyaIRI graph : graphs) {
            rows.add(KeyRange.row(deletedRow(graph, false)));
        }
        long max = Long.MIN_VALUE;
        try (CellScanner cells = store.batchScan(txLogTable, rows, DELETED_SCAN)) {
            while (cells.hasNext()) {
                final byte[] value = cells.next().value();
                if (value.length == Long.BYTES) {
                    max = Math.max(max, ByteBuffer.wrap(value).getLong());
                }
            }
        }
        return max;
    }

    private static byte[] encodeTimestampForTx(final long value, final String txId) {
        final byte[] idBytes = txId.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(Long.BYTES + idBytes.length)
                .putLong(value)
                .put(idBytes)
                .array();
    }

    private static long decodeMinTsForTx(final byte[] val, final String txId) {
        if (val == null || val.length <= Long.BYTES) {
            return Long.MIN_VALUE;
        }
        final String owner = new String(Arrays.copyOfRange(val, Long.BYTES, val.length),
                StandardCharsets.UTF_8);
        if (!txId.equals(owner)) {
            return Long.MIN_VALUE;
        }
        return ByteBuffer.wrap(val, 0, Long.BYTES).getLong();
    }

    /**
     * Marks a completed transaction record done after flush: fixed journal slots are reset to
     * {@code EMPTY} via ABA-safe CAS (zero delete tombstones), while overflow/legacy
     * {@code tx:<txId>} rows are deleted.
     */
    public void markComplete(final String txId) {
        final SlotClaim local = activeClaims.remove(txId);
        final SlotClaim found = local != null ? local : scanSlotClaim(txId);
        if (found == null) {
            return;
        }
        if (found.fixedSlot()) {
            store.compareAndSet(txLogTable, found.row(), CF, CQ_ENTRY, found.payload(), EMPTY);
        } else {
            store.deleteVisible(txLogTable, List.of(KeyRange.row(found.row())), JOURNAL_FAMILY_SCAN, JOURNAL_WRITER);
        }
        if (holdsHead(found.payload())) {
            // After the head: a head must never be without its body.
            deleteBody(txId);
        }
    }

    /**
     * Reads one specific pending {@code COMMITTED} entry by transaction id, with its operations, or
     * {@code null} if absent.
     *
     * @throws RyaDAOException if the entry is there and its body is not: it cannot be replayed
     */
    public PendingEntry getPending(final String txId) {
        final PendingEntry found = peekPending(txId);
        if (found == null || !found.headOnly()) {
            return found;
        }
        final TxBatch whole = readBody(txId);
        if (whole != null) {
            return new PendingEntry(txId, found.createdAtMs(), found.leaseExpiresAtMs(), whole);
        }
        // Its commit may have completed meanwhile: the head is cleared before the body is deleted.
        if (peekPending(txId) == null) {
            return null;
        }
        throw new RyaDAOException("Journal entry " + txId + " has lost its body (row txb:" + txId + " of "
                + txLogTable + "): it cannot be replayed, and its scopes stay locked until it is removed");
    }

    /** As {@link #getPending}, without the operations of a large entry ({@link PendingEntry#headOnly}). */
    PendingEntry peekPending(final String txId) {
        if (txId == null || txId.isEmpty()) {
            return null;
        }
        final SlotClaim local = activeClaims.get(txId);
        if (local != null) {
            final List<PendingEntry> entries = scanPending(KeyRange.row(local.row()), false, 0L);
            for (final PendingEntry e : entries) {
                if (txId.equals(e.txId())) {
                    return e;
                }
            }
        }
        // Check legacy/overflow direct row first, then bounded fixed slots.
        final List<PendingEntry> direct = scanPending(KeyRange.row(txRow(txId)), false, 0L);
        if (!direct.isEmpty()) {
            return direct.get(0);
        }
        for (final PendingEntry e : scanPending(KeyRange.prefix(TX_SLOT_PREFIX), false, 0L)) {
            if (txId.equals(e.txId())) {
                return e;
            }
        }
        return null;
    }

    /** Returns {@code true} if {@code tx:<txId>} still exists as {@code COMMITTED} in {@code <prefix>txlog}. */
    public boolean hasPending(final String txId) {
        return peekPending(txId) != null;
    }

    /**
     * Lists pending {@code COMMITTED} entries in {@code <prefix>txlog}, ordered oldest-first; large
     * ones without their operations ({@link PendingEntry#headOnly}).
     */
    public List<PendingEntry> listPending(final boolean onlyExpired, final long nowMs) {
        final List<PendingEntry> out = scanPending(KeyRange.prefix(TX_PREFIX), onlyExpired, nowMs);
        out.sort(Comparator.comparingLong(PendingEntry::createdAtMs).thenComparing(PendingEntry::txId));
        return out;
    }

    /**
     * Replays pending committed entries oldest-first under exclusive recovery locks, advancing
     * optimistic version counters and deleting each entry before releasing locks.
     */
    public int recover(final java.util.function.Consumer<TxBatch> applier, final boolean onlyExpired) {
        return recover(applier, onlyExpired, DEFAULT_RECOVERY_LEASE_MS);
    }

    /**
     * Replays pending committed entries oldest-first under exclusive recovery locks using
     * {@code leaseMs} as the recovery lease TTL. Returns the number of recovered transactions.
     */
    public int recover(final java.util.function.Consumer<TxBatch> applier, final boolean onlyExpired,
            final long leaseMs) {
        final long nowMs = System.currentTimeMillis();
        try {
            deleteOrphanBodies(nowMs, false);
        } catch (final RuntimeException e) {
            log.warn("Could not look for journal bodies without an entry: {}", e.toString());
        }
        final List<PendingEntry> pending = listPending(onlyExpired, nowMs);
        int recovered = 0;
        for (final PendingEntry entry : pending) {
            if (recoverEntry(entry, applier, onlyExpired, leaseMs)) {
                recovered++;
            }
        }
        return recovered;
    }

    /**
     * Recovers a single pending transaction under exclusive leases on all of its affected scopes.
     *
     * <p>Protocol:
     * <ol>
     *   <li>Acquire recovery leases on {@code effectiveLockScopes ∪ effectiveBumpScopes} and start
     *       background renewal. If any scope is held by a live non-target transaction, skip safely.</li>
     *   <li>Re-read {@code tx:<txId>} while holding leases; if already completed by another
     *       thread/node, release leases without replaying (eliminates TOCTOU races).</li>
     *   <li>Verify recorded {@code preCommitVersions}: if all/some bump scopes already advanced to
     *       {@code pre + 1}, the apply already flushed before the crash and only remaining version
     *       bumps + cleanup are needed; if any scope advanced past {@code pre + 1}, refuse to
     *       overwrite newer commits.</li>
     *   <li>Otherwise replay {@code applier} under {@link TxLeaseFence}, verify recovery leases
     *       are still held, advance {@code bumpScopes}, delete {@code tx:<txId>}, and release.</li>
     * </ol>
     *
     * @return {@code true} if this call recovered and completed the entry, {@code false} if it was
     *         not yet expired, actively locked by another live writer, or already completed
     */
    public boolean recoverEntry(final PendingEntry candidate, final java.util.function.Consumer<TxBatch> applier,
            final boolean onlyExpired, final long leaseMs) {
        if (candidate == null) {
            return false;
        }
        if (onlyExpired && candidate.leaseExpiresAtMs() >= System.currentTimeMillis()) {
            return false;
        }
        final Set<String> lockScopes = candidate.batch().effectiveLockScopes();
        final Set<String> bumpScopes = candidate.batch().effectiveBumpScopes();
        final Set<String> allScopes = new LinkedHashSet<>();
        for (final String s : lockScopes) {
            if (!TxLockManager.isAnyWriteScope(s)) {
                allScopes.add(s);
            }
        }
        for (final String s : bumpScopes) {
            if (!TxLockManager.isAnyWriteScope(s)) {
                allScopes.add(s);
            }
        }

        final String recoveryTxId = RECOVERY_ID_PREFIX + candidate.txId() + ":" + UUID.randomUUID();
        final TxLockManager.HeldLeases held = allScopes.isEmpty() ? null
                : locks.acquireRecoveryLeases(recoveryTxId, candidate.txId(), allScopes, leaseMs, onlyExpired);
        if (!allScopes.isEmpty() && held == null) {
            log.debug("Deferring recovery of transaction {}: one or more scopes are actively locked",
                    candidate.txId());
            return false;
        }
        if (held != null) {
            held.startRenewal();
        }
        try {
            // Re-verify under exclusive lock that this journal entry still exists (TOCTOU barrier).
            final PendingEntry fresh = getPending(candidate.txId());
            if (fresh == null) {
                return false;
            }
            if (onlyExpired && fresh.leaseExpiresAtMs() >= System.currentTimeMillis()) {
                return false;
            }
            if (fresh.headOnly()) {
                throw new IllegalStateException("Journal entry " + fresh.txId() + " was read without its operations");
            }

            final Map<String, Long> pre = fresh.batch().preCommitVersions();
            final VersionState versionState = inspectPreCommitVersions(pre);
            switch (versionState) {
                case SUPERSEDED -> {
                    log.error("Refusing to replay superseded journaled transaction {}: scope versions already advanced past pre-commit + 1",
                            fresh.txId());
                    if (held != null) {
                        held.assertHeld();
                    }
                    markComplete(fresh.txId());
                    return false;
                }
                case ALREADY_APPLIED -> {
                    log.warn("Finishing version bumps for already-applied journaled transaction {}", fresh.txId());
                    if (held != null) {
                        held.assertHeld();
                    }
                    if (!bumpScopes.isEmpty()) {
                        locks.bumpVersionsAtLeast(pre, bumpScopes);
                    }
                    if (held != null) {
                        held.assertHeld();
                    }
                    markComplete(fresh.txId());
                    return true;
                }
                case NEEDS_REPLAY -> {
                    log.warn("Recovering incomplete journaled transaction {} ({} operations)",
                            fresh.txId(), fresh.batch().entries().size());
                    if (held != null) {
                        held.assertHeld();
                    }
                    final long recoveryMinTs = advanceRecoveryMinAddTimestamp(fresh.txId(), fresh.batch());
                    final TxBatch replayBatch = fresh.batch().withMinAddTimestamp(recoveryMinTs);
                    try (TxLeaseFence.Guard ignored = held == null ? () -> {} : TxLeaseFence.attach(held)) {
                        applier.accept(replayBatch);
                    } catch (final RuntimeException err) {
                        if (isPermanentFailure(err) && fresh.leaseExpiresAtMs() < System.currentTimeMillis()) {
                            quarantine(fresh.txId(), err);
                            return false;
                        }
                        throw err;
                    }
                    if (held != null) {
                        held.assertHeld();
                    }
                    if (!bumpScopes.isEmpty()) {
                        locks.bumpVersionsAtLeast(pre, bumpScopes);
                    }
                    if (held != null) {
                        held.assertHeld();
                    }
                    markComplete(fresh.txId());
                    return true;
                }
            }
            return false;
        } finally {
            if (held != null) {
                held.close();
            }
        }
    }

    /** Reads the raw preserved journal payload of a quarantined entry ({@code failed:<txId>}), or {@code null}. */
    public byte[] readQuarantinedEntry(final String txId) {
        final byte[] failedRow = ("failed:" + txId).getBytes(StandardCharsets.UTF_8);
        try (CellScanner cells = store.scan(txLogTable, KeyRange.row(failedRow), FAILED_ENTRY_SCAN)) {
            if (cells.hasNext()) {
                return cells.next().value();
            }
            return null;
        }
    }

    private enum VersionState {
        NEEDS_REPLAY,
        ALREADY_APPLIED,
        SUPERSEDED
    }

    private VersionState inspectPreCommitVersions(final Map<String, Long> preCommitVersions) {
        if (preCommitVersions == null || preCommitVersions.isEmpty()) {
            return VersionState.NEEDS_REPLAY;
        }
        boolean anyAlreadyBumped = false;
        for (final Map.Entry<String, Long> e : preCommitVersions.entrySet()) {
            if (TxLockManager.isAnyWriteScope(e.getKey())) {
                continue;
            }
            final long current = locks.readVersion(e.getKey());
            final long expected = e.getValue();
            if (current > expected + 1L) {
                return VersionState.SUPERSEDED;
            }
            if (current == expected + 1L) {
                anyAlreadyBumped = true;
            }
        }
        // bumpVersions() only starts after applier.accept(batch) completes and flushes.
        return anyAlreadyBumped ? VersionState.ALREADY_APPLIED : VersionState.NEEDS_REPLAY;
    }

    /**
     * Returns {@code true} only for strictly permanent value/encoding rejections
     * ({@code UnsupportedValueException} / {@code RyaTypeResolverException}) that can never
     * succeed on replay. Broad runtime exceptions such as {@code IllegalArgumentException} are
     * deliberately excluded so a transient/one-off bug never discards a committed transaction.
     */
    private static boolean isPermanentFailure(final Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof TxConflictException) {
                return false;
            }
            if (cur instanceof org.tripatha.api.resolver.UnsupportedValueException
                    || cur instanceof org.tripatha.api.resolver.RyaTypeResolverException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Copies the full raw {@code tx:<txId>} record and error reason to {@code failed:<txId>} before
     * deleting {@code tx:<txId>}, so no committed payload is ever lost and unrecoverable entries
     * never block subsequent commits. Only deletes {@code tx:<txId>} if the copy succeeds.
     */
    private void quarantine(final String txId, final Throwable error) {
        final String reason = error.getMessage() == null ? error.getClass().getName() : error.getMessage();
        log.error("Quarantining unrecoverable expired transaction {} to failed:{}: {}", txId, txId, reason, error);
        final SlotClaim found = findSlotClaim(txId);
        byte[] rawEntry = found == null ? null : found.payload();
        if (rawEntry == null) {
            return;
        }
        if (holdsHead(rawEntry)) {
            // Preserve the operations, in the form of an entry stored in one piece.
            try (CellScanner cells = store.scan(txLogTable, KeyRange.row(bodyRow(txId)), ENTRY_COL_SCAN)) {
                if (cells.hasNext()) {
                    final byte[] whole = cells.next().value();
                    rawEntry = ByteBuffer.allocate(HEADER_BYTES + whole.length)
                            .put(rawEntry, 0, HEADER_BYTES).put(whole).array();
                }
            }
        }
        final byte[] failedRow = ("failed:" + txId).getBytes(StandardCharsets.UTF_8);
        final boolean savedEntry = store.compareAndSet(txLogTable, failedRow, FAILED_CF, FAILED_CQ_ENTRY,
                null, rawEntry);
        if (!savedEntry && readQuarantinedEntry(txId) == null) {
            log.error("Failed to persist quarantined payload for {}; leaving tx:{} intact", txId, txId);
            return;
        }
        store.compareAndSet(txLogTable, failedRow, FAILED_CF, FAILED_CQ_ERROR, null,
                reason.getBytes(StandardCharsets.UTF_8));
        markComplete(txId);
    }

    private SlotClaim findSlotClaim(final String txId) {
        final SlotClaim local = activeClaims.get(txId);
        if (local != null) {
            return local;
        }
        return scanSlotClaim(txId);
    }

    private SlotClaim scanSlotClaim(final String txId) {
        // Check legacy/overflow direct row first.
        final byte[] directRow = txRow(txId);
        try (CellScanner cells = store.scan(txLogTable, KeyRange.row(directRow), ENTRY_COL_SCAN)) {
            if (cells.hasNext()) {
                final byte[] val = cells.next().value();
                if (val != null && val.length > HEADER_BYTES && val[0] == STATUS_COMMITTED) {
                    return new SlotClaim(directRow, val, false);
                }
            }
        }
        // Scan bounded fixed journal slots (<= 32 rows).
        try (CellScanner cells = store.scan(txLogTable, KeyRange.prefix(TX_SLOT_PREFIX), ENTRY_COL_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] val = cell.value();
                if (val == null || val.length <= HEADER_BYTES || val[0] != STATUS_COMMITTED) {
                    continue;
                }
                final byte[] payload = Arrays.copyOfRange(val, HEADER_BYTES, val.length);
                if (!TxSerializer.isKnownFormatVersion(payload)) {
                    continue;
                }
                try {
                    final TxBatch batch = TxSerializer.isHead(payload)
                            ? TxSerializer.deserializeHead(payload).batch() : TxSerializer.deserialize(payload);
                    if (txId.equals(batch.txId())) {
                        return new SlotClaim(cell.row(), val, true);
                    }
                } catch (final RuntimeException ignored) {
                    // Unreadable entry; skip.
                }
            }
        }
        return null;
    }

    private static long decodeLeaseForTx(final byte[] leaseVal, final String txId) {
        if (leaseVal == null || leaseVal.length < Long.BYTES) {
            return Long.MIN_VALUE;
        }
        if (leaseVal.length == Long.BYTES) {
            // Legacy 8-byte lease column (from 1.2.4/1.2.5) without embedded txId.
            return ByteBuffer.wrap(leaseVal).getLong();
        }
        final String owner = new String(Arrays.copyOfRange(leaseVal, Long.BYTES, leaseVal.length),
                StandardCharsets.UTF_8);
        if (!txId.equals(owner)) {
            return Long.MIN_VALUE;
        }
        return ByteBuffer.wrap(leaseVal, 0, Long.BYTES).getLong();
    }

    private List<PendingEntry> scanPending(final KeyRange range, final boolean onlyExpired, final long nowMs) {
        final List<PendingEntry> out = new ArrayList<>();
        byte[] currentRow = null;
        byte[] entryVal = null;
        byte[] leaseVal = null;
        try (CellScanner cells = store.scan(txLogTable, range, JOURNAL_FAMILY_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] row = cell.row();
                if (currentRow != null && !Arrays.equals(currentRow, row)) {
                    emitIfValid(currentRow, entryVal, leaseVal, onlyExpired, nowMs, out);
                    entryVal = null;
                    leaseVal = null;
                }
                currentRow = row;
                final byte[] cq = cell.qualifier();
                if (Arrays.equals(cq, CQ_ENTRY)) {
                    entryVal = cell.value();
                } else if (Arrays.equals(cq, CQ_LEASE)) {
                    leaseVal = cell.value();
                }
            }
        }
        if (currentRow != null) {
            emitIfValid(currentRow, entryVal, leaseVal, onlyExpired, nowMs, out);
        }
        return out;
    }

    /**
     * Decodes a pending entry during read-only scans. Never deletes or quarantines entries here:
     * entries in an unknown/newer format version (rolling upgrades) or unexpired entries are left
     * completely untouched.
     */
    static void emitIfValid(final byte[] row, final byte[] val, final byte[] leaseVal,
            final boolean onlyExpired, final long nowMs, final List<PendingEntry> out) {
        if (val == null || val.length <= HEADER_BYTES || val[0] != STATUS_COMMITTED) {
            return;
        }
        final ByteBuffer buf = ByteBuffer.wrap(val);
        buf.get(); // status
        final long createdAt = buf.getLong();
        final long headerExpiry = buf.getLong();
        final byte[] payload = Arrays.copyOfRange(val, HEADER_BYTES, val.length);
        if (!TxSerializer.isKnownFormatVersion(payload)) {
            final String txId = row.length > TX_PREFIX.length
                    ? new String(row, TX_PREFIX.length, row.length - TX_PREFIX.length, StandardCharsets.UTF_8)
                    : "<unknown>";
            log.warn("Skipping journal entry {} with unsupported/newer format version {}; leaving intact",
                    txId, payload[0] & 0xFF);
            return;
        }
        try {
            final TxSerializer.Head head = TxSerializer.isHead(payload) ? TxSerializer.deserializeHead(payload) : null;
            final TxBatch batch = head != null ? head.batch() : TxSerializer.deserialize(payload);
            final long renewedExpiry = decodeLeaseForTx(leaseVal, batch.txId());
            final long effectiveExpiry = Math.max(headerExpiry, renewedExpiry);
            if (onlyExpired && effectiveExpiry >= nowMs) {
                return;
            }
            out.add(head != null
                    ? new PendingEntry(batch.txId(), createdAt, effectiveExpiry, batch, true, head.operations())
                    : new PendingEntry(batch.txId(), createdAt, effectiveExpiry, batch));
        } catch (final RuntimeException corrupt) {
            final String txId = row.length > TX_PREFIX.length
                    ? new String(row, TX_PREFIX.length, row.length - TX_PREFIX.length, StandardCharsets.UTF_8)
                    : "<unknown>";
            log.error("Skipping unreadable journal entry {} during scan: {}", txId, corrupt.getMessage());
        }
    }

    private static byte[] txRow(final String txId) {
        return ("tx:" + txId).getBytes(StandardCharsets.UTF_8);
    }
}
