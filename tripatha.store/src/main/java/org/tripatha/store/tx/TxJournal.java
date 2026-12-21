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
 * {@code tx:<txId>} (family {@code j}, qualifier {@code entry}) before applying mutations to
 * {@code spo}, {@code po}, {@code osp}, {@code graphs}, {@code eval}, and secondary indexes. While
 * applying a long-running commit, heartbeat renewals advance an 8-byte {@code lease} column on the
 * same row so neither lock takeover nor background recovery treats a live writer as expired. Once
 * applied and flushed, the entire journal row is deleted. If the process crashes mid-apply,
 * recovery acquires exclusive recovery leases on all affected scopes, re-verifies that the journal
 * record still exists under lock, replays pending records oldest-first while advancing optimistic
 * version counters, and deletes each entry before releasing locks so a later commit can never be
 * clobbered by a delayed replay.
 */
public final class TxJournal {
    private static final Logger log = LoggerFactory.getLogger(TxJournal.class);

    static final long DEFAULT_RECOVERY_LEASE_MS = 30_000L;

    private static final byte STATUS_COMMITTED = 1;
    private static final int HEADER_BYTES = 1 + Long.BYTES + Long.BYTES;
    private static final byte[] TX_PREFIX = "tx:".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CF = "j".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CQ_ENTRY = "entry".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CQ_LEASE = "lease".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FAILED_CF = "f".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FAILED_CQ_ERROR = "error".getBytes(StandardCharsets.UTF_8);
    private static final ScanSpec JOURNAL_FAMILY_SCAN = ScanSpec.builder(Auths.NONE).family(CF).build();
    private static final ScanSpec LEASE_COL_SCAN = ScanSpec.builder(Auths.NONE).column(CF, CQ_LEASE).build();
    private static final WriterOptions JOURNAL_WRITER = new WriterOptions(
            WriterOptions.DEFAULT.maxMemoryBytes(), WriterOptions.DEFAULT.maxLatencyMs(),
            WriterOptions.DEFAULT.timeoutMs(), 1, Durability.SYNC);

    private final Store store;
    private final String txLogTable;
    private final TxLockManager locks;

    public TxJournal(final Store store, final String txLogTable) {
        this(store, txLogTable, new TxLockManager(store, txLogTable));
    }

    public TxJournal(final Store store, final String txLogTable, final TxLockManager locks) {
        this.store = store;
        this.txLogTable = txLogTable;
        this.locks = locks;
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
        if (!store.compareAndSet(txLogTable, row, CF, CQ_ENTRY, null, payload)) {
            throw new RyaDAOException("Duplicate transaction journal entry for " + batch.txId());
        }
    }

    /**
     * Extends the lease expiry of a live committed journal row via an 8-byte CAS on column
     * {@code (j, lease)} without rewriting the serialized batch payload.
     */
    public void renewLease(final String txId, final long newExpiresAtMs) {
        final byte[] row = txRow(txId);
        byte[] current = null;
        try (CellScanner cells = store.scan(txLogTable, KeyRange.row(row), LEASE_COL_SCAN)) {
            if (cells.hasNext()) {
                current = cells.next().value();
            }
        }
        if (current != null && current.length == Long.BYTES
                && ByteBuffer.wrap(current).getLong() >= newExpiresAtMs) {
            return;
        }
        final byte[] next = ByteBuffer.allocate(Long.BYTES).putLong(newExpiresAtMs).array();
        store.compareAndSet(txLogTable, row, CF, CQ_LEASE, current, next);
    }

    /** Removes a completed transaction record (both {@code entry} and {@code lease} columns) after flush. */
    public void markComplete(final String txId) {
        store.deleteVisible(txLogTable, List.of(KeyRange.row(txRow(txId))), JOURNAL_FAMILY_SCAN, JOURNAL_WRITER);
    }

    /** Reads one specific pending {@code COMMITTED} entry by transaction id, or {@code null} if absent. */
    public PendingEntry getPending(final String txId) {
        if (txId == null || txId.isEmpty()) {
            return null;
        }
        final List<PendingEntry> entries = scanPending(KeyRange.row(txRow(txId)), false, 0L);
        return entries.isEmpty() ? null : entries.get(0);
    }

    /** Returns {@code true} if {@code tx:<txId>} still exists as {@code COMMITTED} in {@code <prefix>txlog}. */
    public boolean hasPending(final String txId) {
        return getPending(txId) != null;
    }

    /** Lists pending {@code COMMITTED} entries in {@code <prefix>txlog}, ordered oldest-first. */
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
        final List<PendingEntry> pending = listPending(onlyExpired, System.currentTimeMillis());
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
        final Set<String> allScopes = new LinkedHashSet<>(lockScopes);
        allScopes.addAll(bumpScopes);

        final String recoveryTxId = "recover:" + candidate.txId() + ":" + UUID.randomUUID();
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
                    try (TxLeaseFence.Guard ignored = held == null ? () -> {} : TxLeaseFence.attach(held)) {
                        applier.accept(fresh.batch());
                    } catch (final RuntimeException err) {
                        if (isPermanentFailure(err)) {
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
     * Returns {@code true} for permanent validation/encoding errors that can never succeed on
     * retry (so the entry must be quarantined instead of poisoning all future writes).
     */
    private static boolean isPermanentFailure(final Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof TxConflictException) {
                return false;
            }
            if (cur instanceof org.tripatha.api.resolver.UnsupportedValueException
                    || cur instanceof org.tripatha.api.resolver.RyaTypeResolverException
                    || cur instanceof IllegalArgumentException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Moves an unrecoverable poison-pill journal entry out of {@code tx:<txId>} into
     * {@code failed:<txId>} and logs it so it can never block subsequent commits or recoveries.
     */
    private void quarantine(final String txId, final Throwable error) {
        final String reason = error.getMessage() == null ? error.getClass().getName() : error.getMessage();
        log.error("Quarantining unrecoverable journaled transaction {} to failed:{}: {}", txId, txId, reason, error);
        try {
            final byte[] failedRow = ("failed:" + txId).getBytes(StandardCharsets.UTF_8);
            store.compareAndSet(txLogTable, failedRow, FAILED_CF, FAILED_CQ_ERROR, null,
                    reason.getBytes(StandardCharsets.UTF_8));
        } catch (final RuntimeException ignored) {
            // Best-effort dead-letter record; removing tx:<txId> below is what unblocks writers.
        }
        markComplete(txId);
    }

    private List<PendingEntry> scanPending(final KeyRange range, final boolean onlyExpired, final long nowMs) {
        final List<PendingEntry> out = new ArrayList<>();
        byte[] currentRow = null;
        byte[] entryVal = null;
        long renewedExpiry = Long.MIN_VALUE;
        try (CellScanner cells = store.scan(txLogTable, range, JOURNAL_FAMILY_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] row = cell.row();
                if (currentRow != null && !Arrays.equals(currentRow, row)) {
                    emitIfValid(currentRow, entryVal, renewedExpiry, onlyExpired, nowMs, out);
                    entryVal = null;
                    renewedExpiry = Long.MIN_VALUE;
                }
                currentRow = row;
                final byte[] cq = cell.qualifier();
                if (Arrays.equals(cq, CQ_ENTRY)) {
                    entryVal = cell.value();
                } else if (Arrays.equals(cq, CQ_LEASE)) {
                    final byte[] v = cell.value();
                    if (v != null && v.length == Long.BYTES) {
                        renewedExpiry = Math.max(renewedExpiry, ByteBuffer.wrap(v).getLong());
                    }
                }
            }
        }
        if (currentRow != null) {
            emitIfValid(currentRow, entryVal, renewedExpiry, onlyExpired, nowMs, out);
        }
        return out;
    }

    private void emitIfValid(final byte[] row, final byte[] val, final long renewedExpiry, final boolean onlyExpired,
            final long nowMs, final List<PendingEntry> out) {
        if (val == null || val.length <= HEADER_BYTES || val[0] != STATUS_COMMITTED) {
            return;
        }
        final ByteBuffer buf = ByteBuffer.wrap(val);
        buf.get(); // status
        final long createdAt = buf.getLong();
        final long headerExpiry = buf.getLong();
        final long effectiveExpiry = Math.max(headerExpiry, renewedExpiry);
        if (onlyExpired && effectiveExpiry >= nowMs) {
            return;
        }
        final byte[] payload = Arrays.copyOfRange(val, HEADER_BYTES, val.length);
        try {
            final TxBatch batch = TxSerializer.deserialize(payload);
            out.add(new PendingEntry(batch.txId(), createdAt, effectiveExpiry, batch));
        } catch (final RuntimeException corrupt) {
            final String txId = row.length > TX_PREFIX.length
                    ? new String(row, TX_PREFIX.length, row.length - TX_PREFIX.length, StandardCharsets.UTF_8)
                    : "corrupt";
            quarantine(txId, corrupt);
        }
    }

    private static byte[] txRow(final String txId) {
        return ("tx:" + txId).getBytes(StandardCharsets.UTF_8);
    }
}
