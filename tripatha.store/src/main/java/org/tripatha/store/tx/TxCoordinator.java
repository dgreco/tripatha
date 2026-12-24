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
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.TableKind;

/**
 * Coordinates Level 2 ({@link TxJournal}) and Level 3 ({@link TxLockManager}) transactional
 * commits against a {@link Store}.
 *
 * <p>Commit protocol:
 * <ol>
 *   <li>Acquire sorted-key commit leases (when {@link TxLockMode} != {@code NONE}) and start
 *       background heartbeat renewal ({@code leaseMs / 3}). If an overlapping scope carries an
 *       expired lease or an expired pending journal entry from an earlier crashed commit, recover
 *       that transaction FIRST (advancing its version counters and draining its journal record)
 *       before taking over the lock.</li>
 *   <li>Verify all observed optimistic versions have not advanced (OCC lost-update detection;
 *       also catches conflicts introduced by a just-recovered transaction).</li>
 *   <li>Record pre-commit versions and resolve the concrete {@link TxBatch} while holding locks.</li>
 *   <li>Verify commit leases are still live and owned (fencing check), write the {@code COMMITTED}
 *       record to {@code <prefix>txlog} with the exact lease expiry timestamp, and link journal
 *       lease renewal to the commit lease heartbeat.</li>
 *   <li>Apply the batch under {@link TxLeaseFence} so every flush, graph drop, and batch delete
 *       stops immediately (discarding local buffers) if the commit lease is ever lost or stolen.</li>
 *   <li>Re-verify lease ownership, advance optimistic version counters for all modified scopes,
 *       delete the completed journal entry, and release leases in {@code finally}.</li>
 * </ol>
 */
public final class TxCoordinator {
    private static final int MAX_RECOVERY_RETRIES = 16;
    private static final ScanSpec TXLOG_BATCH_SCAN = ScanSpec.builder(Auths.NONE).build();

    private final Store store;
    private final String txLogTable;
    private final TxLockManager locks;
    private final TxJournal journal;

    public TxCoordinator(final Store store, final String txLogTable) {
        this.store = store;
        this.txLogTable = txLogTable;
        this.locks = new TxLockManager(store, txLogTable);
        this.journal = new TxJournal(store, txLogTable, locks);
    }

    /** Ensures {@code <prefix>txlog} exists before reading or writing transaction metadata. */
    public void ensureTable() {
        store.tables().create(txLogTable, TableKind.METADATA);
    }

    public TxLockManager locks() {
        return locks;
    }

    public TxJournal journal() {
        return journal;
    }

    /** Generates a unique transaction identifier. */
    public static String newTxId() {
        return UUID.randomUUID().toString();
    }

    /**
     * Replays surviving {@code COMMITTED} journal records oldest-first under exclusive recovery
     * locks, advancing optimistic versions and deleting each entry before releasing locks.
     */
    public int recover(final Consumer<TxBatch> recoveryApplier, final boolean onlyExpired, final long leaseMs) {
        return journal.recover(recoveryApplier, onlyExpired, leaseMs);
    }

    /**
     * Executes a read operation under a seqlock read-verify-retry barrier so callers on backends
     * without native multi-table snapshots (Accumulo, HBase) never observe a half-applied commit.
     *
     * <p>Each pre-read and post-read check is coalesced into a single {@link Store#batchScan}
     * against {@code <prefix>txlog} (2 metadata RPCs total instead of separate scans per lock,
     * version, active slot, and journal). When called inside an explicit transaction
     * ({@code pinnedVersions != null}), every previously observed scope in {@code pinnedVersions}
     * is re-verified on every subsequent read so multi-graph read-only transactions cannot mix
     * snapshots across graphs.
     */
    public <T> T executeConsistentRead(final StoreRdfConfiguration conf, final Set<String> readScopes,
            final Map<String, Long> pinnedVersions, final Consumer<TxBatch> recoveryApplier,
            final Supplier<T> reader) {
        final TxLockMode mode = TxLockMode.parse(conf.getTxLocking());
        if (mode == TxLockMode.NONE || readScopes == null || readScopes.isEmpty()
                || !store.tables().exists(txLogTable)) {
            return reader.get();
        }
        final boolean useJournal = conf.isTxJournal();
        final long leaseMs = conf.getTxLockLeaseMs();
        final int maxRetries = conf.getTxConsistentReadRetries();
        final long waitMs = conf.getTxConsistentReadWaitMs();
        final long deadlineNs = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(waitMs);

        // Include every scope previously pinned in this transaction so multi-graph read-only
        // transactions (e.g. Q1 on G1, then Q2 on G2) reject torn cross-graph updates.
        final Set<String> allScopes = new LinkedHashSet<>(readScopes);
        if (pinnedVersions != null && !pinnedVersions.isEmpty()) {
            allScopes.addAll(pinnedVersions.keySet());
        }
        final ReadScopeSet scopeSet = ReadScopeSet.of(allScopes);

        int busyStep = 0;
        int versionRetries = 0;
        int recoveryAttempts = 0;
        while (true) {
            final TxLogSnapshot pre = readTxLogSnapshot(scopeSet, true, true, useJournal);
            final ReadStability preState = evaluateStability(mode, useJournal, leaseMs, scopeSet, pre, recoveryApplier);
            if (preState == ReadStability.RECOVERED) {
                if (++recoveryAttempts <= MAX_RECOVERY_RETRIES) {
                    continue;
                }
                throw new TxReadBusyException("Consistent read: pending recovery did not settle after "
                        + MAX_RECOVERY_RETRIES + " attempts", 1);
            }
            if (preState == ReadStability.BUSY) {
                if (canWaitMore(maxRetries, busyStep, deadlineNs)) {
                    sleepBackoffUntil(busyStep++, deadlineNs);
                    continue;
                }
                throw new TxReadBusyException("Consistent read could not observe a stable snapshot within "
                        + waitMs + " ms: concurrent commit in progress", suggestedRetryAfterSeconds(waitMs));
            }

            if (pinnedVersions != null) {
                verifyPinnedUnchanged(pinnedVersions, pre.versions());
            }

            final T result = reader.get();

            // Post-read check MUST execute in two ordered calls:
            //   1. Scan locks, active slots, and pending journal FIRST.
            //   2. Scan versions SECOND (strictly after Call 1 completes).
            // Because a writer bumps ver:* BEFORE releasing lock:*/act:*/tx:*, reading locks first
            // and versions second guarantees linearizability even when Store.batchScan evaluates
            // ranges in parallel or arbitrary order.
            final TxLogSnapshot postLocks = readTxLogSnapshot(scopeSet, false, true, useJournal);
            final ReadStability postState = evaluateStability(mode, useJournal, leaseMs, scopeSet, postLocks, recoveryApplier);
            if (postState == ReadStability.RECOVERED) {
                if (++recoveryAttempts <= MAX_RECOVERY_RETRIES) {
                    continue;
                }
                throw new TxReadBusyException("Consistent read: pending recovery did not settle after "
                        + MAX_RECOVERY_RETRIES + " attempts", 1);
            }
            if (postState == ReadStability.BUSY) {
                if (canWaitMore(maxRetries, busyStep, deadlineNs)) {
                    sleepBackoffUntil(busyStep++, deadlineNs);
                    continue;
                }
                throw new TxReadBusyException("Consistent read detected a concurrent commit in progress after "
                        + waitMs + " ms", suggestedRetryAfterSeconds(waitMs));
            }

            final TxLogSnapshot postVersions = readTxLogSnapshot(scopeSet, true, false, false);
            boolean versionChanged = false;
            for (final String scope : allScopes) {
                final long before = pre.version(scope);
                final long after = postVersions.version(scope);
                if (after != before) {
                    if (pinnedVersions != null && pinnedVersions.containsKey(scope)) {
                        throw new TxConflictException("Optimistic concurrency conflict during transactional read on "
                                + scope.replace('\u0001', ':') + ": expected version " + before
                                + " but found " + after);
                    }
                    versionChanged = true;
                    break;
                }
            }
            if (versionChanged) {
                if (canRetryVersionDrift(maxRetries, versionRetries, deadlineNs)) {
                    versionRetries++;
                    continue;
                }
                throw new TxReadBusyException("Consistent read detected concurrent commits across "
                        + versionRetries + " retries", 1);
            }

            if (pinnedVersions != null) {
                for (final String scope : readScopes) {
                    pinnedVersions.putIfAbsent(scope, pre.version(scope));
                }
            }
            return result;
        }
    }

    /**
     * Final consistency check when committing a read-only transaction on a non-snapshot store:
     * verifies in two ordered batched {@code txlog} scans (locks/journal first, then versions)
     * that no overlapping commit is mid-apply and none of {@code observedVersions} drifted.
     */
    public void verifyReadOnlyTransaction(final StoreRdfConfiguration conf, final Map<String, Long> observedVersions,
            final Consumer<TxBatch> recoveryApplier) {
        final TxLockMode mode = TxLockMode.parse(conf.getTxLocking());
        if (mode == TxLockMode.NONE || observedVersions == null || observedVersions.isEmpty()
                || !store.tables().exists(txLogTable)) {
            return;
        }
        final boolean useJournal = conf.isTxJournal();
        final long leaseMs = conf.getTxLockLeaseMs();
        final ReadScopeSet scopeSet = ReadScopeSet.of(observedVersions.keySet());
        for (int attempt = 0; attempt < MAX_RECOVERY_RETRIES; attempt++) {
            final TxLogSnapshot lockSnap = readTxLogSnapshot(scopeSet, false, true, useJournal);
            final ReadStability state = evaluateStability(mode, useJournal, leaseMs, scopeSet, lockSnap, recoveryApplier);
            if (state == ReadStability.RECOVERED) {
                continue;
            }
            if (state == ReadStability.BUSY) {
                throw new TxConflictException(
                        "Read-only transaction conflict: an overlapping commit is currently in progress");
            }
            final TxLogSnapshot verSnap = readTxLogSnapshot(scopeSet, true, false, false);
            verifyPinnedUnchanged(observedVersions, verSnap.versions());
            return;
        }
        throw new TxConflictException("Read-only transaction verification did not settle after "
                + MAX_RECOVERY_RETRIES + " recovery attempts");
    }

    private static void verifyPinnedUnchanged(final Map<String, Long> pinnedVersions,
            final Map<String, Long> currentVersions) {
        for (final Map.Entry<String, Long> entry : pinnedVersions.entrySet()) {
            final long current = currentVersions.getOrDefault(entry.getKey(), 0L);
            if (current != entry.getValue()) {
                throw new TxConflictException("Optimistic concurrency conflict during transactional read on "
                        + entry.getKey().replace('\u0001', ':') + ": expected version " + entry.getValue()
                        + " but found " + current);
            }
        }
    }

    private enum ReadStability {
        CLEAR,
        BUSY,
        RECOVERED
    }

    private record ReadScopeSet(Set<String> allScopes, Set<String> anyVisibilities,
            Set<String> concreteScopes, Set<String> wildcardScopes, Set<String> lockCheckScopes) {
        static ReadScopeSet of(final Set<String> scopes) {
            final Set<String> anyVis = new LinkedHashSet<>();
            final Set<String> concrete = new LinkedHashSet<>();
            final Set<String> wildcard = new LinkedHashSet<>();
            final Set<String> lockCheck = new LinkedHashSet<>();
            for (final String scope : scopes) {
                if (TxLockManager.isAnyWriteScope(scope)) {
                    anyVis.add(TxLockManager.visibilityOfScope(scope));
                } else if (TxLockManager.isWildcardScope(scope)) {
                    wildcard.add(scope);
                    lockCheck.add(scope);
                } else {
                    concrete.add(scope);
                    lockCheck.add(scope);
                }
            }
            return new ReadScopeSet(scopes, anyVis, concrete, wildcard, lockCheck);
        }
    }

    private record ActiveCell(byte[] row, byte[] raw, TxLockManager.ActiveEntry entry) {
    }

    private record TxLogSnapshot(Map<String, Long> versions, Map<String, byte[]> lockCells,
            List<ActiveCell> activeCells, List<TxJournal.PendingEntry> pendingEntries,
            Map<String, TxJournal.PendingEntry> pendingByTxId, boolean unreadableEntries) {
        long version(final String scope) {
            return versions.getOrDefault(scope, 0L);
        }
    }

    /**
     * Reads selected subsets of {@code <prefix>txlog} (versions, scoped locks, active-lock slots,
     * and pending journal entries) in one {@link Store#batchScan} call.
     */
    private TxLogSnapshot readTxLogSnapshot(final ReadScopeSet scopeSet, final boolean includeVersions,
            final boolean includeLocksAndJournal, final boolean useJournal) {
        final List<KeyRange> ranges = new ArrayList<>(
                (includeVersions ? scopeSet.allScopes().size() : 0)
                        + (includeLocksAndJournal ? scopeSet.lockCheckScopes().size() + 2 : 0));
        if (includeVersions) {
            for (final String scope : scopeSet.allScopes()) {
                ranges.add(KeyRange.row(TxLockManager.verRow(scope)));
            }
        }
        if (includeLocksAndJournal) {
            for (final String scope : scopeSet.lockCheckScopes()) {
                ranges.add(KeyRange.row(TxLockManager.lockRow(scope)));
            }
            if (!scopeSet.anyVisibilities().isEmpty()) {
                ranges.add(KeyRange.prefix(TxLockManager.ACT_PREFIX));
            }
            if (useJournal) {
                ranges.add(KeyRange.prefix(TxJournal.TX_PREFIX));
            }
        }
        if (ranges.isEmpty()) {
            return new TxLogSnapshot(Map.of(), Map.of(), List.of(), List.of(), Map.of(), false);
        }

        final Map<String, Long> versions = new LinkedHashMap<>(scopeSet.allScopes().size());
        final Map<String, byte[]> lockCells = new LinkedHashMap<>();
        final List<ActiveCell> activeCells = new ArrayList<>();
        final Map<ByteBuffer, byte[]> txEntries = new LinkedHashMap<>();
        final Map<ByteBuffer, byte[]> txLeases = new LinkedHashMap<>();

        try (CellScanner cells = store.batchScan(txLogTable, ranges, TXLOG_BATCH_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] row = cell.row();
                final byte[] val = cell.value();
                if (startsWith(row, TxLockManager.VER_PREFIX)) {
                    if (val != null && val.length == Long.BYTES) {
                        final String scope = new String(row, TxLockManager.VER_PREFIX.length,
                                row.length - TxLockManager.VER_PREFIX.length, StandardCharsets.UTF_8);
                        versions.put(scope, ByteBuffer.wrap(val).getLong());
                    }
                } else if (startsWith(row, TxLockManager.LOCK_PREFIX)) {
                    if (val != null && val.length >= Long.BYTES) {
                        final String scope = new String(row, TxLockManager.LOCK_PREFIX.length,
                                row.length - TxLockManager.LOCK_PREFIX.length, StandardCharsets.UTF_8);
                        lockCells.put(scope, val);
                    }
                } else if (startsWith(row, TxLockManager.ACT_PREFIX)) {
                    final TxLockManager.ActiveEntry entry = TxLockManager.decodeActiveEntry(val);
                    if (entry != null) {
                        activeCells.add(new ActiveCell(row, val, entry));
                    }
                } else if (startsWith(row, TxJournal.TX_PREFIX)) {
                    final byte[] cq = cell.qualifier();
                    final ByteBuffer key = ByteBuffer.wrap(row);
                    if (Arrays.equals(cq, TxJournal.CQ_ENTRY)) {
                        txEntries.put(key, val);
                    } else if (Arrays.equals(cq, TxJournal.CQ_LEASE)) {
                        txLeases.put(key, val);
                    }
                }
            }
        }

        final List<TxJournal.PendingEntry> pending = new ArrayList<>();
        final Map<String, TxJournal.PendingEntry> pendingByTxId = new LinkedHashMap<>();
        boolean unreadable = false;
        for (final Map.Entry<ByteBuffer, byte[]> e : txEntries.entrySet()) {
            final byte[] row = e.getKey().array();
            final byte[] leaseVal = txLeases.get(e.getKey());
            final int beforeSize = pending.size();
            TxJournal.emitIfValid(row, e.getValue(), leaseVal, false, 0L, pending);
            if (pending.size() > beforeSize) {
                final TxJournal.PendingEntry added = pending.get(pending.size() - 1);
                pendingByTxId.put(added.txId(), added);
            } else if (e.getValue() != null && e.getValue().length > 0) {
                // A free slot is empty.
                unreadable = true;
            }
        }
        return new TxLogSnapshot(versions, lockCells, activeCells, pending, pendingByTxId, unreadable);
    }

    private ReadStability evaluateStability(final TxLockMode mode, final boolean useJournal, final long leaseMs,
            final ReadScopeSet scopeSet, final TxLogSnapshot snap, final Consumer<TxBatch> recoveryApplier) {
        final long now = System.currentTimeMillis();

        // 1. Check active-lock slots when reading across any graph / unbound subjects.
        if (!scopeSet.anyVisibilities().isEmpty()) {
            for (final ActiveCell ac : snap.activeCells()) {
                final TxLockManager.ActiveEntry entry = ac.entry();
                if (!TxLockManager.intersects(scopeSet.anyVisibilities(), entry.visibilities())) {
                    continue;
                }
                if (entry.expiresAtMs() >= now) {
                    if (stillPreparing(useJournal, entry.txId(), snap)) {
                        continue;
                    }
                    return ReadStability.BUSY;
                }
                if (useJournal) {
                    final TxJournal.PendingEntry pending = snap.pendingByTxId().get(entry.txId());
                    if (pending != null) {
                        journal.recoverEntry(pending, recoveryApplier, true, leaseMs);
                        return ReadStability.RECOVERED;
                    }
                }
                locks.releaseActiveSlot(ac.row(), ac.raw(), TxLockManager.isOverflowRow(ac.row()));
            }
        }

        // 2. Check concrete / wildcard scope locks.
        for (final String scope : scopeSet.lockCheckScopes()) {
            final byte[] val = snap.lockCells().get(scope);
            if (val == null || val.length < Long.BYTES) {
                continue;
            }
            final String holder = TxLockManager.decodeTxId(val);
            if (TxLockManager.decodeExpiry(val) >= now) {
                if (stillPreparing(useJournal, holder, snap)) {
                    continue;
                }
                return ReadStability.BUSY;
            }
            if (useJournal) {
                final TxJournal.PendingEntry pending = snap.pendingByTxId().get(holder);
                if (pending != null) {
                    journal.recoverEntry(pending, recoveryApplier, true, leaseMs);
                    return ReadStability.RECOVERED;
                }
            }
        }

        // 3. Check pending journal entries (covers direct journal writes and crash leftovers).
        if (useJournal) {
            for (final TxJournal.PendingEntry p : snap.pendingEntries()) {
                if (!readOverlapsPending(mode, scopeSet.concreteScopes(), scopeSet.wildcardScopes(),
                        scopeSet.anyVisibilities(), p.batch())) {
                    continue;
                }
                if (p.leaseExpiresAtMs() < now) {
                    journal.recoverEntry(p, recoveryApplier, true, leaseMs);
                    return ReadStability.RECOVERED;
                }
                return ReadStability.BUSY;
            }
        }
        return ReadStability.CLEAR;
    }

    /**
     * Whether the holder of a live lock has not changed any data yet. With the journal, a commit
     * writes its entry before the first change, bumps its versions after the last one, and only then
     * removes the entry. So when a check finds no entry, the reads before it saw none of the
     * changes, or all of them, and the versions read next tell which. A recovery holds its locks
     * under an id of its own, for an entry of another transaction, and may be writing; an entry that
     * this version cannot read may be anyone's.
     */
    private static boolean stillPreparing(final boolean useJournal, final String holder, final TxLogSnapshot snap) {
        return useJournal && !snap.unreadableEntries() && !holder.startsWith(TxJournal.RECOVERY_ID_PREFIX)
                && !snap.pendingByTxId().containsKey(holder);
    }

    private static boolean startsWith(final byte[] bytes, final byte[] prefix) {
        if (bytes == null || bytes.length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (bytes[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    private static boolean readOverlapsPending(final TxLockMode mode, final Set<String> concreteScopes,
            final Set<String> wildcardScopes, final Set<String> anyVisibilities, final TxBatch pending) {
        if (mode == TxLockMode.NONE) {
            return true;
        }
        final Set<String> pendingScopes = new LinkedHashSet<>(pending.effectiveLockScopes());
        for (final String b : pending.effectiveBumpScopes()) {
            if (!TxLockManager.isAnyWriteScope(b)) {
                pendingScopes.add(b);
            }
        }
        if (pendingScopes.isEmpty()) {
            return true;
        }
        if (!anyVisibilities.isEmpty()) {
            for (final String ps : pendingScopes) {
                if (anyVisibilities.contains(TxLockManager.visibilityOfScope(ps))) {
                    return true;
                }
            }
        }
        if (!wildcardScopes.isEmpty()) {
            for (final String ps : pendingScopes) {
                if (wildcardScopes.contains(ps)) {
                    return true;
                }
            }
        }
        return TxLockManager.scopesOverlap(concreteScopes, pendingScopes);
    }

    private static boolean canWaitMore(final int maxRetries, final int busyStep, final long deadlineNs) {
        if (maxRetries == 0) {
            return false;
        }
        return System.nanoTime() < deadlineNs || busyStep < maxRetries;
    }

    private static boolean canRetryVersionDrift(final int maxRetries, final int versionRetries, final long deadlineNs) {
        if (maxRetries == 0) {
            return false;
        }
        return versionRetries < maxRetries || System.nanoTime() < deadlineNs;
    }

    private static int suggestedRetryAfterSeconds(final long waitMs) {
        return (int) Math.max(1L, Math.min(5L, (waitMs + 999L) / 1_000L));
    }

    private static void sleepBackoffUntil(final int step, final long deadlineNs) {
        final long baseMs = Math.min(250L, 5L << Math.min(step, 6));
        final long jitterMs = java.util.concurrent.ThreadLocalRandom.current().nextLong(0L, 6L);
        long sleepMs = baseMs + jitterMs;
        final long remainingMs = (deadlineNs - System.nanoTime()) / 1_000_000L;
        if (remainingMs > 0L && remainingMs < sleepMs) {
            sleepMs = remainingMs;
        }
        try {
            Thread.sleep(Math.max(1L, sleepMs));
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TxReadBusyException("Consistent read interrupted while waiting for concurrent commit", 1);
        }
    }

    /**
     * Executes a full transactional commit with configured Level 3 OCC locking and Level 2
     * commit journaling, using {@code applier} for both normal apply and pre-takeover recovery.
     */
    public void commit(final String txId, final StoreRdfConfiguration conf, final Set<String> lockScopes,
            final Map<String, Long> expectedVersions, final Collection<String> bumpScopes,
            final Supplier<TxBatch> batchResolver, final Consumer<TxBatch> applier) {
        commit(txId, conf, lockScopes, expectedVersions, bumpScopes, batchResolver, applier, applier);
    }

    /**
     * Executes a full transactional commit with configured Level 3 OCC locking and Level 2
     * commit journaling.
     *
     * @param txId unique transaction id
     * @param conf connection configuration (controls {@code tx.journal}, {@code tx.locking}, lease TTL)
     * @param lockScopes scope keys to lock exclusively during commit (empty in {@code NONE} mode)
     * @param expectedVersions scope keys and versions observed by this transaction prior to commit
     * @param bumpScopes scope keys whose versions should advance on commit
     * @param batchResolver resolves the concrete {@link TxBatch} under the held commit locks
     * @param applier applies the concrete {@link TxBatch} to the DAO and flushes
     * @param recoveryApplier idempotent replay applier used if an overlapping expired journal entry
     *        must be recovered before taking over a lock
     */
    public void commit(final String txId, final StoreRdfConfiguration conf, final Set<String> lockScopes,
            final Map<String, Long> expectedVersions, final Collection<String> bumpScopes,
            final Supplier<TxBatch> batchResolver, final Consumer<TxBatch> applier,
            final Consumer<TxBatch> recoveryApplier) {
        final TxLockMode mode = TxLockMode.parse(conf.getTxLocking());
        final boolean useJournal = conf.isTxJournal();
        final long leaseMs = conf.getTxLockLeaseMs();
        if (mode != TxLockMode.NONE || useJournal) {
            ensureTable();
        }

        final Set<String> currentLockScopes = new LinkedHashSet<>(lockScopes);
        final Set<String> overlapScopes = new LinkedHashSet<>(lockScopes);
        for (final String b : bumpScopes) {
            if (!TxLockManager.isAnyWriteScope(b)) {
                overlapScopes.add(b);
            }
        }
        final Set<String> anyReadVisibilities = new LinkedHashSet<>();
        final Set<String> readOnlyScopes = new LinkedHashSet<>();
        for (final String observed : expectedVersions.keySet()) {
            if (TxLockManager.isAnyWriteScope(observed)) {
                anyReadVisibilities.add(TxLockManager.visibilityOfScope(observed));
            } else if (!TxLockManager.isWildcardScope(observed)) {
                overlapScopes.add(observed);
                if (!currentLockScopes.contains(observed)) {
                    readOnlyScopes.add(observed);
                }
            }
        }

        for (int attempt = 0; attempt < MAX_RECOVERY_RETRIES; attempt++) {
            TxLockManager.HeldLeases held = null;
            if (mode != TxLockMode.NONE && !currentLockScopes.isEmpty()) {
                final TxLockManager.AcquireResult res = locks.tryAcquireLeases(
                        txId, currentLockScopes, leaseMs, useJournal ? journal::hasPending : id -> false);
                if (res instanceof TxLockManager.AcquireResult.NeedsRecovery needs) {
                    final TxJournal.PendingEntry pending = journal.peekPending(needs.expiredTxId());
                    if (pending != null) {
                        journal.recoverEntry(pending, recoveryApplier, true, leaseMs);
                    }
                    continue;
                }
                held = ((TxLockManager.AcquireResult.Acquired) res).leases();
                held.startRenewal();
            }

            TxJournal.PendingEntry expiredOverlapping = null;
            try {
                if (mode != TxLockMode.NONE) {
                    // Reject commits that read across all graphs (or read another graph without
                    // locking it) while any overlapping commit is in progress, preventing saving
                    // totals/values observed from a half-applied cluster commit.
                    final String expiredAny = locks.checkConcurrentLocksForVisibilities(
                            anyReadVisibilities, txId, useJournal ? journal::hasPending : id -> false);
                    if (expiredAny != null) {
                        expiredOverlapping = journal.peekPending(expiredAny);
                        if (expiredOverlapping != null) {
                            continue;
                        }
                    }
                    final String expiredRead = locks.checkReadScopeLocks(
                            readOnlyScopes, txId, useJournal ? journal::hasPending : id -> false);
                    if (expiredRead != null) {
                        expiredOverlapping = journal.peekPending(expiredRead);
                        if (expiredOverlapping != null) {
                            continue;
                        }
                    }
                }
                if (useJournal) {
                    // Check for any pending committed entry on an overlapping scope (covers CLEAR ALL,
                    // cross-mode locks, cross-graph reads, and journal records without a lease row).
                    final long now = System.currentTimeMillis();
                    final List<TxJournal.PendingEntry> allPending = journal.listPending(false, now);
                    for (final TxJournal.PendingEntry p : allPending) {
                        if (!overlaps(mode, overlapScopes, anyReadVisibilities, p.batch())) {
                            continue;
                        }
                        if (p.leaseExpiresAtMs() < now) {
                            expiredOverlapping = p;
                            break;
                        }
                        throw new TxConflictException("Transaction conflict: overlapping transaction "
                                + p.txId() + " is currently committing");
                    }
                }
                if (expiredOverlapping != null) {
                    // Release our leases in finally, recover expiredOverlapping outside them, then retry.
                    continue;
                }

                if (mode != TxLockMode.NONE && !expectedVersions.isEmpty()) {
                    locks.verifyVersions(expectedVersions);
                }

                final TxBatch resolved = batchResolver.get();
                if (resolved == null || resolved.isEmpty()) {
                    return;
                }

                // If concrete deletes touch cells whose stored visibility label (e.g. unlabelled
                // shared data) was not in our initial lock set, escalate locks to include those
                // scopes and re-verify versions + re-resolve under the full lock set so tenants
                // deleting the same unlabelled triple serialize cleanly without blocking tenants
                // that only touch their own labelled triples.
                if (mode != TxLockMode.NONE) {
                    final Set<String> missingDeleteLocks =
                            missingDeleteLockScopes(mode, resolved, currentLockScopes);
                    if (!missingDeleteLocks.isEmpty()) {
                        currentLockScopes.addAll(missingDeleteLocks);
                        overlapScopes.addAll(missingDeleteLocks);
                        readOnlyScopes.removeAll(missingDeleteLocks);
                        continue;
                    }
                }

                // Also bump scopes of any concrete deleted cells' stored visibility labels so
                // readers holding those labels detect deletes made by writers using a different label.
                final Set<String> effectiveBumps = new LinkedHashSet<>(bumpScopes);
                if (mode != TxLockMode.NONE) {
                    addDeletedVisibilityBumps(mode, resolved, effectiveBumps);
                }

                final Map<String, Long> preCommitVersions = new LinkedHashMap<>();
                if (mode != TxLockMode.NONE && !effectiveBumps.isEmpty()) {
                    for (final String scope : effectiveBumps) {
                        if (!TxLockManager.isAnyWriteScope(scope)) {
                            preCommitVersions.put(scope, locks.readVersion(scope));
                        }
                    }
                }
                final TxBatch batch = resolved.withCoordination(currentLockScopes, effectiveBumps, preCommitVersions);

                // Fencing check: refuse to write COMMITTED if our lease expired or was stolen during resolution.
                if (held != null) {
                    held.assertHeld();
                }

                boolean writingStarted = false;
                if (useJournal) {
                    final long now = System.currentTimeMillis();
                    final long journalExpiry = held != null ? held.expiresAtMs() : now + leaseMs;
                    journal.writeCommittedAt(batch, now, journalExpiry);
                    writingStarted = true;
                    if (held != null) {
                        held.setOnRenew(newExpiry -> journal.renewLease(txId, newExpiry));
                    }
                }

                try {
                    if (held != null) {
                        held.assertHeld();
                    }
                    // Once we begin applying mutations (even with tx.journal=false), partial or full
                    // writes may already have landed in storage, so any subsequent failure must be
                    // reported as TxOutcomeUnknownException and never retried automatically.
                    writingStarted = true;
                    try (TxLeaseFence.Guard ignored = held == null ? () -> {} : TxLeaseFence.attach(held)) {
                        applier.accept(batch);
                    }

                    if (held != null) {
                        held.assertHeld();
                    }
                    if (mode != TxLockMode.NONE && !effectiveBumps.isEmpty()) {
                        locks.bumpVersions(effectiveBumps);
                    }
                    if (useJournal) {
                        if (held != null) {
                            held.assertHeld();
                        }
                        journal.markComplete(txId);
                    }
                } catch (final RuntimeException err) {
                    if (writingStarted) {
                        throw new TxOutcomeUnknownException(txId,
                                "Transaction " + txId + " outcome unknown: failure occurred after "
                                        + (useJournal ? "commit was durably journaled" : "writes began")
                                        + " (" + err.getMessage() + "); check store state before retrying");
                    }
                    throw err;
                }
                return;
            } finally {
                if (held != null) {
                    held.close();
                }
                if (expiredOverlapping != null) {
                    journal.recoverEntry(expiredOverlapping, recoveryApplier, true, leaseMs);
                }
            }
        }
        throw new TxConflictException("Transaction conflict: pending recovery did not settle after "
                + MAX_RECOVERY_RETRIES + " attempts for " + txId);
    }

    private static Set<String> missingDeleteLockScopes(final TxLockMode mode, final TxBatch batch,
            final Set<String> heldScopes) {
        final Set<String> missing = new LinkedHashSet<>();
        for (final TxBatch.Entry entry : batch.entries()) {
            if (entry instanceof TxBatch.Delete del) {
                final byte[] cv = del.statement().getColumnVisibility();
                final String vis = cv == null || cv.length == 0 ? ""
                        : new String(cv, java.nio.charset.StandardCharsets.UTF_8);
                for (final String token : TxLockManager.visibilityTokens(vis)) {
                    if (heldScopes.contains(TxLockManager.allGraphsScope(token))) {
                        continue;
                    }
                    final String scope = mode == TxLockMode.SUBJECT && del.statement().getSubject() != null
                            ? TxLockManager.subjectScope(del.statement().getSubject(), token)
                            : TxLockManager.graphScope(del.statement().getContext(), token);
                    if (!heldScopes.contains(scope)) {
                        missing.add(scope);
                    }
                }
            }
        }
        return missing;
    }

    private static void addDeletedVisibilityBumps(final TxLockMode mode, final TxBatch batch,
            final Set<String> bumps) {
        for (final TxBatch.Entry entry : batch.entries()) {
            if (entry instanceof TxBatch.Delete del) {
                final byte[] cv = del.statement().getColumnVisibility();
                final String vis = cv == null || cv.length == 0 ? ""
                        : new String(cv, java.nio.charset.StandardCharsets.UTF_8);
                for (final String token : TxLockManager.visibilityTokens(vis)) {
                    if (mode == TxLockMode.SUBJECT && del.statement().getSubject() != null) {
                        bumps.add(TxLockManager.subjectScope(del.statement().getSubject(), token));
                    } else {
                        bumps.add(TxLockManager.graphScope(del.statement().getContext(), token));
                    }
                    bumps.add(TxLockManager.anyWriteScope(token));
                }
            }
        }
    }

    private static boolean overlaps(final TxLockMode mode, final Set<String> commitScopes,
            final Set<String> anyReadVisibilities, final TxBatch pending) {
        if (mode == TxLockMode.NONE || (commitScopes.isEmpty() && anyReadVisibilities.isEmpty())) {
            return true;
        }
        final Set<String> pendingScopes = new LinkedHashSet<>(pending.effectiveLockScopes());
        for (final String b : pending.effectiveBumpScopes()) {
            if (!TxLockManager.isAnyWriteScope(b)) {
                pendingScopes.add(b);
            }
        }
        if (pendingScopes.isEmpty()) {
            return true;
        }
        if (!anyReadVisibilities.isEmpty()) {
            for (final String ps : pendingScopes) {
                if (anyReadVisibilities.contains(TxLockManager.visibilityOfScope(ps))) {
                    return true;
                }
            }
        }
        return TxLockManager.scopesOverlap(commitScopes, pendingScopes);
    }
}
