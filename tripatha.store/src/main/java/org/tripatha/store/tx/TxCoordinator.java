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
     * <p>Protocol:
     * <ol>
     *   <li>Verify no live overlapping commit holds locks/active slots or a pending journal entry
     *       (recovering any expired pending entry first, and backing off briefly if a live commit
     *       is currently applying).</li>
     *   <li>Read {@code beforeVersions} for every scope in {@code readScopes}. If
     *       {@code pinnedVersions} already recorded an earlier version for any scope (multi-query
     *       transaction) and that version has advanced, throw {@link TxConflictException}
     *       immediately instead of mixing snapshots.</li>
     *   <li>Execute {@code reader} (materializing its result).</li>
     *   <li>Re-check locks/active slots/pending journal and verify {@code afterVersions} equals
     *       {@code beforeVersions}. If an overlapping commit started or finished during the read,
     *       discard the result and retry up to {@code conf.getTxConsistentReadRetries()}.</li>
     *   <li>Record the verified versions into {@code pinnedVersions} (when non-null) and return.</li>
     * </ol>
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

        final Set<String> anyVisibilities = new LinkedHashSet<>();
        final Set<String> concreteScopes = new LinkedHashSet<>();
        final Set<String> wildcardScopes = new LinkedHashSet<>();
        final Set<String> lockCheckScopes = new LinkedHashSet<>();
        for (final String scope : readScopes) {
            if (TxLockManager.isAnyWriteScope(scope)) {
                anyVisibilities.add(TxLockManager.visibilityOfScope(scope));
            } else if (TxLockManager.isWildcardScope(scope)) {
                wildcardScopes.add(scope);
                lockCheckScopes.add(scope);
            } else {
                concreteScopes.add(scope);
                lockCheckScopes.add(scope);
            }
        }

        int busyRetries = 0;
        int recoveryAttempts = 0;
        while (true) {
            final ReadStability pre = checkReadStability(mode, useJournal, leaseMs,
                    lockCheckScopes, concreteScopes, wildcardScopes, anyVisibilities, recoveryApplier);
            if (pre == ReadStability.RECOVERED) {
                if (++recoveryAttempts <= MAX_RECOVERY_RETRIES) {
                    continue;
                }
                throw new TxConflictException("Consistent read: pending recovery did not settle after "
                        + MAX_RECOVERY_RETRIES + " attempts");
            }
            if (pre == ReadStability.BUSY) {
                if (busyRetries < maxRetries) {
                    sleepBackoff(busyRetries++);
                    continue;
                }
                throw new TxConflictException("Consistent read could not observe a stable snapshot after "
                        + maxRetries + " retries: concurrent commit in progress");
            }

            final Map<String, Long> beforeVersions = new LinkedHashMap<>(readScopes.size());
            for (final String scope : readScopes) {
                final long ver = locks.readVersion(scope);
                if (pinnedVersions != null) {
                    final Long pinned = pinnedVersions.get(scope);
                    if (pinned != null && pinned != ver) {
                        throw new TxConflictException("Optimistic concurrency conflict during transactional read on "
                                + scope.replace('\u0001', ':') + ": expected version " + pinned + " but found " + ver);
                    }
                }
                beforeVersions.put(scope, ver);
            }

            final T result = reader.get();

            final ReadStability post = checkReadStability(mode, useJournal, leaseMs,
                    lockCheckScopes, concreteScopes, wildcardScopes, anyVisibilities, recoveryApplier);
            if (post == ReadStability.RECOVERED) {
                if (++recoveryAttempts <= MAX_RECOVERY_RETRIES) {
                    continue;
                }
                throw new TxConflictException("Consistent read: pending recovery did not settle after "
                        + MAX_RECOVERY_RETRIES + " attempts");
            }
            if (post == ReadStability.BUSY) {
                if (busyRetries < maxRetries) {
                    sleepBackoff(busyRetries++);
                    continue;
                }
                throw new TxConflictException("Consistent read detected a concurrent commit in progress after "
                        + maxRetries + " retries");
            }

            boolean versionChanged = false;
            for (final Map.Entry<String, Long> entry : beforeVersions.entrySet()) {
                final long after = locks.readVersion(entry.getKey());
                if (after != entry.getValue()) {
                    if (pinnedVersions != null && pinnedVersions.containsKey(entry.getKey())) {
                        throw new TxConflictException("Optimistic concurrency conflict during transactional read on "
                                + entry.getKey().replace('\u0001', ':') + ": expected version " + entry.getValue()
                                + " but found " + after);
                    }
                    versionChanged = true;
                    break;
                }
            }
            if (versionChanged) {
                if (busyRetries < maxRetries) {
                    busyRetries++;
                    continue;
                }
                throw new TxConflictException("Consistent read detected concurrent commits across "
                        + maxRetries + " retries");
            }

            if (pinnedVersions != null) {
                for (final Map.Entry<String, Long> entry : beforeVersions.entrySet()) {
                    pinnedVersions.putIfAbsent(entry.getKey(), entry.getValue());
                }
            }
            return result;
        }
    }

    private enum ReadStability {
        CLEAR,
        BUSY,
        RECOVERED
    }

    private ReadStability checkReadStability(final TxLockMode mode, final boolean useJournal, final long leaseMs,
            final Set<String> lockCheckScopes, final Set<String> concreteScopes,
            final Set<String> wildcardScopes, final Set<String> anyVisibilities,
            final Consumer<TxBatch> recoveryApplier) {
        try {
            final String expiredAny = locks.checkConcurrentLocksForVisibilities(
                    anyVisibilities, "", useJournal ? journal::hasPending : id -> false);
            if (expiredAny != null) {
                final TxJournal.PendingEntry p = journal.getPending(expiredAny);
                if (p != null) {
                    journal.recoverEntry(p, recoveryApplier, true, leaseMs);
                    return ReadStability.RECOVERED;
                }
            }
            final String expiredScope = locks.checkReadScopeLocks(
                    lockCheckScopes, "", useJournal ? journal::hasPending : id -> false);
            if (expiredScope != null) {
                final TxJournal.PendingEntry p = journal.getPending(expiredScope);
                if (p != null) {
                    journal.recoverEntry(p, recoveryApplier, true, leaseMs);
                    return ReadStability.RECOVERED;
                }
            }
        } catch (final TxConflictException liveCommit) {
            return ReadStability.BUSY;
        }
        if (useJournal) {
            final long now = System.currentTimeMillis();
            final List<TxJournal.PendingEntry> allPending = journal.listPending(false, now);
            for (final TxJournal.PendingEntry p : allPending) {
                if (!readOverlapsPending(mode, concreteScopes, wildcardScopes, anyVisibilities, p.batch())) {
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

    private static void sleepBackoff(final int retry) {
        final long baseMs = Math.min(200L, 5L << Math.min(retry, 5));
        final long jitterMs = java.util.concurrent.ThreadLocalRandom.current().nextLong(0L, 6L);
        try {
            Thread.sleep(baseMs + jitterMs);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TxConflictException("Consistent read interrupted while waiting for concurrent commit");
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
                    final TxJournal.PendingEntry pending = journal.getPending(needs.expiredTxId());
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
                        expiredOverlapping = journal.getPending(expiredAny);
                        if (expiredOverlapping != null) {
                            continue;
                        }
                    }
                    final String expiredRead = locks.checkReadScopeLocks(
                            readOnlyScopes, txId, useJournal ? journal::hasPending : id -> false);
                    if (expiredRead != null) {
                        expiredOverlapping = journal.getPending(expiredRead);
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
