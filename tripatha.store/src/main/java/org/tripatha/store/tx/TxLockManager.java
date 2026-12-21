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
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;
import java.util.function.Predicate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;

/**
 * Optimistic concurrency control and lease locking backed by single-row
 * {@link Store#compareAndSet} on {@code <prefix>txlog} (Level 3).
 *
 * <p>Rows in {@code <prefix>txlog}:
 * <ul>
 *   <li>{@code lock:<scopeKey>}, family {@code l}, qualifier {@code lease}: short-lived mutual
 *       exclusion lease ({@code expiresAtMs (8B BE) + txId}) preventing concurrent commits from
 *       interleaving writes to the same graph or subject. Active writers renew their leases in the
 *       background while applying large commits, and check lease ownership before every flush or
 *       delete so a stalled writer whose lease was stolen stops immediately. Stale leases whose
 *       expiry has passed are atomically stolen via CAS only after any pending journal record for
 *       the expired holder has been recovered.</li>
 *   <li>{@code ver:<scopeKey>}, family {@code v}, qualifier {@code ver}: monotonically increasing
 *       8-byte version counter checked at commit time against the version observed when the
 *       transaction started or first touched that scope, preventing lost updates across
 *       overlapping transactions and crash recoveries.</li>
 * </ul>
 *
 * <p>Scope keys include the connection's visibility expression so tenants writing with disjoint
 * visibility labels do not block or signal each other.
 */
public final class TxLockManager {
    private static final Logger log = LoggerFactory.getLogger(TxLockManager.class);

    private static final ScheduledExecutorService RENEW_EXECUTOR = Executors.newSingleThreadScheduledExecutor(r -> {
        final Thread t = new Thread(r, "tripatha-tx-lease-renewer");
        t.setDaemon(true);
        return t;
    });

    private static final byte[] LOCK_PREFIX = "lock:".getBytes(StandardCharsets.UTF_8);
    private static final byte[] LOCK_CF = "l".getBytes(StandardCharsets.UTF_8);
    private static final byte[] LOCK_CQ = "lease".getBytes(StandardCharsets.UTF_8);
    private static final byte[] ACT_PREFIX = "act:".getBytes(StandardCharsets.UTF_8);
    private static final byte[] ACT_OVERFLOW_PREFIX = "act:x:".getBytes(StandardCharsets.UTF_8);
    private static final byte[] ACT_CF = "a".getBytes(StandardCharsets.UTF_8);
    private static final byte[] ACT_CQ = "slot".getBytes(StandardCharsets.UTF_8);
    private static final int ACTIVE_SLOT_COUNT = 32;
    private static final byte[][] ACTIVE_SLOT_ROWS = new byte[ACTIVE_SLOT_COUNT][];
    static {
        for (int i = 0; i < ACTIVE_SLOT_COUNT; i++) {
            ACTIVE_SLOT_ROWS[i] = String.format("act:%02d", i).getBytes(StandardCharsets.UTF_8);
        }
    }
    private static final byte[] EMPTY = new byte[0];
    private static final byte[] VER_CF = "v".getBytes(StandardCharsets.UTF_8);
    private static final byte[] VER_CQ = "ver".getBytes(StandardCharsets.UTF_8);
    private static final ScanSpec LOCK_SCAN = ScanSpec.builder(Auths.NONE).column(LOCK_CF, LOCK_CQ).build();
    private static final ScanSpec ACT_SCAN = ScanSpec.builder(Auths.NONE).column(ACT_CF, ACT_CQ).build();
    private static final ScanSpec VER_SCAN = ScanSpec.builder(Auths.NONE).column(VER_CF, VER_CQ).build();

    private record ActiveEntry(long expiresAtMs, String txId, Set<String> visibilities) {
    }

    private record ActiveSlot(byte[] row, byte[] value, boolean overflow, Set<String> visibilities) {
    }

    private final Store store;
    private final String txLogTable;

    public TxLockManager(final Store store, final String txLogTable) {
        this.store = store;
        this.txLogTable = txLogTable;
    }

    /** Result of attempting lease acquisition when expired holders may have pending journal entries. */
    public sealed interface AcquireResult permits AcquireResult.Acquired, AcquireResult.NeedsRecovery {
        /** All requested leases were acquired exclusively. */
        record Acquired(HeldLeases leases) implements AcquireResult {
        }

        /** An overlapping scope holds an expired lease for a transaction with a pending journal record. */
        record NeedsRecovery(String expiredTxId, String scopeKey) implements AcquireResult {
        }
    }

    /** Scope key for one named graph (or default graph when {@code graph == null}), scoped by visibility. */
    public static String graphScope(final RyaIRI graph, final String visibility) {
        final String vis = visibility == null ? "" : visibility;
        return "g\u0001" + vis + "\u0001" + (graph == null ? "" : graph.getData());
    }

    /** Wildcard scope key bumped by {@code CLEAR ALL} / cross-graph clears, scoped by visibility. */
    public static String allGraphsScope(final String visibility) {
        final String vis = visibility == null ? "" : visibility;
        return "all\u0001" + vis;
    }

    /**
     * Version-only write-generation scope bumped on every commit for {@code visibility} (never
     * locked), allowing queries that read across variable or unspecified graphs ({@code GRAPH ?g}
     * or unscoped {@code SELECT}/{@code getStatements}) to detect concurrent commits to any graph
     * without introducing lock contention between disjoint named graphs.
     */
    public static String anyWriteScope(final String visibility) {
        final String vis = visibility == null ? "" : visibility;
        return "any\u0001" + vis;
    }

    /** Scope key for one subject IRI, scoped by visibility. */
    public static String subjectScope(final RyaIRI subject, final String visibility) {
        final String vis = visibility == null ? "" : visibility;
        return "s\u0001" + vis + "\u0001" + subject.getData();
    }

    /** Returns whether {@code scopeKey} is a wildcard {@code all:<vis>} scope. */
    public static boolean isWildcardScope(final String scopeKey) {
        return scopeKind(scopeKey) == 'a';
    }

    /** Returns whether {@code scopeKey} is a version-only {@code any:<vis>} write-generation scope. */
    public static boolean isAnyWriteScope(final String scopeKey) {
        return scopeKey.startsWith("any\u0001");
    }

    /** Extracts the visibility segment embedded in {@code scopeKey}. */
    public static String visibilityOfScope(final String scopeKey) {
        return scopeVisibility(scopeKey);
    }

    /**
     * Extracts atomic visibility label tokens from a visibility expression (splitting on
     * {@code &}, {@code |}, parentheses, quotes, and whitespace). Returns {@code [""]} for an
     * empty/unlabeled expression.
     */
    public static Set<String> visibilityTokens(final String expr) {
        if (expr == null || expr.isEmpty()) {
            return Set.of("");
        }
        final LinkedHashSet<String> tokens = new LinkedHashSet<>();
        final StringBuilder cur = new StringBuilder();
        for (int i = 0; i < expr.length(); i++) {
            final char c = expr.charAt(i);
            if (c == '&' || c == '|' || c == '(' || c == ')' || c == '"' || Character.isWhitespace(c)) {
                if (!cur.isEmpty()) {
                    tokens.add(cur.toString());
                    cur.setLength(0);
                }
            } else {
                cur.append(c);
            }
        }
        if (!cur.isEmpty()) {
            tokens.add(cur.toString());
        }
        return tokens.isEmpty() ? Set.of("") : tokens;
    }

    /**
     * Returns whether two lock/version scopes can conflict: identical scopes, wildcard
     * {@code all:<vis>} vs any scope of the same visibility, or graph vs subject scope of the
     * same visibility. Disjoint visibilities never overlap.
     */
    public static boolean scopesOverlap(final String a, final String b) {
        if (a.equals(b)) {
            return true;
        }
        final String visA = scopeVisibility(a);
        final String visB = scopeVisibility(b);
        if (!visA.equals(visB)) {
            return false;
        }
        final char kindA = scopeKind(a);
        final char kindB = scopeKind(b);
        if (kindA == 'a' || kindB == 'a') {
            return true;
        }
        return kindA != kindB;
    }

    /** Returns whether any scope in {@code a} overlaps any scope in {@code b}. */
    public static boolean scopesOverlap(final Collection<String> a, final Collection<String> b) {
        if (a.isEmpty() || b.isEmpty()) {
            return false;
        }
        for (final String sa : a) {
            for (final String sb : b) {
                if (scopesOverlap(sa, sb)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Reads the current optimistic version for {@code scopeKey} ({@code 0} when never bumped). */
    public long readVersion(final String scopeKey) {
        return readVersion(scopeKey, null);
    }

    /**
     * Reads the optimistic version for {@code scopeKey} as of {@code snapshot} (or the latest
     * committed value when {@code snapshot == null}), ensuring snapshot-isolated transactions
     * observe versions from their snapshot start point for First-Committer-Wins conflict detection.
     */
    public long readVersion(final String scopeKey, final org.tripatha.store.spi.StoreSnapshot snapshot) {
        final byte[] row = verRow(scopeKey);
        final ScanSpec spec = snapshot == null ? VER_SCAN : VER_SCAN.toBuilder().snapshot(snapshot).build();
        final byte[] val = readCell(row, spec);
        return val == null || val.length != Long.BYTES ? 0L : ByteBuffer.wrap(val).getLong();
    }

    /**
     * Acquires exclusive commit leases on all {@code scopeKeys} in sorted order (deadlock-free).
     * If any lock is held by a live transaction, releases all already-acquired leases and throws
     * {@link TxConflictException}.
     */
    public HeldLeases acquireLeases(final String txId, final Collection<String> scopeKeys, final long leaseMs) {
        final AcquireResult res = tryAcquireLeases(txId, scopeKeys, leaseMs, id -> false);
        if (res instanceof AcquireResult.Acquired acquired) {
            return acquired.leases();
        }
        final AcquireResult.NeedsRecovery needs = (AcquireResult.NeedsRecovery) res;
        throw new TxConflictException("Transaction conflict: " + describe(needs.scopeKey())
                + " awaits recovery of transaction " + needs.expiredTxId());
    }

    /**
     * Attempts to acquire exclusive commit leases on all {@code scopeKeys} in sorted order.
     * Whenever an overlapping lock carries an expired lease whose holder still has a pending
     * commit in {@code txlog} ({@code hasPendingJournal}), releases any partial leases and returns
     * {@link AcquireResult.NeedsRecovery} so the caller recovers the expired transaction BEFORE
     * taking over its lock.
     */
    public AcquireResult tryAcquireLeases(final String txId, final Collection<String> scopeKeys,
            final long leaseMs, final Predicate<String> hasPendingJournal) {
        final TreeSet<String> sorted = new TreeSet<>(scopeKeys);
        final Map<byte[], byte[]> held = new LinkedHashMap<>();
        final long now = System.currentTimeMillis();
        final long expiresAtMs = now + leaseMs;
        final byte[] mine = encodeLease(expiresAtMs, txId);
        final Set<String> visibilities = new LinkedHashSet<>();
        boolean acquiresAll = false;
        for (final String key : sorted) {
            visibilities.add(scopeVisibility(key));
            if (scopeKind(key) == 'a') {
                acquiresAll = true;
            }
        }
        // Dekker ordering: publish active-lock slot BEFORE checking lock:all:<vis> so a concurrent
        // wildcard CLEAR ALL or cross-graph commit scanning act: cannot miss this writer.
        final ActiveSlot activeSlot = sorted.isEmpty()
                ? null : claimActiveSlot(txId, visibilities, expiresAtMs, hasPendingJournal);
        try {
            // Check wildcard all-graphs lock for every visibility touched by non-wildcard scopes.
            for (final String vis : visibilities) {
                final String allKey = allGraphsScope(vis);
                if (sorted.contains(allKey)) {
                    continue;
                }
                final byte[] existingAll = readCell(lockRow(allKey), LOCK_SCAN);
                if (existingAll != null && existingAll.length >= Long.BYTES) {
                    final String holder = decodeTxId(existingAll);
                    if (decodeExpiry(existingAll) >= System.currentTimeMillis()) {
                        throw new TxConflictException("Transaction conflict: " + describe(allKey)
                                + " is currently locked by transaction " + holder);
                    }
                    if (hasPendingJournal.test(holder)) {
                        releaseAll(held, activeSlot);
                        return new AcquireResult.NeedsRecovery(holder, allKey);
                    }
                }
            }

            for (final String key : sorted) {
                final byte[] row = lockRow(key);
                if (store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, null, mine)) {
                    held.put(row, mine);
                    continue;
                }
                // Check if the lock was cleanly released (EMPTY sentinel) or expired (crashed writer).
                final byte[] existing = readCell(row, LOCK_SCAN);
                if (existing == null || existing.length == 0) {
                    if (store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, existing, mine)) {
                        held.put(row, mine);
                        continue;
                    }
                    throw new TxConflictException("Transaction conflict acquiring lock on " + describe(key));
                }
                final long existingExpiry = decodeExpiry(existing);
                final String existingTxId = decodeTxId(existing);
                if (existingExpiry < System.currentTimeMillis()) {
                    if (hasPendingJournal.test(existingTxId)) {
                        releaseAll(held, activeSlot);
                        return new AcquireResult.NeedsRecovery(existingTxId, key);
                    }
                    if (store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, existing, mine)) {
                        held.put(row, mine);
                        continue;
                    }
                }
                throw new TxConflictException("Transaction conflict: " + describe(key)
                        + " is currently locked by transaction " + existingTxId);
            }

            // If acquiring an all-graphs lock, ensure no graph/subject lock of the same visibility is live or pending recovery.
            if (acquiresAll) {
                final AcquireResult.NeedsRecovery conflictOrRecovery =
                        checkExistingLocksForWildcard(sorted, txId, hasPendingJournal);
                if (conflictOrRecovery != null) {
                    releaseAll(held, activeSlot);
                    return conflictOrRecovery;
                }
            }

            return new AcquireResult.Acquired(new HeldLeases(txId, leaseMs, held, activeSlot, expiresAtMs));
        } catch (final RuntimeException e) {
            releaseAll(held, activeSlot);
            throw e;
        }
    }

    /**
     * Acquires exclusive recovery leases on {@code scopeKeys} for replaying {@code targetTxId}.
     * Returns {@code null} (without throwing) if any scope is currently held by a live non-target
     * transaction, so recovery never replays onto an actively locked scope.
     */
    public HeldLeases acquireRecoveryLeases(final String recoveryTxId, final String targetTxId,
            final Collection<String> scopeKeys, final long leaseMs, final boolean onlyExpired) {
        final TreeSet<String> sorted = new TreeSet<>(scopeKeys);
        final Map<byte[], byte[]> held = new LinkedHashMap<>();
        final long now = System.currentTimeMillis();
        final long expiresAtMs = now + leaseMs;
        final byte[] mine = encodeLease(expiresAtMs, recoveryTxId);
        final Set<String> visibilities = new LinkedHashSet<>();
        boolean acquiresAll = false;
        for (final String key : sorted) {
            visibilities.add(scopeVisibility(key));
            if (scopeKind(key) == 'a') {
                acquiresAll = true;
            }
        }
        final ActiveSlot activeSlot = sorted.isEmpty()
                ? null : claimActiveSlot(recoveryTxId, visibilities, expiresAtMs, id -> false);
        try {
            // Do not recover a graph/subject transaction while a live wildcard all-graphs lock is held.
            for (final String vis : visibilities) {
                final String allKey = allGraphsScope(vis);
                if (sorted.contains(allKey)) {
                    continue;
                }
                final byte[] existingAll = readCell(lockRow(allKey), LOCK_SCAN);
                if (existingAll != null && existingAll.length >= Long.BYTES
                        && decodeExpiry(existingAll) >= System.currentTimeMillis()
                        && (onlyExpired || !targetTxId.equals(decodeTxId(existingAll)))) {
                    releaseAll(held, activeSlot);
                    return null;
                }
            }

            for (final String key : sorted) {
                final byte[] row = lockRow(key);
                if (store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, null, mine)) {
                    held.put(row, mine);
                    continue;
                }
                final byte[] existing = readCell(row, LOCK_SCAN);
                if (existing == null || existing.length == 0) {
                    if (store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, existing, mine)) {
                        held.put(row, mine);
                        continue;
                    }
                    releaseAll(held, activeSlot);
                    return null;
                }
                final long existingExpiry = decodeExpiry(existing);
                final String existingHolder = decodeTxId(existing);
                final boolean expired = existingExpiry < System.currentTimeMillis();
                final boolean canSteal = expired || (!onlyExpired && targetTxId.equals(existingHolder));
                if (canSteal && store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, existing, mine)) {
                    held.put(row, mine);
                    continue;
                }
                releaseAll(held, activeSlot);
                return null;
            }

            // Do not recover a wildcard all-graphs transaction while any overlapping graph/subject lock is live.
            if (acquiresAll && hasLiveOverlappingLock(sorted, recoveryTxId, targetTxId, onlyExpired)) {
                releaseAll(held, activeSlot);
                return null;
            }
            return new HeldLeases(recoveryTxId, leaseMs, held, activeSlot, expiresAtMs);
        } catch (final RuntimeException e) {
            releaseAll(held, activeSlot);
            throw e;
        }
    }

    private boolean hasLiveOverlappingLock(final Set<String> acquiredScopes, final String selfTxId,
            final String targetTxId, final boolean onlyExpired) {
        final Set<String> wildcardVis = wildcardVisibilities(acquiredScopes);
        if (wildcardVis.isEmpty()) {
            return false;
        }
        final long now = System.currentTimeMillis();
        try (CellScanner cells = store.scan(txLogTable, KeyRange.prefix(ACT_PREFIX), ACT_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final ActiveEntry entry = decodeActiveEntry(cell.value());
                if (entry == null || selfTxId.equals(entry.txId()) || !intersects(wildcardVis, entry.visibilities())) {
                    continue;
                }
                if (entry.expiresAtMs() >= now
                        && (onlyExpired || !targetTxId.equals(entry.txId()))) {
                    return true;
                }
            }
        }
        return false;
    }

    private AcquireResult.NeedsRecovery checkExistingLocksForWildcard(final Set<String> acquiredScopes,
            final String selfTxId, final Predicate<String> hasPendingJournal) {
        final Set<String> wildcardVis = wildcardVisibilities(acquiredScopes);
        if (wildcardVis.isEmpty()) {
            return null;
        }
        final long now = System.currentTimeMillis();
        try (CellScanner cells = store.scan(txLogTable, KeyRange.prefix(ACT_PREFIX), ACT_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] val = cell.value();
                final ActiveEntry entry = decodeActiveEntry(val);
                if (entry == null || selfTxId.equals(entry.txId()) || !intersects(wildcardVis, entry.visibilities())) {
                    continue;
                }
                if (entry.expiresAtMs() >= now) {
                    throw new TxConflictException("Transaction conflict: concurrent commit "
                            + entry.txId() + " holds an overlapping lock");
                }
                if (hasPendingJournal.test(entry.txId())) {
                    final String vis = firstIntersection(wildcardVis, entry.visibilities());
                    return new AcquireResult.NeedsRecovery(entry.txId(), allGraphsScope(vis));
                }
                releaseActiveSlot(cell.row(), val, isOverflowRow(cell.row()));
            }
        }
        return null;
    }

    /**
     * Checks whether any other transaction currently holds a live lock (throws
     * {@link TxConflictException}) or an expired lock with a pending journal entry (returns its
     * {@code txId} for pre-commit recovery) on any scope whose visibility is in
     * {@code visibilities}. Scans only the bounded {@code act:} active-lock registry (O(1) with
     * respect to total historical graphs/subjects).
     */
    public String checkConcurrentLocksForVisibilities(final Set<String> visibilities, final String selfTxId,
            final Predicate<String> hasPendingJournal) {
        if (visibilities.isEmpty()) {
            return null;
        }
        final long now = System.currentTimeMillis();
        try (CellScanner cells = store.scan(txLogTable, KeyRange.prefix(ACT_PREFIX), ACT_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] val = cell.value();
                final ActiveEntry entry = decodeActiveEntry(val);
                if (entry == null || selfTxId.equals(entry.txId()) || !intersects(visibilities, entry.visibilities())) {
                    continue;
                }
                if (entry.expiresAtMs() >= now) {
                    throw new TxConflictException("Transaction conflict: concurrent commit "
                            + entry.txId() + " is in progress");
                }
                if (hasPendingJournal.test(entry.txId())) {
                    return entry.txId();
                }
                releaseActiveSlot(cell.row(), val, isOverflowRow(cell.row()));
            }
        }
        return null;
    }

    /**
     * Checks whether any scope in {@code readOnlyScopes} (scopes observed by reads but not locked
     * for writing) is currently held by another live transaction (throws
     * {@link TxConflictException}) or an expired holder with a pending journal entry (returns its
     * {@code txId}). Prevents committing a value derived from reading a half-applied graph.
     */
    public String checkReadScopeLocks(final Collection<String> readOnlyScopes, final String selfTxId,
            final Predicate<String> hasPendingJournal) {
        for (final String scope : readOnlyScopes) {
            final byte[] val = readCell(lockRow(scope), LOCK_SCAN);
            if (val == null || val.length < Long.BYTES) {
                continue;
            }
            final String holder = decodeTxId(val);
            if (selfTxId.equals(holder)) {
                continue;
            }
            if (decodeExpiry(val) >= System.currentTimeMillis()) {
                throw new TxConflictException("Transaction conflict: read scope " + describe(scope)
                        + " is currently locked by transaction " + holder);
            }
            if (hasPendingJournal.test(holder)) {
                return holder;
            }
        }
        return null;
    }

    /**
     * Verifies that none of the {@code expectedVersions} have changed since the transaction
     * observed them. Must be called while holding leases on all write scopes so no concurrent
     * writer can advance them between verification and bump.
     */
    public void verifyVersions(final Map<String, Long> expectedVersions) {
        for (final Map.Entry<String, Long> entry : expectedVersions.entrySet()) {
            final long current = readVersion(entry.getKey());
            if (current != entry.getValue()) {
                throw new TxConflictException("Optimistic concurrency conflict on " + describe(entry.getKey())
                        + ": expected version " + entry.getValue() + " but found " + current);
            }
        }
    }

    /**
     * Advances the optimistic version of each modified scope so overlapping transactions that
     * observed the prior version fail at commit time.
     */
    public void bumpVersions(final Collection<String> scopeKeys) {
        final TreeSet<String> sorted = new TreeSet<>(scopeKeys);
        for (final String key : sorted) {
            bumpSingleVersion(key);
        }
    }

    /**
     * Advances each scope in {@code bumpScopes} to at least {@code preCommitVersion + 1} (for
     * v2 journal entries with recorded {@code preCommitVersions}), or bumps by 1 when no
     * pre-commit version was recorded (v1 / synthetic journal entries).
     */
    public void bumpVersionsAtLeast(final Map<String, Long> preCommitVersions, final Collection<String> bumpScopes) {
        final TreeSet<String> sorted = new TreeSet<>(bumpScopes);
        for (final String key : sorted) {
            final Long pre = preCommitVersions == null ? null : preCommitVersions.get(key);
            if (pre == null) {
                bumpSingleVersion(key);
                continue;
            }
            final long target = pre + 1L;
            final byte[] row = verRow(key);
            final long current = readVersion(key);
            if (current >= target) {
                continue;
            }
            final byte[] expected = current == 0L ? null : encodeLong(current);
            final byte[] next = encodeLong(target);
            if (!store.compareAndSet(txLogTable, row, VER_CF, VER_CQ, expected, next)) {
                final long reread = readVersion(key);
                if (reread < target) {
                    store.compareAndSet(txLogTable, row, VER_CF, VER_CQ,
                            reread == 0L ? null : encodeLong(reread), next);
                }
            }
        }
    }

    private void bumpSingleVersion(final String key) {
        final byte[] row = verRow(key);
        for (int attempt = 0; attempt < 32; attempt++) {
            final long current = readVersion(key);
            final byte[] expected = current == 0L ? null : encodeLong(current);
            final byte[] next = encodeLong(current + 1L);
            if (store.compareAndSet(txLogTable, row, VER_CF, VER_CQ, expected, next)) {
                return;
            }
        }
        throw new TxConflictException("Failed to advance optimistic version for " + describe(key) + " after 32 attempts");
    }

    /**
     * Writes an already-expired (or test) lease directly for testing crash-abandoned lock takeover.
     */
    public void putLeaseForTest(final String scopeKey, final String txId, final long expiresAtMs) {
        final byte[] row = lockRow(scopeKey);
        final byte[] existing = readCell(row, LOCK_SCAN);
        store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, existing, encodeLease(expiresAtMs, txId));
        claimActiveSlot(txId, Set.of(scopeVisibility(scopeKey)), expiresAtMs, id -> false);
    }

    private ActiveSlot claimActiveSlot(final String txId, final Set<String> visibilities,
            final long expiresAtMs, final Predicate<String> hasPendingJournal) {
        final byte[] val = encodeActiveEntry(expiresAtMs, txId, visibilities);
        final int start = Math.floorMod(txId.hashCode(), ACTIVE_SLOT_COUNT);
        // Pass 1: fast path claiming a free (EMPTY or absent) fixed slot without touching expired ones.
        for (int i = 0; i < ACTIVE_SLOT_COUNT; i++) {
            final byte[] row = ACTIVE_SLOT_ROWS[(start + i) % ACTIVE_SLOT_COUNT];
            if (store.compareAndSet(txLogTable, row, ACT_CF, ACT_CQ, EMPTY, val)) {
                return new ActiveSlot(row, val, false, visibilities);
            }
            if (store.compareAndSet(txLogTable, row, ACT_CF, ACT_CQ, null, val)) {
                return new ActiveSlot(row, val, false, visibilities);
            }
        }
        // Pass 2: all fixed slots were occupied; reclaim any expired slot without a pending journal entry.
        final long now = System.currentTimeMillis();
        for (int i = 0; i < ACTIVE_SLOT_COUNT; i++) {
            final byte[] row = ACTIVE_SLOT_ROWS[(start + i) % ACTIVE_SLOT_COUNT];
            final byte[] existing = readCell(row, ACT_SCAN);
            if (existing == null || existing.length == 0) {
                if (store.compareAndSet(txLogTable, row, ACT_CF, ACT_CQ, existing, val)) {
                    return new ActiveSlot(row, val, false, visibilities);
                }
                continue;
            }
            final ActiveEntry entry = decodeActiveEntry(existing);
            if (entry != null && entry.expiresAtMs() < now && !hasPendingJournal.test(entry.txId())) {
                if (store.compareAndSet(txLogTable, row, ACT_CF, ACT_CQ, existing, val)) {
                    return new ActiveSlot(row, val, false, visibilities);
                }
            }
        }
        // Overflow (> ACTIVE_SLOT_COUNT simultaneous live commits): unique UUID row deleted on release.
        final byte[] overflowRow = ("act:x:" + txId).getBytes(StandardCharsets.UTF_8);
        store.compareAndSet(txLogTable, overflowRow, ACT_CF, ACT_CQ, null, val);
        return new ActiveSlot(overflowRow, val, true, visibilities);
    }

    private void releaseActiveSlot(final byte[] row, final byte[] expectedVal, final boolean overflow) {
        if (row == null) {
            return;
        }
        try {
            // Fixed slots reset to EMPTY (zero tombstones in RocksDB / zero HBase tombstone shadowing);
            // overflow rows have unique UUID keys and are deleted outright.
            store.compareAndSet(txLogTable, row, ACT_CF, ACT_CQ, expectedVal, overflow ? null : EMPTY);
        } catch (final RuntimeException ignored) {
            // Slot will expire naturally if the store is temporarily unreachable.
        }
    }

    private void releaseAll(final Map<byte[], byte[]> held, final ActiveSlot activeSlot) {
        // On RocksDB (sequence-numbered LSM, no same-ms Delete-masks-Put rule), delete lock:<scope>
        // on release so dead lock rows never accumulate on disk and the next acquire succeeds in one CAS.
        // On Accumulo and HBase (MVCC timestamp-ordered cells), reset to EMPTY so rapid
        // release->re-acquire within the same millisecond is never shadowed by a Delete tombstone.
        final byte[] releasedVal = "rocksdb".equals(store.backend()) ? null : EMPTY;
        final List<Map.Entry<byte[], byte[]>> entries = new ArrayList<>(held.entrySet());
        for (int i = entries.size() - 1; i >= 0; i--) {
            final Map.Entry<byte[], byte[]> e = entries.get(i);
            try {
                store.compareAndSet(txLogTable, e.getKey(), LOCK_CF, LOCK_CQ, e.getValue(), releasedVal);
            } catch (final RuntimeException ignored) {
                // Lease will expire naturally if the store is temporarily unreachable.
            }
        }
        if (activeSlot != null) {
            releaseActiveSlot(activeSlot.row(), activeSlot.value(), activeSlot.overflow());
        }
    }

    private static Set<String> wildcardVisibilities(final Set<String> scopes) {
        final Set<String> vis = new LinkedHashSet<>();
        for (final String s : scopes) {
            if (scopeKind(s) == 'a') {
                vis.add(scopeVisibility(s));
            }
        }
        return vis;
    }

    private static boolean intersects(final Set<String> a, final Set<String> b) {
        for (final String s : a) {
            if (b.contains(s)) {
                return true;
            }
        }
        return false;
    }

    private static String firstIntersection(final Set<String> a, final Set<String> b) {
        for (final String s : a) {
            if (b.contains(s)) {
                return s;
            }
        }
        return "";
    }

    private static boolean isOverflowRow(final byte[] row) {
        if (row == null || row.length <= ACT_OVERFLOW_PREFIX.length) {
            return false;
        }
        for (int i = 0; i < ACT_OVERFLOW_PREFIX.length; i++) {
            if (row[i] != ACT_OVERFLOW_PREFIX[i]) {
                return false;
            }
        }
        return true;
    }

    private static byte[] encodeActiveEntry(final long expiresAtMs, final String txId,
            final Set<String> visibilities) {
        final byte[] idBytes = txId.getBytes(StandardCharsets.UTF_8);
        final List<byte[]> visBytes = new ArrayList<>(visibilities.size());
        int size = Long.BYTES + Integer.BYTES + idBytes.length + Integer.BYTES;
        for (final String v : visibilities) {
            final byte[] vb = (v == null ? "" : v).getBytes(StandardCharsets.UTF_8);
            visBytes.add(vb);
            size += Integer.BYTES + vb.length;
        }
        final ByteBuffer buf = ByteBuffer.allocate(size);
        buf.putLong(expiresAtMs);
        buf.putInt(idBytes.length);
        buf.put(idBytes);
        buf.putInt(visBytes.size());
        for (final byte[] vb : visBytes) {
            buf.putInt(vb.length);
            buf.put(vb);
        }
        return buf.array();
    }

    private static ActiveEntry decodeActiveEntry(final byte[] raw) {
        if (raw == null || raw.length < Long.BYTES + Integer.BYTES + Integer.BYTES) {
            return null;
        }
        final ByteBuffer buf = ByteBuffer.wrap(raw);
        final long expiresAtMs = buf.getLong();
        final int idLen = buf.getInt();
        if (idLen < 0 || idLen > buf.remaining()) {
            return null;
        }
        final byte[] idBytes = new byte[idLen];
        buf.get(idBytes);
        if (buf.remaining() < Integer.BYTES) {
            return null;
        }
        final int visCount = buf.getInt();
        if (visCount < 0) {
            return null;
        }
        final Set<String> vis = new LinkedHashSet<>(visCount);
        for (int i = 0; i < visCount; i++) {
            if (buf.remaining() < Integer.BYTES) {
                return null;
            }
            final int vLen = buf.getInt();
            if (vLen < 0 || vLen > buf.remaining()) {
                return null;
            }
            final byte[] vb = new byte[vLen];
            buf.get(vb);
            vis.add(new String(vb, StandardCharsets.UTF_8));
        }
        return new ActiveEntry(expiresAtMs, new String(idBytes, StandardCharsets.UTF_8), vis);
    }

    private byte[] readCell(final byte[] row, final ScanSpec spec) {
        try (CellScanner cells = store.scan(txLogTable, KeyRange.row(row), spec)) {
            if (cells.hasNext()) {
                final Cell cell = cells.next();
                return cell.value();
            }
            return null;
        }
    }

    private static char scopeKind(final String scopeKey) {
        if (scopeKey.startsWith("all\u0001")) {
            return 'a';
        }
        if (scopeKey.startsWith("g\u0001")) {
            return 'g';
        }
        if (scopeKey.startsWith("s\u0001")) {
            return 's';
        }
        return '?';
    }

    private static String scopeVisibility(final String scopeKey) {
        final int first = scopeKey.indexOf('\u0001');
        if (first < 0) {
            return "";
        }
        if (scopeKey.startsWith("all\u0001") || scopeKey.startsWith("any\u0001")) {
            return scopeKey.substring(first + 1);
        }
        final int second = scopeKey.indexOf('\u0001', first + 1);
        return second < 0 ? scopeKey.substring(first + 1) : scopeKey.substring(first + 1, second);
    }

    private static byte[] lockRow(final String scopeKey) {
        return ("lock:" + scopeKey).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] verRow(final String scopeKey) {
        return ("ver:" + scopeKey).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] encodeLong(final long v) {
        return ByteBuffer.allocate(Long.BYTES).putLong(v).array();
    }

    private static byte[] encodeLease(final long expiresAtMs, final String txId) {
        final byte[] id = txId.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(Long.BYTES + id.length).putLong(expiresAtMs).put(id).array();
    }

    private static long decodeExpiry(final byte[] lease) {
        if (lease.length < Long.BYTES) {
            return 0L;
        }
        return ByteBuffer.wrap(lease, 0, Long.BYTES).getLong();
    }

    private static String decodeTxId(final byte[] lease) {
        if (lease.length <= Long.BYTES) {
            return "<unknown>";
        }
        return new String(Arrays.copyOfRange(lease, Long.BYTES, lease.length), StandardCharsets.UTF_8);
    }

    private static String describe(final String scopeKey) {
        return scopeKey.replace('\u0001', ':');
    }

    /**
     * Auto-closeable handle managing exclusive commit leases with optional background heartbeat
     * renewal and CAS-based ownership fencing.
     */
    public final class HeldLeases implements AutoCloseable {
        private final Object stateLock = new Object();
        private final String txId;
        private final long leaseMs;
        private final Map<byte[], byte[]> held;
        private ActiveSlot activeSlot;
        private volatile long expiresAtMs;
        private volatile boolean released;
        private volatile boolean lost;
        private ScheduledFuture<?> renewalTask;
        private LongConsumer onRenew;

        private HeldLeases(final String txId, final long leaseMs, final Map<byte[], byte[]> held,
                final ActiveSlot activeSlot, final long expiresAtMs) {
            this.txId = txId;
            this.leaseMs = leaseMs;
            this.held = held;
            this.activeSlot = activeSlot;
            this.expiresAtMs = expiresAtMs;
        }

        /** Transaction id owning these leases. */
        public String txId() {
            return txId;
        }

        /** Epoch millis when these leases currently expire. */
        public long expiresAtMs() {
            return expiresAtMs;
        }

        /** Returns {@code true} if renewal failed or ownership was detected as lost. */
        public boolean isLost() {
            return lost;
        }

        /** Registers a callback invoked with the new expiry timestamp after each successful renewal. */
        public void setOnRenew(final LongConsumer callback) {
            synchronized (stateLock) {
                this.onRenew = callback;
            }
        }

        /**
         * Starts background CAS renewal every {@code leaseMs / 3} (clamped to {@code [50 ms, 10 s]})
         * so long-running commits (such as large graph drops) keep their lock and journal alive.
         */
        public void startRenewal() {
            synchronized (stateLock) {
                if (released || lost || renewalTask != null || leaseMs <= 0L || held.isEmpty()) {
                    return;
                }
                final long intervalMs = Math.max(50L, Math.min(leaseMs / 3L, 10_000L));
                renewalTask = RENEW_EXECUTOR.scheduleWithFixedDelay(this::renewQuietly,
                        intervalMs, intervalMs, TimeUnit.MILLISECONDS);
            }
        }

        /** Stops background renewal (used on close and by tests simulating a GC pause or partition). */
        public void stopRenewal() {
            final ScheduledFuture<?> task;
            synchronized (stateLock) {
                task = renewalTask;
                renewalTask = null;
            }
            if (task != null) {
                task.cancel(false);
            }
        }

        private void renewQuietly() {
            try {
                if (!renew()) {
                    stopRenewal();
                }
            } catch (final RuntimeException e) {
                log.warn("Lease renewal failed for transaction {}: {}", txId, e.getMessage());
            }
        }

        /**
         * Renews every held lock row via CAS and notifies {@link #onRenew}. Returns {@code false}
         * (marking the lease lost if stolen or expired) when renewal cannot continue.
         */
        public boolean renew() {
            synchronized (stateLock) {
                if (released || lost) {
                    return false;
                }
                final long now = System.currentTimeMillis();
                if (now >= expiresAtMs) {
                    lost = true;
                    return false;
                }
                final long newExpiry = now + leaseMs;
                final byte[] nextVal = encodeLease(newExpiry, txId);
                for (final Map.Entry<byte[], byte[]> e : held.entrySet()) {
                    if (!store.compareAndSet(txLogTable, e.getKey(), LOCK_CF, LOCK_CQ, e.getValue(), nextVal)) {
                        lost = true;
                        return false;
                    }
                    e.setValue(nextVal);
                }
                if (activeSlot != null) {
                    final byte[] nextActive = encodeActiveEntry(newExpiry, txId, activeSlot.visibilities());
                    if (!store.compareAndSet(txLogTable, activeSlot.row(), ACT_CF, ACT_CQ,
                            activeSlot.value(), nextActive)) {
                        lost = true;
                        return false;
                    }
                    activeSlot = new ActiveSlot(activeSlot.row(), nextActive, activeSlot.overflow(),
                            activeSlot.visibilities());
                }
                expiresAtMs = newExpiry;
                final LongConsumer callback = onRenew;
                if (callback != null) {
                    try {
                        callback.accept(newExpiry);
                    } catch (final RuntimeException e) {
                        log.warn("Journal lease renewal failed for transaction {}: {}", txId, e.getMessage());
                    }
                }
                return true;
            }
        }

        /** Fast in-memory check without store I/O. Throws {@link TxConflictException} if lost/expired. */
        public void assertFast() {
            if (released || lost || System.currentTimeMillis() >= expiresAtMs) {
                lost = true;
                throw new TxConflictException("Transaction commit lease expired or was lost for " + txId);
            }
        }

        /**
         * Full store-backed fencing check: throws {@link TxConflictException} if any lease expired
         * or is no longer owned by this transaction in {@code <prefix>txlog}.
         */
        public void assertHeld() {
            if (!verifyHeld()) {
                throw new TxConflictException("Transaction commit lease expired or was stolen for " + txId);
            }
        }

        /**
         * Verifies that all leases in this handle have not expired and are still owned by this
         * transaction in {@code <prefix>txlog}.
         */
        public boolean verifyHeld() {
            synchronized (stateLock) {
                if (released || lost || System.currentTimeMillis() >= expiresAtMs) {
                    lost = true;
                    return false;
                }
                for (final Map.Entry<byte[], byte[]> e : held.entrySet()) {
                    final byte[] current = readCell(e.getKey(), LOCK_SCAN);
                    if (!Arrays.equals(current, e.getValue())) {
                        lost = true;
                        return false;
                    }
                }
                if (System.currentTimeMillis() >= expiresAtMs) {
                    lost = true;
                    return false;
                }
                return true;
            }
        }

        @Override
        public void close() {
            stopRenewal();
            final Map<byte[], byte[]> snapshot;
            final ActiveSlot slotSnapshot;
            synchronized (stateLock) {
                if (released) {
                    return;
                }
                released = true;
                snapshot = new LinkedHashMap<>(held);
                slotSnapshot = activeSlot;
            }
            releaseAll(snapshot, slotSnapshot);
        }
    }
}
