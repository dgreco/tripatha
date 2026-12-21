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
    private static final byte[] EMPTY = new byte[0];
    private static final byte[] VER_CF = "v".getBytes(StandardCharsets.UTF_8);
    private static final byte[] VER_CQ = "ver".getBytes(StandardCharsets.UTF_8);
    private static final ScanSpec LOCK_SCAN = ScanSpec.builder(Auths.NONE).column(LOCK_CF, LOCK_CQ).build();
    private static final ScanSpec VER_SCAN = ScanSpec.builder(Auths.NONE).column(VER_CF, VER_CQ).build();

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
        try {
            // Check wildcard all-graphs lock for every visibility touched by non-wildcard scopes.
            final Set<String> visibilities = new LinkedHashSet<>();
            boolean acquiresAll = false;
            for (final String key : sorted) {
                visibilities.add(scopeVisibility(key));
                if (scopeKind(key) == 'a') {
                    acquiresAll = true;
                }
            }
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
                        releaseAll(held);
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
                final AcquireResult.NeedsRecovery conflictOrRecovery = checkExistingLocksForWildcard(sorted, hasPendingJournal);
                if (conflictOrRecovery != null) {
                    releaseAll(held);
                    return conflictOrRecovery;
                }
            }

            return new AcquireResult.Acquired(new HeldLeases(txId, leaseMs, held, expiresAtMs));
        } catch (final RuntimeException e) {
            releaseAll(held);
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
        try {
            // Do not recover a graph/subject transaction while a live wildcard all-graphs lock is held.
            final Set<String> visibilities = new LinkedHashSet<>();
            boolean acquiresAll = false;
            for (final String key : sorted) {
                visibilities.add(scopeVisibility(key));
                if (scopeKind(key) == 'a') {
                    acquiresAll = true;
                }
            }
            for (final String vis : visibilities) {
                final String allKey = allGraphsScope(vis);
                if (sorted.contains(allKey)) {
                    continue;
                }
                final byte[] existingAll = readCell(lockRow(allKey), LOCK_SCAN);
                if (existingAll != null && existingAll.length >= Long.BYTES
                        && decodeExpiry(existingAll) >= System.currentTimeMillis()
                        && (onlyExpired || !targetTxId.equals(decodeTxId(existingAll)))) {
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
                    releaseAll(held);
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
                releaseAll(held);
                return null;
            }

            // Do not recover a wildcard all-graphs transaction while any overlapping graph/subject lock is live.
            if (acquiresAll && hasLiveOverlappingLock(sorted, targetTxId, onlyExpired)) {
                releaseAll(held);
                return null;
            }
            return new HeldLeases(recoveryTxId, leaseMs, held, expiresAtMs);
        } catch (final RuntimeException e) {
            releaseAll(held);
            throw e;
        }
    }

    private boolean hasLiveOverlappingLock(final Set<String> acquiredScopes, final String targetTxId,
            final boolean onlyExpired) {
        try (CellScanner cells = store.scan(txLogTable, KeyRange.prefix(LOCK_PREFIX), LOCK_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] row = cell.row();
                if (row.length <= LOCK_PREFIX.length) {
                    continue;
                }
                final String scope = new String(row, LOCK_PREFIX.length, row.length - LOCK_PREFIX.length,
                        StandardCharsets.UTF_8);
                if (acquiredScopes.contains(scope) || !scopesOverlap(acquiredScopes, List.of(scope))) {
                    continue;
                }
                final byte[] val = cell.value();
                if (val == null || val.length < Long.BYTES) {
                    continue;
                }
                if (decodeExpiry(val) >= System.currentTimeMillis()
                        && (onlyExpired || !targetTxId.equals(decodeTxId(val)))) {
                    return true;
                }
            }
        }
        return false;
    }

    private AcquireResult.NeedsRecovery checkExistingLocksForWildcard(final Set<String> acquiredScopes,
            final Predicate<String> hasPendingJournal) {
        try (CellScanner cells = store.scan(txLogTable, KeyRange.prefix(LOCK_PREFIX), LOCK_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] row = cell.row();
                if (row.length <= LOCK_PREFIX.length) {
                    continue;
                }
                final String scope = new String(row, LOCK_PREFIX.length, row.length - LOCK_PREFIX.length,
                        StandardCharsets.UTF_8);
                if (acquiredScopes.contains(scope) || !scopesOverlap(acquiredScopes, List.of(scope))) {
                    continue;
                }
                final byte[] val = cell.value();
                if (val == null || val.length < Long.BYTES) {
                    continue;
                }
                final String holder = decodeTxId(val);
                if (decodeExpiry(val) >= System.currentTimeMillis()) {
                    throw new TxConflictException("Transaction conflict: " + describe(scope)
                            + " is currently locked by transaction " + holder);
                }
                if (hasPendingJournal.test(holder)) {
                    return new AcquireResult.NeedsRecovery(holder, scope);
                }
            }
        }
        return null;
    }

    /**
     * Checks whether any other transaction currently holds a live lock (throws
     * {@link TxConflictException}) or an expired lock with a pending journal entry (returns its
     * {@code txId} for pre-commit recovery) on any scope whose visibility is in
     * {@code visibilities}. Used when a committing transaction read across all graphs
     * ({@code GRAPH ?g}, unscoped {@code SELECT}, {@code size()}, {@code getContextIDs()}) so it
     * cannot commit a result computed from another transaction's half-applied write on a cluster.
     */
    public String checkConcurrentLocksForVisibilities(final Set<String> visibilities, final String selfTxId,
            final Predicate<String> hasPendingJournal) {
        if (visibilities.isEmpty()) {
            return null;
        }
        try (CellScanner cells = store.scan(txLogTable, KeyRange.prefix(LOCK_PREFIX), LOCK_SCAN)) {
            while (cells.hasNext()) {
                final Cell cell = cells.next();
                final byte[] row = cell.row();
                if (row.length <= LOCK_PREFIX.length) {
                    continue;
                }
                final byte[] val = cell.value();
                if (val == null || val.length < Long.BYTES) {
                    continue;
                }
                final String holder = decodeTxId(val);
                if (selfTxId.equals(holder)) {
                    continue;
                }
                final String scope = new String(row, LOCK_PREFIX.length, row.length - LOCK_PREFIX.length,
                        StandardCharsets.UTF_8);
                if (!visibilities.contains(scopeVisibility(scope))) {
                    continue;
                }
                if (decodeExpiry(val) >= System.currentTimeMillis()) {
                    throw new TxConflictException("Transaction conflict: concurrent commit " + holder
                            + " is in progress on " + describe(scope));
                }
                if (hasPendingJournal.test(holder)) {
                    return holder;
                }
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
     * Writes an already-expired lease directly for testing crash-abandoned lock takeover.
     */
    public void putLeaseForTest(final String scopeKey, final String txId, final long expiresAtMs) {
        final byte[] row = lockRow(scopeKey);
        final byte[] existing = readCell(row, LOCK_SCAN);
        store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, existing, encodeLease(expiresAtMs, txId));
    }

    private void releaseAll(final Map<byte[], byte[]> held) {
        // Release in reverse order using CAS to EMPTY (not Delete) so rapid release->re-acquire
        // within the same millisecond is never shadowed by an HBase DeleteColumn tombstone.
        final List<Map.Entry<byte[], byte[]>> entries = new ArrayList<>(held.entrySet());
        for (int i = entries.size() - 1; i >= 0; i--) {
            final Map.Entry<byte[], byte[]> e = entries.get(i);
            try {
                store.compareAndSet(txLogTable, e.getKey(), LOCK_CF, LOCK_CQ, e.getValue(), EMPTY);
            } catch (final RuntimeException ignored) {
                // Lease will expire naturally if the store is temporarily unreachable.
            }
        }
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
        private volatile long expiresAtMs;
        private volatile boolean released;
        private volatile boolean lost;
        private ScheduledFuture<?> renewalTask;
        private LongConsumer onRenew;

        private HeldLeases(final String txId, final long leaseMs, final Map<byte[], byte[]> held,
                final long expiresAtMs) {
            this.txId = txId;
            this.leaseMs = leaseMs;
            this.held = held;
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
            synchronized (stateLock) {
                if (released) {
                    return;
                }
                released = true;
                snapshot = new LinkedHashMap<>(held);
            }
            releaseAll(snapshot);
        }
    }
}
