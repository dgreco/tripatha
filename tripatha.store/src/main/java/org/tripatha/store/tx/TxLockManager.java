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
import java.util.function.Predicate;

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
 *       interleaving writes to the same graph or subject. Stale leases whose expiry has passed are
 *       atomically stolen via CAS only after any pending journal record for the expired holder has
 *       been recovered.</li>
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
    private static final byte[] LOCK_PREFIX = "lock:".getBytes(StandardCharsets.UTF_8);
    private static final byte[] LOCK_CF = "l".getBytes(StandardCharsets.UTF_8);
    private static final byte[] LOCK_CQ = "lease".getBytes(StandardCharsets.UTF_8);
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

    /** Scope key for one subject IRI, scoped by visibility. */
    public static String subjectScope(final RyaIRI subject, final String visibility) {
        final String vis = visibility == null ? "" : visibility;
        return "s\u0001" + vis + "\u0001" + subject.getData();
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
                if (existingAll != null) {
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
                // Check if the existing holder's lease has expired (crashed writer).
                final byte[] existing = readCell(row, LOCK_SCAN);
                if (existing == null) {
                    // Released between our CAS and read: retry once.
                    if (store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, null, mine)) {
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

            return new AcquireResult.Acquired(new HeldLeases(held, expiresAtMs));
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
                if (existingAll != null && decodeExpiry(existingAll) >= System.currentTimeMillis()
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
                if (existing == null) {
                    if (store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, null, mine)) {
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
            return new HeldLeases(held, expiresAtMs);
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
        final long current = readVersion(key);
        final byte[] expected = current == 0L ? null : encodeLong(current);
        final byte[] next = encodeLong(current + 1L);
        if (!store.compareAndSet(txLogTable, row, VER_CF, VER_CQ, expected, next)) {
            // Retry once in case a concurrent non-overlapping lease touched an auxiliary scope.
            final long reread = readVersion(key);
            store.compareAndSet(txLogTable, row, VER_CF, VER_CQ,
                    reread == 0L ? null : encodeLong(reread), encodeLong(reread + 1L));
        }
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
        // Release in reverse order using CAS so we never delete a lease stolen after expiry.
        final List<Map.Entry<byte[], byte[]>> entries = new ArrayList<>(held.entrySet());
        for (int i = entries.size() - 1; i >= 0; i--) {
            final Map.Entry<byte[], byte[]> e = entries.get(i);
            try {
                store.compareAndSet(txLogTable, e.getKey(), LOCK_CF, LOCK_CQ, e.getValue(), null);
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
        if (scopeKey.startsWith("all\u0001")) {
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

    /** Auto-closeable handle releasing all acquired commit leases safely via CAS. */
    public final class HeldLeases implements AutoCloseable {
        private final Map<byte[], byte[]> held;
        private final long expiresAtMs;
        private boolean released;

        private HeldLeases(final Map<byte[], byte[]> held, final long expiresAtMs) {
            this.held = held;
            this.expiresAtMs = expiresAtMs;
        }

        /** Epoch millis when these leases expire. */
        public long expiresAtMs() {
            return expiresAtMs;
        }

        /**
         * Verifies that all leases in this handle have not expired and are still owned by this
         * transaction in {@code <prefix>txlog}. Used as a pre-commit fencing check before writing
         * {@code COMMITTED} to the journal.
         */
        public boolean verifyHeld() {
            if (released || System.currentTimeMillis() >= expiresAtMs) {
                return false;
            }
            for (final Map.Entry<byte[], byte[]> e : held.entrySet()) {
                final byte[] current = readCell(e.getKey(), LOCK_SCAN);
                if (!Arrays.equals(current, e.getValue())) {
                    return false;
                }
            }
            return System.currentTimeMillis() < expiresAtMs;
        }

        @Override
        public void close() {
            if (!released) {
                released = true;
                releaseAll(held);
            }
        }
    }
}
