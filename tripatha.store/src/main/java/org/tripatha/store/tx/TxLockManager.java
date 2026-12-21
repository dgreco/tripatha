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
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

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
 *       atomically stolen via CAS so a crashed writer never causes a permanent deadlock.</li>
 *   <li>{@code ver:<scopeKey>}, family {@code v}, qualifier {@code ver}: monotonically increasing
 *       8-byte version counter checked at commit time against the version observed when the
 *       transaction started or first touched that scope, preventing lost updates across
 *       overlapping transactions.</li>
 * </ul>
 *
 * <p>Scope keys include the connection's visibility expression so tenants writing with disjoint
 * visibility labels do not block or signal each other.
 */
public final class TxLockManager {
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
        final TreeSet<String> sorted = new TreeSet<>(scopeKeys);
        final Map<byte[], byte[]> held = new LinkedHashMap<>();
        final long now = System.currentTimeMillis();
        final byte[] mine = encodeLease(now + leaseMs, txId);
        try {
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
                if (existingExpiry < System.currentTimeMillis()) {
                    if (store.compareAndSet(txLogTable, row, LOCK_CF, LOCK_CQ, existing, mine)) {
                        held.put(row, mine);
                        continue;
                    }
                }
                throw new TxConflictException("Transaction conflict: " + describe(key)
                        + " is currently locked by transaction " + decodeTxId(existing));
            }
            return new HeldLeases(held);
        } catch (final RuntimeException e) {
            releaseAll(held);
            throw e;
        }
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
        private boolean released;

        private HeldLeases(final Map<byte[], byte[]> held) {
            this.held = held;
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
