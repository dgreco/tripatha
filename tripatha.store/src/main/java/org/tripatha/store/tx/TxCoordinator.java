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
import java.util.Map;
import java.util.Set;
import java.util.UUID;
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
 *   <li>Acquire sorted-key commit leases (when {@link TxLockMode} != {@code NONE}).</li>
 *   <li>Verify all observed optimistic versions have not advanced (OCC lost-update detection).</li>
 *   <li>Resolve the concrete {@link TxBatch} while holding locks (so deletes see exact cells).</li>
 *   <li>Write the {@code COMMITTED} record to {@code <prefix>txlog} (when {@code tx.journal=true}).</li>
 *   <li>Apply the batch to {@code spo}, {@code po}, {@code osp}, {@code graphs}, {@code eval}, and
 *       secondary indexes, and flush.</li>
 *   <li>Advance optimistic version counters for all modified scopes.</li>
 *   <li>Delete the completed journal entry and release leases in {@code finally}.</li>
 * </ol>
 */
public final class TxCoordinator {
    private final Store store;
    private final String txLogTable;
    private final TxLockManager locks;
    private final TxJournal journal;

    public TxCoordinator(final Store store, final String txLogTable) {
        this.store = store;
        this.txLogTable = txLogTable;
        this.locks = new TxLockManager(store, txLogTable);
        this.journal = new TxJournal(store, txLogTable);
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
     */
    public void commit(final String txId, final StoreRdfConfiguration conf, final Set<String> lockScopes,
            final Map<String, Long> expectedVersions, final Collection<String> bumpScopes,
            final Supplier<TxBatch> batchResolver, final java.util.function.Consumer<TxBatch> applier) {
        final TxLockMode mode = TxLockMode.parse(conf.getTxLocking());
        final boolean useJournal = conf.isTxJournal();
        final long leaseMs = conf.getTxLockLeaseMs();
        if (mode != TxLockMode.NONE || useJournal) {
            ensureTable();
        }
        try (TxLockManager.HeldLeases held = mode != TxLockMode.NONE && !lockScopes.isEmpty()
                ? locks.acquireLeases(txId, lockScopes, leaseMs) : null) {
            if (mode != TxLockMode.NONE && !expectedVersions.isEmpty()) {
                locks.verifyVersions(expectedVersions);
            }
            final TxBatch batch = batchResolver.get();
            if (batch == null || batch.isEmpty()) {
                return;
            }
            if (useJournal) {
                journal.writeCommitted(batch, leaseMs);
            }
            applier.accept(batch);
            if (mode != TxLockMode.NONE && !bumpScopes.isEmpty()) {
                locks.bumpVersions(bumpScopes);
            }
            if (useJournal) {
                journal.markComplete(txId);
            }
        }
    }
}
