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
package org.tripatha.rdftriplestore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.sail.SailConflictException;
import org.junit.jupiter.api.Test;
import org.tripatha.RyaSailITBase;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.resolver.RdfToRyaConversions;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.RyaStoreEvalStatsDAO;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.tx.TxBatch;
import org.tripatha.store.tx.TxLockManager;

/**
 * End-to-end tests for Tripatha's Levels 1–3 transactional prototype on the active backend:
 * <ul>
 *   <li>Level 1: connection-scoped write buffering, real {@code rollback()}, read-your-own-writes;</li>
 *   <li>Level 2: {@code <prefix>txlog} commit journal and idempotent crash recovery;</li>
 *   <li>Level 3: optimistic concurrency control ({@code graph} and {@code subject} locking),
 *       expired-lease takeover, and visibility-scoped tenant isolation.</li>
 * </ul>
 */
public class TransactionIT extends RyaSailITBase {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final IRI ALICE = VF.createIRI("urn:alice");
    private static final IRI BOB = VF.createIRI("urn:bob");
    private static final IRI STATE = VF.createIRI("urn:state");
    private static final IRI KNOWS = VF.createIRI("urn:knows");
    private static final IRI G1 = VF.createIRI("urn:graph1");
    private static final IRI G2 = VF.createIRI("urn:graph2");

    private StoreRdfConfiguration txConf(final String locking) {
        final StoreRdfConfiguration conf = newConf();
        conf.setTxEnabled(true);
        conf.setTxJournal(true);
        conf.setTxLocking(locking);
        return conf;
    }

    @Test
    public void rollbackUndoesBufferedAddsDeletesAndClears() {
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), txConf("graph"));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("initial"), G1);
                c.commit();
            }

            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(BOB, STATE, VF.createLiteral("staged"), G2);
                c.remove(ALICE, STATE, null, G1);

                // Read-your-own-writes inside the open transaction.
                assertFalse(c.hasStatement(ALICE, STATE, null, false, G1));
                assertTrue(c.hasStatement(BOB, STATE, VF.createLiteral("staged"), false, G2));
                assertEquals(1L, c.size());
                assertEquals(Set.of(G2), new HashSet<>(c.getContextIDs().stream().toList()));
                assertEquals(Set.of("staged"), selectStates(c));

                c.rollback();
            }

            // Store is completely unchanged after rollback.
            try (SailRepositoryConnection c = repo.getConnection()) {
                assertTrue(c.hasStatement(ALICE, STATE, VF.createLiteral("initial"), false, G1));
                assertFalse(c.hasStatement(BOB, STATE, null, false, G2));
                assertEquals(1L, c.size());
                assertEquals(Set.of("initial"), selectStates(c));
            }
        } finally {
            repo.shutDown();
        }
    }

    @Test
    public void commitAppliesDeletesAndReAddsAndDrainsTxLog() {
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), txConf("graph"));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("v1"));
                c.commit();
            }

            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.remove(ALICE, STATE, VF.createLiteral("v1"));
                c.add(ALICE, STATE, VF.createLiteral("v2"));
                // Also add and cancel a transient statement within the same transaction.
                c.add(BOB, STATE, VF.createLiteral("transient"));
                c.remove(BOB, STATE, VF.createLiteral("transient"));
                assertEquals(Set.of("v2"), selectStates(c));
                c.commit();
            }

            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(Set.of("v2"), selectStates(c));
                assertFalse(c.hasStatement(BOB, STATE, null, false));
            }

            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            assertTrue(dao.txCoordinator().journal().listPending(false, System.currentTimeMillis()).isEmpty(),
                    "completed transactions must be removed from txlog");
        } finally {
            repo.shutDown();
        }
    }

    @Test
    public void journalCrashRecoveryConvergesAllTablesAndIsIdempotent() {
        final StoreRdfConfiguration conf = txConf("graph");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final long now = System.currentTimeMillis();
            final RyaStatement s1 = new RyaStatement(new RyaIRI(ALICE.stringValue()), new RyaIRI(KNOWS.stringValue()),
                    new RyaIRI(BOB.stringValue()), new RyaIRI(G1.stringValue()), null, null, null, now);
            final RyaStatement s2 = new RyaStatement(new RyaIRI(BOB.stringValue()), new RyaIRI(STATE.stringValue()),
                    new RyaType("recovered"), new RyaIRI(G1.stringValue()), null, null, null, now);
            final TxBatch crashed = new TxBatch("crashed-tx-1", "", List.of(
                    new TxBatch.Add(s1), new TxBatch.Add(s2)));

            // Simulate a crash right after writing COMMITTED to txlog (lease already expired).
            dao.txCoordinator().journal().writeCommittedAt(crashed, now - 60_000L, now - 1_000L);
            assertEquals(1, dao.txCoordinator().journal().listPending(true, now).size());

            // Recover: all three tables (spo, po, osp) and graphs must converge, and txlog drains.
            assertEquals(1, dao.recoverTransactions(true));
            assertTrue(dao.txCoordinator().journal().listPending(false, System.currentTimeMillis()).isEmpty());

            try (SailRepositoryConnection c = repo.getConnection()) {
                // spo lookup (bound subject)
                assertTrue(c.hasStatement(ALICE, KNOWS, BOB, false, G1));
                // po lookup (bound predicate + object)
                assertEquals(1, c.getStatements(null, STATE, VF.createLiteral("recovered"), false).stream().count());
                // osp lookup (bound object)
                assertEquals(1, c.getStatements(null, null, BOB, false).stream().count());
                assertEquals(Set.of(G1), new HashSet<>(c.getContextIDs().stream().toList()));
            }

            // Replaying the same batch again (simulating crash after partial/full apply) stays idempotent.
            dao.txCoordinator().journal().writeCommittedAt(crashed, now - 60_000L, now - 1_000L);
            assertEquals(1, dao.recoverTransactions(true));
            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(2L, c.size());
            }
        } finally {
            repo.shutDown();
        }
    }

    @Test
    public void graphLevelOccDetectsConflictAndAllowsDisjointGraphs() {
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), txConf("graph"));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            // Overlapping transactions on the SAME graph G1 -> second commit fails with SailConflictException.
            try (SailRepositoryConnection c1 = repo.getConnection();
                 SailRepositoryConnection c2 = repo.getConnection()) {
                c1.begin();
                c2.begin();
                c1.add(ALICE, STATE, VF.createLiteral("from-c1"), G1);
                c2.add(BOB, STATE, VF.createLiteral("from-c2"), G1);

                c1.commit();
                final RepositoryException err = assertThrows(RepositoryException.class, c2::commit);
                assertTrue(hasCause(err, SailConflictException.class), () -> "Expected SailConflictException, got: " + err);
                c2.rollback();
            }

            // Overlapping transactions on DISJOINT graphs G1 and G2 -> BOTH commit cleanly.
            try (SailRepositoryConnection c1 = repo.getConnection();
                 SailRepositoryConnection c2 = repo.getConnection()) {
                c1.begin();
                c2.begin();
                c1.add(ALICE, STATE, VF.createLiteral("g1-ok"), G1);
                c2.add(BOB, STATE, VF.createLiteral("g2-ok"), G2);

                c1.commit();
                c2.commit();
            }

            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertTrue(verify.hasStatement(ALICE, STATE, VF.createLiteral("g1-ok"), false, G1));
                assertTrue(verify.hasStatement(BOB, STATE, VF.createLiteral("g2-ok"), false, G2));
                assertFalse(verify.hasStatement(BOB, STATE, VF.createLiteral("from-c2"), false, G1));
            }
        } finally {
            repo.shutDown();
        }
    }

    @Test
    public void subjectLevelOccDetectsSameSubjectConflictAndAllowsDifferentSubjects() {
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), txConf("subject"));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            // Same subject ALICE in default graph -> conflict.
            try (SailRepositoryConnection c1 = repo.getConnection();
                 SailRepositoryConnection c2 = repo.getConnection()) {
                c1.begin();
                c2.begin();
                c1.add(ALICE, STATE, VF.createLiteral("c1"));
                c2.add(ALICE, STATE, VF.createLiteral("c2"));

                c1.commit();
                final RepositoryException err = assertThrows(RepositoryException.class, c2::commit);
                assertTrue(hasCause(err, SailConflictException.class), () -> "Expected SailConflictException, got: " + err);
                c2.rollback();
            }

            // Different subjects ALICE vs BOB in default graph -> both commit cleanly.
            try (SailRepositoryConnection c1 = repo.getConnection();
                 SailRepositoryConnection c2 = repo.getConnection()) {
                c1.begin();
                c2.begin();
                c1.add(ALICE, KNOWS, BOB);
                c2.add(BOB, STATE, VF.createLiteral("bob-ok"));

                c1.commit();
                c2.commit();
            }

            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertTrue(verify.hasStatement(ALICE, KNOWS, BOB, false));
                assertTrue(verify.hasStatement(BOB, STATE, VF.createLiteral("bob-ok"), false));
                assertFalse(verify.hasStatement(ALICE, STATE, VF.createLiteral("c2"), false));
            }
        } finally {
            repo.shutDown();
        }
    }

    @Test
    public void expiredLeaseIsTakenOverCleanly() {
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), txConf("graph"));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final String scope = TxLockManager.graphScope(new RyaIRI(G1.stringValue()), "");
            // Simulate a crashed writer that died leaving an expired lease on G1.
            dao.txCoordinator().locks().putLeaseForTest(scope, "dead-writer-tx", System.currentTimeMillis() - 5_000L);

            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("after-takeover"), G1);
                c.commit();
            }

            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertTrue(verify.hasStatement(ALICE, STATE, VF.createLiteral("after-takeover"), false, G1));
            }
        } finally {
            repo.shutDown();
        }
    }

    @Test
    public void visibilityScopedLocksIsolateTenantsOnSameGraph() {
        grantAuthorizations("TENANT_A", "TENANT_B");
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setAuths("TENANT_A", "TENANT_B");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            try (SailRepositoryConnection cA = repo.getConnection();
                 SailRepositoryConnection cB = repo.getConnection()) {
                final var confA = ((RdfCloudTripleStoreConnection<?>) cA.getSailConnection()).getConf();
                final var confB = ((RdfCloudTripleStoreConnection<?>) cB.getSailConnection()).getConf();
                confA.setAuths("TENANT_A");
                confA.setCv("TENANT_A");
                confB.setAuths("TENANT_B");
                confB.setCv("TENANT_B");

                cA.begin();
                cB.begin();
                cA.add(ALICE, STATE, VF.createLiteral("a-secret"), G1);
                cB.add(BOB, STATE, VF.createLiteral("b-secret"), G1);

                // Disjoint tenants (neither can read the other's label) must not conflict on G1.
                cA.commit();
                cB.commit();
            }

            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertTrue(verify.hasStatement(ALICE, STATE, VF.createLiteral("a-secret"), false, G1));
                assertTrue(verify.hasStatement(BOB, STATE, VF.createLiteral("b-secret"), false, G1));
            }
        } finally {
            repo.shutDown();
        }
    }

    @Test
    public void sparqlUpdateDeleteInsertWhereSupportsCommitAndRollback() {
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), txConf("graph"));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("draft"));
                c.commit();
            }

            final String update = "DELETE { ?s <urn:state> \"draft\" } INSERT { ?s <urn:state> \"published\" } "
                    + "WHERE { ?s <urn:state> \"draft\" }";

            // Run inside a transaction and roll back -> still "draft".
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.prepareUpdate(QueryLanguage.SPARQL, update).execute();
                assertEquals(Set.of("published"), selectStates(c));
                c.rollback();
            }
            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(Set.of("draft"), selectStates(c));
            }

            // Run inside a transaction and commit -> "published".
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.prepareUpdate(QueryLanguage.SPARQL, update).execute();
                c.commit();
            }
            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(Set.of("published"), selectStates(c));
            }
        } finally {
            repo.shutDown();
        }
    }

    @Test
    public void nativeSnapshotIsolationHidesConcurrentCommits() {
        org.junit.jupiter.api.Assumptions.assumeTrue(getStore().supportsSnapshots(),
                "native Snapshot Isolation runs on snapshot-capable backends (RocksDB)");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), txConf("graph"));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            assertTrue(sail.getSupportedIsolationLevels().contains(
                    org.eclipse.rdf4j.common.transaction.IsolationLevels.SNAPSHOT));
            try (SailRepositoryConnection init = repo.getConnection()) {
                init.begin();
                init.add(ALICE, STATE, VF.createLiteral("v1"), G1);
                init.commit();
            }

            try (SailRepositoryConnection reader = repo.getConnection();
                 SailRepositoryConnection writer = repo.getConnection()) {
                reader.begin();
                assertEquals(Set.of("v1"), selectStates(reader));
                assertEquals(1L, reader.size(G1));

                // Concurrent writer commits a replacement on G1 while reader's snapshot stays open.
                writer.begin();
                writer.remove(ALICE, STATE, VF.createLiteral("v1"), G1);
                writer.add(ALICE, STATE, VF.createLiteral("v2"), G1);
                writer.add(BOB, STATE, VF.createLiteral("v2-bob"), G2);
                writer.commit();

                // Reader must still see the exact point-in-time snapshot from when reader.begin() ran.
                assertEquals(Set.of("v1"), selectStates(reader));
                assertTrue(reader.hasStatement(ALICE, STATE, VF.createLiteral("v1"), false, G1));
                assertFalse(reader.hasStatement(ALICE, STATE, VF.createLiteral("v2"), false, G1));
                assertEquals(1L, reader.size());
                assertEquals(Set.of(G1), new HashSet<>(reader.getContextIDs().stream().toList()));

                // First-Committer-Wins: even if reader writes G2 (first touched after writer committed G2),
                // snapshot-pinned version tracking detects the conflict on commit.
                reader.add(BOB, STATE, VF.createLiteral("reader-conflict"), G2);
                final RepositoryException err = assertThrows(RepositoryException.class, reader::commit);
                assertTrue(hasCause(err, SailConflictException.class), () -> "Expected SailConflictException, got: " + err);
                reader.rollback();
            }

            // A fresh transaction now observes the committed state.
            try (SailRepositoryConnection after = repo.getConnection()) {
                assertEquals(Set.of("v2", "v2-bob"), selectStates(after));
                assertEquals(2L, after.size());
            }
        } finally {
            repo.shutDown();
        }
    }

    @Test
    public void backgroundRecoveryDrainsExpiredJournalEntries() throws Exception {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(150L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final long now = System.currentTimeMillis();
            final RyaStatement s = new RyaStatement(new RyaIRI(ALICE.stringValue()), new RyaIRI(STATE.stringValue()),
                    new RyaType("bg-recovered"), new RyaIRI(G1.stringValue()), null, null, null, now);
            dao.txCoordinator().journal().writeCommittedAt(
                    new TxBatch("bg-tx-1", "", List.of(new TxBatch.Add(s))), now - 60_000L, now - 1_000L);

            final long deadline = System.currentTimeMillis() + 5_000L;
            while (!dao.pendingTransactions(false).isEmpty() && System.currentTimeMillis() < deadline) {
                Thread.sleep(50L);
            }
            assertTrue(dao.pendingTransactions(false).isEmpty(), "background recovery should drain expired txlog");
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("bg-recovered"), selectStates(verify));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for crash recovery deleting a later committed transaction:
     * Tx1 replaces graph G1, writes COMMITTED to txlog, and crashes before apply; its lease expires.
     * Tx2 then commits a new replacement to G1, and recovery runs afterward.
     * Tx1 must be recovered BEFORE Tx2 can take over G1 (advancing G1's version), so later recovery
     * can never replay Tx1 on top of Tx2 and wipe out Tx2's data.
     */
    @Test
    public void expiredGraphReplaceIsRecoveredBeforeTakeoverAndCannotDeleteLaterCommit() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L); // manual recovery to simulate the 30s lease vs 60s recovery gap
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            // Seed initial data in G1 (version becomes 1).
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("seed"), G1);
                c.commit();
            }

            // Simulate Tx1 replacing G1: recorded COMMITTED + expired lease, crashed before apply.
            final long now = System.currentTimeMillis();
            final String g1Scope = TxLockManager.graphScope(new RyaIRI(G1.stringValue()), "");
            final RyaStatement tx1Stmt = new RyaStatement(new RyaIRI(ALICE.stringValue()),
                    new RyaIRI(STATE.stringValue()), new RyaType("from-tx1"), new RyaIRI(G1.stringValue()),
                    null, null, null, now - 5_000L);
            final TxBatch tx1Batch = new TxBatch("crashed-replace-tx1", "", List.of(
                    new TxBatch.Clear(List.of(new RyaIRI(G1.stringValue()))),
                    new TxBatch.Add(tx1Stmt)));
            dao.txCoordinator().locks().putLeaseForTest(g1Scope, "crashed-replace-tx1", now - 2_000L);
            dao.txCoordinator().journal().writeCommittedAt(tx1Batch, now - 35_000L, now - 2_000L);

            // Tx2 begins observing version 1 (before Tx1 was recovered) and attempts to replace G1.
            // Pre-takeover recovery must replay Tx1 first and bump G1's version to 2 -> Tx2 conflicts cleanly!
            try (SailRepositoryConnection tx2 = repo.getConnection()) {
                tx2.begin();
                tx2.clear(G1);
                tx2.add(ALICE, STATE, VF.createLiteral("from-tx2"), G1);
                final RepositoryException err = assertThrows(RepositoryException.class, tx2::commit);
                assertTrue(hasCause(err, SailConflictException.class),
                        () -> "Expected SailConflictException after pre-takeover recovery, got: " + err);
                tx2.rollback();
            }

            // Tx1's journal entry must already be drained and its state visible.
            assertTrue(dao.pendingTransactions(false).isEmpty());
            try (SailRepositoryConnection check = repo.getConnection()) {
                assertEquals(Set.of("from-tx1"), selectStates(check));
            }

            // Tx2 retries on the fresh version (2) and replaces G1 with "from-tx2".
            try (SailRepositoryConnection tx2Retry = repo.getConnection()) {
                tx2Retry.begin();
                tx2Retry.clear(G1);
                tx2Retry.add(ALICE, STATE, VF.createLiteral("from-tx2"), G1);
                tx2Retry.commit();
            }

            // Running recovery now must find nothing and MUST preserve Tx2's committed data.
            assertEquals(0, dao.recoverTransactions(true));
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("from-tx2"), selectStates(verify));
                assertFalse(verify.hasStatement(ALICE, STATE, VF.createLiteral("from-tx1"), false, G1));
            }

            // Also test the exact direct-journal-write reproduction (no lock row present at all!).
            final long now2 = System.currentTimeMillis();
            final RyaStatement tx3Stmt = new RyaStatement(new RyaIRI(ALICE.stringValue()),
                    new RyaIRI(STATE.stringValue()), new RyaType("from-direct-tx3"), new RyaIRI(G1.stringValue()),
                    null, null, null, now2 - 5_000L);
            final TxBatch tx3Batch = new TxBatch("direct-replace-tx3", "", List.of(
                    new TxBatch.Clear(List.of(new RyaIRI(G1.stringValue()))),
                    new TxBatch.Add(tx3Stmt)));
            dao.txCoordinator().journal().writeCommittedAt(tx3Batch, now2 - 35_000L, now2 - 2_000L);

            try (SailRepositoryConnection tx4 = repo.getConnection()) {
                tx4.begin();
                tx4.clear(G1);
                tx4.add(ALICE, STATE, VF.createLiteral("from-tx4"), G1);
                final RepositoryException err = assertThrows(RepositoryException.class, tx4::commit);
                assertTrue(hasCause(err, SailConflictException.class), () -> "Expected conflict, got: " + err);
                tx4.rollback();
            }
            try (SailRepositoryConnection tx4Retry = repo.getConnection()) {
                tx4Retry.begin();
                tx4Retry.clear(G1);
                tx4Retry.add(ALICE, STATE, VF.createLiteral("from-tx4"), G1);
                tx4Retry.commit();
            }
            assertEquals(0, dao.recoverTransactions(true));
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("from-tx4"), selectStates(verify));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for add-only crash recovery resurrecting an old value next to a newer commit,
     * and for background recovery advancing optimistic versions so in-flight transactions conflict.
     */
    @Test
    public void expiredAddIsRecoveredBeforeTakeoverAndBackgroundRecoveryBumpsVersion() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final long now = System.currentTimeMillis();
            final RyaStatement oldAdd = new RyaStatement(new RyaIRI(ALICE.stringValue()),
                    new RyaIRI(STATE.stringValue()), new RyaType("stale-add"), new RyaIRI(G1.stringValue()),
                    null, null, null, now - 5_000L);
            dao.txCoordinator().journal().writeCommittedAt(
                    new TxBatch("crashed-add-tx1", "", List.of(new TxBatch.Add(oldAdd))),
                    now - 35_000L, now - 2_000L);

            // Start Tx2 BEFORE background recovery runs (Tx2 observes ver(G1) == 0).
            try (SailRepositoryConnection tx2 = repo.getConnection()) {
                tx2.begin();
                tx2.add(ALICE, STATE, VF.createLiteral("tx2-val"), G1);

                // Background recovery replays crashed-add-tx1 under lock and MUST advance ver(G1) to 1.
                assertEquals(1, dao.recoverTransactions(true));
                assertEquals(1L, dao.txCoordinator().locks()
                        .readVersion(TxLockManager.graphScope(new RyaIRI(G1.stringValue()), "")));

                // Tx2 observed ver(G1) == 0 -> must now detect conflict rather than silently clobbering.
                final RepositoryException err = assertThrows(RepositoryException.class, tx2::commit);
                assertTrue(hasCause(err, SailConflictException.class), () -> "Expected conflict, got: " + err);
                tx2.rollback();
            }

            // Fresh Tx2 sees "stale-add", replaces it with "fresh-val", and recovery never resurrects "stale-add".
            try (SailRepositoryConnection tx2Retry = repo.getConnection()) {
                tx2Retry.begin();
                tx2Retry.remove(ALICE, STATE, VF.createLiteral("stale-add"), G1);
                tx2Retry.add(ALICE, STATE, VF.createLiteral("fresh-val"), G1);
                tx2Retry.commit();
            }
            assertEquals(0, dao.recoverTransactions(true));
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("fresh-val"), selectStates(verify));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for cross-scope pending recovery (CLEAR ALL vs single-graph commit) and
     * lock-protected recovery refusing to replay onto an actively locked graph.
     */
    @Test
    public void expiredClearAllRecoversBeforeGraphCommitAndRecoveryRespectsActiveLock() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            try (SailRepositoryConnection seed = repo.getConnection()) {
                seed.begin();
                seed.add(ALICE, STATE, VF.createLiteral("before-clear-all"), G1);
                seed.commit();
            }

            final long now = System.currentTimeMillis();
            final String allScope = TxLockManager.allGraphsScope("");
            final TxBatch clearAll = new TxBatch("crashed-clear-all", "", List.of(new TxBatch.Clear(List.of())));
            dao.txCoordinator().locks().putLeaseForTest(allScope, "crashed-clear-all", now - 2_000L);
            dao.txCoordinator().journal().writeCommittedAt(clearAll, now - 35_000L, now - 2_000L);

            // While another live transaction holds g1Scope, recovery MUST defer BOTH the overlapping
            // crashed-clear-all and blocked-g1-tx rather than replaying onto an actively locked graph.
            final String g1Scope = TxLockManager.graphScope(new RyaIRI(G1.stringValue()), "");
            try (TxLockManager.HeldLeases liveLock = dao.txCoordinator().locks()
                    .acquireLeases("live-other-tx", List.of(g1Scope), 30_000L)) {
                final RyaStatement blockedAdd = new RyaStatement(new RyaIRI(BOB.stringValue()),
                        new RyaIRI(STATE.stringValue()), new RyaType("blocked-by-live"), new RyaIRI(G1.stringValue()),
                        null, null, null, now - 4_000L);
                dao.txCoordinator().journal().writeCommittedAt(
                        new TxBatch("blocked-g1-tx", "", List.of(new TxBatch.Add(blockedAdd))),
                        now - 34_000L, now - 1_000L);
                assertEquals(0, dao.recoverTransactions(true));
                assertEquals(2, dao.pendingTransactions(false).size());
            }

            // Now live-other-tx released G1; Tx2 attempting to write G1 recovers BOTH crashed-clear-all
            // (oldest first!) and blocked-g1-tx BEFORE taking over G1, then conflicts cleanly.
            try (SailRepositoryConnection tx2 = repo.getConnection()) {
                tx2.begin();
                tx2.clear(G1);
                tx2.add(BOB, STATE, VF.createLiteral("tx2-final"), G1);
                final RepositoryException err = assertThrows(RepositoryException.class, tx2::commit);
                assertTrue(hasCause(err, SailConflictException.class), () -> "Expected conflict, got: " + err);
                tx2.rollback();
            }
            // Both pending entries must have been drained oldest-first (seed cleared, blocked-by-live applied).
            assertTrue(dao.pendingTransactions(false).isEmpty());
            try (SailRepositoryConnection check = repo.getConnection()) {
                assertEquals(Set.of("blocked-by-live"), selectStates(check));
            }
            // Retry commits cleanly and later recovery preserves "tx2-final".
            try (SailRepositoryConnection tx2Retry = repo.getConnection()) {
                tx2Retry.begin();
                tx2Retry.clear(G1);
                tx2Retry.add(BOB, STATE, VF.createLiteral("tx2-final"), G1);
                tx2Retry.commit();
            }
            assertEquals(0, dao.recoverTransactions(true));
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("tx2-final"), selectStates(verify));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Verifies that a live commit taking longer than {@code tx.lockleasems} automatically renews
     * both its lock lease and its journal lease so background recovery and concurrent writers
     * cannot prematurely steal the lock or recover the in-progress transaction.
     */
    @Test
    public void slowLiveCommitRenewsLockAndJournalAndBlocksEarlyTakeover() throws Exception {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxLockLeaseMs(1_000L);
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            try (SailRepositoryConnection seed = repo.getConnection()) {
                seed.begin();
                seed.add(ALICE, STATE, VF.createLiteral("seed"), G1);
                seed.commit();
            }

            final String g1Scope = TxLockManager.graphScope(new RyaIRI(G1.stringValue()), "");
            final long vSeed = dao.txCoordinator().locks().readVersion(g1Scope);
            final java.util.concurrent.CountDownLatch inApply = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.CountDownLatch allowFinish = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.atomic.AtomicReference<Throwable> tx1Error =
                    new java.util.concurrent.atomic.AtomicReference<>();

            final Thread tx1Thread = new Thread(() -> {
                try {
                    final String txId = "slow-live-tx1";
                    final RyaStatement add = new RyaStatement(new RyaIRI(ALICE.stringValue()),
                            new RyaIRI(STATE.stringValue()), new RyaType("from-slow-tx1"),
                            new RyaIRI(G1.stringValue()), null, null, null, System.currentTimeMillis());
                    dao.txCoordinator().commit(txId, conf, Set.of(g1Scope),
                            java.util.Map.of(g1Scope, vSeed), List.of(g1Scope),
                            () -> new TxBatch(txId, "", List.of(
                                    new TxBatch.Clear(List.of(new RyaIRI(G1.stringValue()))),
                                    new TxBatch.Add(add))),
                            batch -> {
                                inApply.countDown();
                                try {
                                    assertTrue(allowFinish.await(10, java.util.concurrent.TimeUnit.SECONDS));
                                } catch (final InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new RuntimeException(e);
                                }
                                dao.applyTxBatch(batch, conf, true);
                            },
                            dao::replayTxBatch);
                } catch (final Throwable t) {
                    tx1Error.set(t);
                }
            });
            tx1Thread.start();
            assertTrue(inApply.await(10, java.util.concurrent.TimeUnit.SECONDS));

            // Sleep well past the 1,000ms lease so background renewal must keep both lock & journal alive.
            Thread.sleep(1_450L);

            // Recovery MUST see tx1 as still live (not expired) and return 0.
            assertEquals(0, dao.recoverTransactions(true));

            // Concurrent Tx2 on G1 MUST be rejected with SailConflictException rather than stealing the lock.
            try (SailRepositoryConnection tx2 = repo.getConnection()) {
                tx2.begin();
                tx2.clear(G1);
                tx2.add(ALICE, STATE, VF.createLiteral("early-tx2"), G1);
                final RepositoryException err = assertThrows(RepositoryException.class, tx2::commit);
                assertTrue(hasCause(err, SailConflictException.class), () -> "Expected conflict, got: " + err);
                tx2.rollback();
            }

            // Let slow Tx1 complete; it must succeed cleanly with zero errors.
            allowFinish.countDown();
            tx1Thread.join(10_000L);
            assertEquals(null, tx1Error.get(), () -> "Slow live Tx1 should succeed: " + tx1Error.get());
            assertTrue(dao.pendingTransactions(false).isEmpty());

            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("from-slow-tx1"), selectStates(verify));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for a stalled/partitioned writer whose lock genuinely expires mid-apply:
     * Tx1 is paused mid-apply (renewal stopped, simulating a GC freeze or network partition),
     * Tx2 recovers Tx1, retries, and commits Tx2, and then Tx1 resumes and attempts to apply.
     * Tx1 MUST abort with TxConflictException before writing, discard any local buffers, and
     * leave Tx2's committed data completely intact.
     */
    @Test
    public void stalledWriterWhoseLockExpiredAndWasRecoveredAbortsWithoutOverwritingLaterCommit() throws Exception {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxLockLeaseMs(1_000L);
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            try (SailRepositoryConnection seed = repo.getConnection()) {
                seed.begin();
                seed.add(ALICE, STATE, VF.createLiteral("seed"), G1);
                seed.commit();
            }

            final String g1Scope = TxLockManager.graphScope(new RyaIRI(G1.stringValue()), "");
            final long vSeed = dao.txCoordinator().locks().readVersion(g1Scope);
            final java.util.concurrent.CountDownLatch frozenInApply = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.CountDownLatch resumeTx1 = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.atomic.AtomicReference<Throwable> tx1Error =
                    new java.util.concurrent.atomic.AtomicReference<>();

            final Thread tx1Thread = new Thread(() -> {
                try {
                    final String txId = "stalled-tx1";
                    final RyaStatement add = new RyaStatement(new RyaIRI(ALICE.stringValue()),
                            new RyaIRI(STATE.stringValue()), new RyaType("from-stalled-tx1"),
                            new RyaIRI(G1.stringValue()), null, null, null, System.currentTimeMillis());
                    dao.txCoordinator().commit(txId, conf, Set.of(g1Scope),
                            java.util.Map.of(g1Scope, vSeed), List.of(g1Scope),
                            () -> new TxBatch(txId, "", List.of(
                                    new TxBatch.Clear(List.of(new RyaIRI(G1.stringValue()))),
                                    new TxBatch.Add(add))),
                            batch -> {
                                // Simulate a GC pause / network partition: renewal stops too.
                                org.tripatha.store.tx.TxLeaseFence.current().stopRenewal();
                                frozenInApply.countDown();
                                try {
                                    assertTrue(resumeTx1.await(10, java.util.concurrent.TimeUnit.SECONDS));
                                } catch (final InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new RuntimeException(e);
                                }
                                // Tx1 resumes and attempts to apply its graph replacement on top of Tx2.
                                dao.applyTxBatch(batch, conf, true);
                            },
                            dao::replayTxBatch);
                } catch (final Throwable t) {
                    tx1Error.set(t);
                }
            });
            tx1Thread.start();
            assertTrue(frozenInApply.await(10, java.util.concurrent.TimeUnit.SECONDS));

            // Wait for Tx1's 1,000ms lock & journal lease to expire.
            Thread.sleep(1_250L);

            // Tx2 attempts to replace G1 -> recovers Tx1 first (conflicts once), retries, and commits "from-tx2".
            try (SailRepositoryConnection tx2 = repo.getConnection()) {
                tx2.begin();
                tx2.clear(G1);
                tx2.add(ALICE, STATE, VF.createLiteral("from-tx2"), G1);
                final RepositoryException err = assertThrows(RepositoryException.class, tx2::commit);
                assertTrue(hasCause(err, SailConflictException.class), () -> "Expected conflict, got: " + err);
                tx2.rollback();
            }
            assertTrue(dao.pendingTransactions(false).isEmpty(), "stalled-tx1 must have been recovered before takeover");
            try (SailRepositoryConnection tx2Retry = repo.getConnection()) {
                tx2Retry.begin();
                tx2Retry.clear(G1);
                tx2Retry.add(ALICE, STATE, VF.createLiteral("from-tx2"), G1);
                tx2Retry.commit();
            }
            try (SailRepositoryConnection midVerify = repo.getConnection()) {
                assertEquals(Set.of("from-tx2"), selectStates(midVerify));
            }

            // Now unfreeze Tx1: since Tx1 already wrote COMMITTED to txlog, it MUST fail with
            // TxOutcomeUnknownException (NEVER TxConflictException, so callers never auto-retry
            // a non-idempotent update twice) and MUST NOT overwrite Tx2!
            resumeTx1.countDown();
            tx1Thread.join(10_000L);
            assertTrue(tx1Error.get() instanceof org.tripatha.store.tx.TxOutcomeUnknownException,
                    () -> "Expected stalled Tx1 to fail with TxOutcomeUnknownException, got: " + tx1Error.get());
            assertFalse(hasCause(tx1Error.get(), org.tripatha.store.tx.TxConflictException.class),
                    "Post-journal lease loss must not carry TxConflictException cause");
            assertFalse(hasCause(tx1Error.get(), SailConflictException.class),
                    "Post-journal lease loss must not carry SailConflictException cause");

            // Tx2's committed data MUST still be intact, and a follow-up commit must flush no leaked Tx1 writes.
            try (SailRepositoryConnection tx3 = repo.getConnection()) {
                tx3.begin();
                tx3.add(BOB, STATE, VF.createLiteral("from-tx3"), G2);
                tx3.commit();
            }
            assertEquals(0, dao.recoverTransactions(true));
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("from-tx2", "from-tx3"), selectStates(verify));
                assertFalse(verify.hasStatement(ALICE, STATE, VF.createLiteral("from-stalled-tx1"), false, G1));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for {@code tx.journal=false}: even when journaling is disabled, once a commit
     * starts applying writes, losing the lease mid-apply (e.g. after apply succeeded and before
     * {@code bumpVersions}) MUST throw {@code TxOutcomeUnknownException} (never
     * {@code TxConflictException}) so HTTP conflict retries never re-apply a non-idempotent update.
     */
    @Test
    public void leaseLossAfterApplyStartsWithJournalDisabledThrowsOutcomeUnknown() throws Exception {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxJournal(false);
        conf.setTxLockLeaseMs(1_000L);
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final String g1Scope = TxLockManager.graphScope(new RyaIRI(G1.stringValue()), "");
            final RyaStatement add = new RyaStatement(new RyaIRI(ALICE.stringValue()),
                    new RyaIRI(STATE.stringValue()), new RyaType("applied-no-journal"),
                    new RyaIRI(G1.stringValue()), null, null, null, System.currentTimeMillis());

            final RuntimeException err = assertThrows(RuntimeException.class, () -> dao.txCoordinator().commit(
                    "no-journal-tx1", conf, Set.of(g1Scope), java.util.Map.of(g1Scope, 0L), List.of(g1Scope),
                    () -> new TxBatch("no-journal-tx1", "", List.of(new TxBatch.Add(add))),
                    batch -> {
                        // Apply succeeds, then simulate a pause past the 1s lease before bumpVersions.
                        dao.applyTxBatch(batch, conf, true);
                        org.tripatha.store.tx.TxLeaseFence.current().stopRenewal();
                        try {
                            Thread.sleep(1_250L);
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    },
                    dao::replayTxBatch));

            assertTrue(err instanceof org.tripatha.store.tx.TxOutcomeUnknownException,
                    () -> "Expected TxOutcomeUnknownException with journal=false, got: " + err);
            assertFalse(hasCause(err, org.tripatha.store.tx.TxConflictException.class),
                    "Must not carry TxConflictException cause");
            assertFalse(hasCause(err, SailConflictException.class),
                    "Must not carry SailConflictException cause");
            // The write actually landed in storage, which is why automatic retry would be unsafe.
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("applied-no-journal"), selectStates(verify));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for leftover buffered writes on Accumulo, HBase, and RocksDB:
     * Tx1 ({@code tx.journal=false}) buffers writes in {@code CellWriter} and freezes right BEFORE
     * {@code writer.flush()}. Its lease expires, a second server/DAO replaces {@code G1} with
     * {@code "from-tx2"}, Tx1 resumes and fails with {@code TxOutcomeUnknownException}, and a
     * follow-up commit Tx3 flushes on the SAME DAO/{@code CellWriter}. Tx1's abandoned buffered
     * writes MUST have been discarded and MUST NOT appear in {@code G1} after Tx3 flushes.
     */
    @Test
    public void abandonedBufferedWritesAreDiscardedAndNeverFlushedByNextCommit() throws Exception {
        final StoreRdfConfiguration conf1 = txConf("graph");
        conf1.setTxJournal(false);
        conf1.setTxLockLeaseMs(1_000L);
        conf1.setTxRecoveryIntervalMs(0L);
        final StoreRdfConfiguration conf2 = new StoreRdfConfiguration(conf1);

        final RdfCloudTripleStore<StoreRdfConfiguration> sail1 = RyaSailFactory.createSail(getStore(), conf1);
        final SailRepository repo1 = new SailRepository(sail1);
        repo1.init();
        final RdfCloudTripleStore<StoreRdfConfiguration> sail2 = RyaSailFactory.createSail(getStore(), conf2);
        final SailRepository repo2 = new SailRepository(sail2);
        repo2.init();
        try {
            final RyaStoreDAO dao1 = (RyaStoreDAO) sail1.getRyaDAO();
            try (SailRepositoryConnection seed = repo1.getConnection()) {
                seed.begin();
                seed.add(ALICE, STATE, VF.createLiteral("seed"), G1);
                seed.commit();
            }

            final java.util.concurrent.CountDownLatch bufferedBeforeFlush = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.CountDownLatch resumeTx1 = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.atomic.AtomicReference<Throwable> tx1Error =
                    new java.util.concurrent.atomic.AtomicReference<>();

            dao1.setBeforeTxFlushHookForTest(() -> {
                dao1.setBeforeTxFlushHookForTest(null);
                // Writes are NOW buffered in CellWriter (RocksDB/Accumulo/HBase) and NOT yet flushed.
                org.tripatha.store.tx.TxLeaseFence.current().stopRenewal();
                bufferedBeforeFlush.countDown();
                try {
                    assertTrue(resumeTx1.await(10, java.util.concurrent.TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            });

            final Thread tx1Thread = new Thread(() -> {
                try (SailRepositoryConnection tx1 = repo1.getConnection()) {
                    tx1.begin();
                    tx1.add(ALICE, STATE, VF.createLiteral("abandoned-buffered"), G1);
                    tx1.commit();
                } catch (final Throwable t) {
                    tx1Error.set(t);
                }
            });
            tx1Thread.start();
            assertTrue(bufferedBeforeFlush.await(10, java.util.concurrent.TimeUnit.SECONDS));

            // Wait for Tx1's 1s lease to expire while Tx1 is frozen with buffered writes.
            Thread.sleep(1_250L);

            // Second DAO/node replaces G1 with "from-tx2" and commits cleanly.
            try (SailRepositoryConnection tx2 = repo2.getConnection()) {
                tx2.begin();
                tx2.clear(G1);
                tx2.add(ALICE, STATE, VF.createLiteral("from-tx2"), G1);
                tx2.commit();
            }

            // Unfreeze Tx1: it MUST abort before flushing and discard its buffered writes.
            resumeTx1.countDown();
            tx1Thread.join(10_000L);
            assertTrue(hasCause(tx1Error.get(), org.tripatha.store.tx.TxOutcomeUnknownException.class),
                    () -> "Expected TxOutcomeUnknownException, got: " + tx1Error.get());

            // Now commit Tx3 on the EXACT SAME repo1/dao1/CellWriter to force a flush on that writer!
            try (SailRepositoryConnection tx3 = repo1.getConnection()) {
                tx3.begin();
                tx3.add(BOB, STATE, VF.createLiteral("from-tx3"), G2);
                tx3.commit();
            }

            // G1 MUST contain ONLY "from-tx2" — "abandoned-buffered" MUST NOT have leaked from the buffer!
            try (SailRepositoryConnection verify = repo2.getConnection()) {
                assertEquals(Set.of("from-tx2", "from-tx3"), selectStates(verify));
                assertFalse(verify.hasStatement(ALICE, STATE, VF.createLiteral("abandoned-buffered"), false, G1),
                        "Abandoned buffered write leaked into G1 after next flush!");
            }
        } finally {
            repo2.shutDown();
            repo1.shutDown();
        }
    }

    /**
     * Regression test for invalid updates (e.g. U+0000 in graph IRI) poisoning {@code txlog}:
     * the batch must be validated BEFORE writing to {@code txlog} (surfacing
     * {@code UnsupportedValueException}), leaving zero pending journal entries and allowing
     * subsequent commits on unrelated named graphs and the default graph to succeed.
     */
    @Test
    public void invalidGraphUpdateIsRejectedBeforeJournalingAndDoesNotBlockLaterWrites() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final String badUpdate = "INSERT { GRAPH ?g { <urn:a> <urn:p> \"x\" } } "
                    + "WHERE { BIND(IRI(CONCAT(\"urn:bad\", \"\\u0000\", \"g\")) AS ?g) }";

            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.prepareUpdate(QueryLanguage.SPARQL, badUpdate).execute();
                final RepositoryException err = assertThrows(RepositoryException.class, c::commit);
                assertTrue(hasCause(err, org.tripatha.api.resolver.UnsupportedValueException.class),
                        () -> "Expected UnsupportedValueException, got: " + err);
                assertFalse(hasCause(err, org.tripatha.store.tx.TxOutcomeUnknownException.class),
                        "Invalid batch must fail before journaling, never with TxOutcomeUnknownException");
                c.rollback();
            }

            assertTrue(dao.pendingTransactions(false).isEmpty(),
                    "Invalid update must never write a poison-pill record into txlog");

            // Unrelated named graph and default graph commits must succeed cleanly.
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("named-ok"), G2);
                c.add(BOB, STATE, VF.createLiteral("default-ok"));
                c.commit();
            }
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("named-ok", "default-ok"), selectStates(verify));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for defense-in-depth poison-pill quarantine: if an unrecoverable entry
     * (e.g. a graph IRI containing U+0000 written by an older version) already exists in
     * {@code txlog}, recovery must quarantine it out of {@code tx:} rather than blocking all
     * future writes and recoveries.
     */
    @Test
    public void poisonPillJournalEntryIsQuarantinedAndDoesNotBlockRecoveryOrLaterWrites() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final long now = System.currentTimeMillis();
            final RyaStatement badStmt = new RyaStatement(new RyaIRI("urn:a"), new RyaIRI("urn:p"),
                    new RyaType("x"), new RyaIRI("urn:bad\u0000g"), null, null, null, now - 5_000L);
            dao.txCoordinator().journal().writeCommittedAt(
                    new TxBatch("poison-pill-tx1", "", List.of(new TxBatch.Add(badStmt))),
                    now - 35_000L, now - 2_000L);

            // Recovery must quarantine the unrecoverable entry without throwing, preserving its full raw payload.
            assertEquals(0, dao.recoverTransactions(true));
            assertTrue(dao.pendingTransactions(false).isEmpty(),
                    "Poison-pill entry must be quarantined out of pending tx: rows");
            final byte[] preserved = dao.txCoordinator().journal().readQuarantinedEntry("poison-pill-tx1");
            assertTrue(preserved != null && preserved.length > 17,
                    "Quarantined failed:<txId> row must preserve the complete raw journal entry");

            // Subsequent commits to named and default graphs must succeed cleanly.
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("after-quarantine-g1"), G1);
                c.add(BOB, STATE, VF.createLiteral("after-quarantine-default"));
                c.commit();
            }
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("after-quarantine-g1", "after-quarantine-default"), selectStates(verify));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Verifies quarantine safety invariants:
     * <ul>
     *   <li>A transient/one-off {@code IllegalArgumentException} during recovery never discards a
     *       committed transaction.</li>
     *   <li>An unexpired journal entry is never quarantined even on {@code recover(onlyExpired=false)}.</li>
     *   <li>An entry written in a newer/unknown journal format version is never deleted by
     *       {@code listPending} (status checks) or {@code recoverTransactions}.</li>
     * </ul>
     */
    @Test
    public void quarantineNeverDiscardsOneOffIllegalArgUnexpiredOrUnknownFormatEntries() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final long now = System.currentTimeMillis();

            // 1. One-off IllegalArgumentException during recovery must NOT quarantine/delete the entry.
            final RyaStatement goodStmt = new RyaStatement(new RyaIRI(ALICE.stringValue()),
                    new RyaIRI(STATE.stringValue()), new RyaType("survives-one-off-iae"),
                    new RyaIRI(G1.stringValue()), null, null, null, now - 5_000L);
            dao.txCoordinator().journal().writeCommittedAt(
                    new TxBatch("one-off-iae-tx", "", List.of(new TxBatch.Add(goodStmt))),
                    now - 35_000L, now - 2_000L);
            assertThrows(IllegalArgumentException.class, () -> dao.txCoordinator().recover(batch -> {
                throw new IllegalArgumentException("simulated one-off bug");
            }, true, 30_000L));
            assertEquals(1, dao.pendingTransactions(false).size(),
                    "One-off IllegalArgumentException must leave committed tx intact");
            assertEquals(null, dao.txCoordinator().journal().readQuarantinedEntry("one-off-iae-tx"));
            // Next recovery attempt applies it cleanly.
            assertEquals(1, dao.recoverTransactions(true));
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("survives-one-off-iae"), selectStates(verify));
            }

            // 2. Unexpired entry must NEVER be quarantined even on recover(onlyExpired=false).
            final RyaStatement badUnexpired = new RyaStatement(new RyaIRI("urn:a"), new RyaIRI("urn:p"),
                    new RyaType("x"), new RyaIRI("urn:bad\u0000g"), null, null, null, now);
            dao.txCoordinator().journal().writeCommittedAt(
                    new TxBatch("unexpired-bad-tx", "", List.of(new TxBatch.Add(badUnexpired))),
                    now, now + 60_000L);
            assertThrows(RuntimeException.class, () -> dao.recoverTransactions(false));
            assertEquals(1, dao.pendingTransactions(false).size(),
                    "Unexpired journal entry must not be quarantined");
            dao.txCoordinator().journal().markComplete("unexpired-bad-tx");

            // 3. Entry in an unknown/newer format version (rolling upgrade) must NEVER be deleted by status or recovery.
            final byte[] futurePayload = java.nio.ByteBuffer.allocate(1 + 8 + 8 + 4)
                    .put((byte) 1) // STATUS_COMMITTED
                    .putLong(now)
                    .putLong(now + 60_000L) // still live!
                    .put((byte) 99) // unknown future format version 99
                    .put((byte) 1).put((byte) 2).put((byte) 3)
                    .array();
            final String txLog = conf.getTableLayoutStrategy().getTxLog();
            final byte[] futureRow = "tx:future-v99-tx".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            assertTrue(getStore().compareAndSet(txLog, futureRow,
                    "j".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    "entry".getBytes(java.nio.charset.StandardCharsets.UTF_8), null, futurePayload));

            // Status scan and recovery must leave tx:future-v99-tx untouched in txlog.
            assertTrue(dao.pendingTransactions(false).isEmpty());
            assertEquals(0, dao.recoverTransactions(true));
            try (var cells = getStore().scan(txLog, org.tripatha.store.spi.KeyRange.row(futureRow),
                    org.tripatha.store.spi.ScanSpec.builder(org.tripatha.store.spi.Auths.NONE).build())) {
                assertTrue(cells.hasNext(), "Unknown-version journal entry must NOT be deleted by scan/recovery");
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for lost updates on named graphs read via SPARQL {@code GRAPH <g>} and
     * variable {@code GRAPH ?g} (critical on Accumulo and HBase where there is no multi-table
     * snapshot isolation). Verifies both conflict detection on overlapping graphs and non-conflict
     * on disjoint graphs.
     */
    @Test
    public void namedGraphAndVariableGraphSparqlReadsDetectLostUpdates() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final IRI counter = VF.createIRI("urn:counter");
            final IRI countPred = VF.createIRI("urn:count");
            try (SailRepositoryConnection seed = repo.getConnection()) {
                seed.begin();
                seed.add(counter, countPred, VF.createLiteral(0), G1);
                seed.commit();
            }

            // 1. Explicit GRAPH <urn:graph1> read-modify-write lost-update detection.
            final String explicitGraphQuery = "SELECT ?n WHERE { GRAPH <" + G1 + "> { <" + counter + "> <" + countPred + "> ?n } }";
            try (SailRepositoryConnection c1 = repo.getConnection();
                 SailRepositoryConnection c2 = repo.getConnection()) {
                c2.begin();
                final int n2 = selectInt(c2, explicitGraphQuery);
                assertEquals(0, n2);

                c1.begin();
                final int n1 = selectInt(c1, explicitGraphQuery);
                c1.remove(counter, countPred, VF.createLiteral(n1), G1);
                c1.add(counter, countPred, VF.createLiteral(n1 + 1), G1);
                c1.commit();

                // Client 2 now writes its stale increment -> MUST conflict (not silently overwrite 1 with 1)!
                c2.remove(counter, countPred, VF.createLiteral(n2), G1);
                c2.add(counter, countPred, VF.createLiteral(n2 + 1), G1);
                final RepositoryException err = assertThrows(RepositoryException.class, c2::commit);
                assertTrue(hasCause(err, SailConflictException.class),
                        () -> "Expected SailConflictException for GRAPH <g> lost update, got: " + err);
                c2.rollback();
            }

            // Retry Client 2 cleanly -> counter advances to 2.
            try (SailRepositoryConnection c2Retry = repo.getConnection()) {
                c2Retry.begin();
                final int n2 = selectInt(c2Retry, explicitGraphQuery);
                assertEquals(1, n2);
                c2Retry.remove(counter, countPred, VF.createLiteral(n2), G1);
                c2Retry.add(counter, countPred, VF.createLiteral(n2 + 1), G1);
                c2Retry.commit();
            }
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(2, selectInt(verify, explicitGraphQuery));
            }

            // Disjoint graph G2 commit must NOT cause a false conflict for a transaction reading GRAPH <G1>.
            try (SailRepositoryConnection cReadG1 = repo.getConnection();
                 SailRepositoryConnection cWriteG2 = repo.getConnection()) {
                cReadG1.begin();
                final int n = selectInt(cReadG1, explicitGraphQuery);
                assertEquals(2, n);

                cWriteG2.begin();
                cWriteG2.add(BOB, STATE, VF.createLiteral("g2-independent"), G2);
                cWriteG2.commit();

                cReadG1.remove(counter, countPred, VF.createLiteral(n), G1);
                cReadG1.add(counter, countPred, VF.createLiteral(n + 1), G1);
                cReadG1.commit();
            }
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(3, selectInt(verify, explicitGraphQuery));
            }

            // 2. Variable GRAPH ?g read-modify-write MUST detect concurrent commit to ANY graph via anyWriteScope.
            final String varGraphQuery = "SELECT ?n WHERE { GRAPH ?g { <" + counter + "> <" + countPred + "> ?n } FILTER(?g = <" + G1 + ">) }";
            try (SailRepositoryConnection c1 = repo.getConnection();
                 SailRepositoryConnection c2 = repo.getConnection()) {
                c2.begin();
                final int n2 = selectInt(c2, varGraphQuery);
                assertEquals(3, n2);

                c1.begin();
                final int n1 = selectInt(c1, explicitGraphQuery);
                c1.remove(counter, countPred, VF.createLiteral(n1), G1);
                c1.add(counter, countPred, VF.createLiteral(n1 + 1), G1);
                c1.commit();

                c2.remove(counter, countPred, VF.createLiteral(n2), G1);
                c2.add(counter, countPred, VF.createLiteral(n2 + 1), G1);
                final RepositoryException err = assertThrows(RepositoryException.class, c2::commit);
                assertTrue(hasCause(err, SailConflictException.class),
                        () -> "Expected SailConflictException for GRAPH ?g lost update, got: " + err);
                c2.rollback();
            }
            try (SailRepositoryConnection c2Retry = repo.getConnection()) {
                c2Retry.begin();
                final int n2 = selectInt(c2Retry, varGraphQuery);
                assertEquals(4, n2);
                c2Retry.remove(counter, countPred, VF.createLiteral(n2), G1);
                c2Retry.add(counter, countPred, VF.createLiteral(n2 + 1), G1);
                c2Retry.commit();
            }
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(5, selectInt(verify, explicitGraphQuery));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Randomized multi-client concurrency and fault-injection test across two independent
     * {@code SailRepository}/{@code RyaStoreDAO} instances sharing one {@code Store}:
     * four concurrent workers randomly read-modify-write counters across three named graphs using
     * explicit {@code GRAPH <g>}, variable {@code GRAPH ?g}, and Sail {@code getStatements} with
     * random pauses, interleaved with an invalid update and a simulated crashed journal entry.
     * Verifies strict conservation of acknowledged updates (zero lost updates, zero duplicates).
     */
    @Test
    public void randomizedConcurrentCounterIncrementsWithPausesAndCrashesLoseZeroUpdates() throws Exception {
        final StoreRdfConfiguration conf1 = txConf("graph");
        conf1.setTxLockLeaseMs(2_000L);
        conf1.setTxRecoveryIntervalMs(250L);
        final StoreRdfConfiguration conf2 = new StoreRdfConfiguration(conf1);

        final RdfCloudTripleStore<StoreRdfConfiguration> sail1 = RyaSailFactory.createSail(getStore(), conf1);
        final SailRepository repo1 = new SailRepository(sail1);
        repo1.init();
        final RdfCloudTripleStore<StoreRdfConfiguration> sail2 = RyaSailFactory.createSail(getStore(), conf2);
        final SailRepository repo2 = new SailRepository(sail2);
        repo2.init();
        try {
            final IRI g3 = VF.createIRI("urn:graph3");
            final IRI[] graphs = {G1, G2, g3};
            final IRI counter = VF.createIRI("urn:fuzz:counter");
            final IRI countPred = VF.createIRI("urn:fuzz:count");
            final IRI markerPred = VF.createIRI("urn:fuzz:crashedMarker");

            try (SailRepositoryConnection seed = repo1.getConnection()) {
                seed.begin();
                for (final IRI g : graphs) {
                    seed.add(counter, countPred, VF.createLiteral(0), g);
                }
                seed.commit();
            }

            // Inject a crashed journaled transaction adding a marker triple in G1 (expired lease).
            final RyaStoreDAO dao1 = (RyaStoreDAO) sail1.getRyaDAO();
            final long now = System.currentTimeMillis();
            final RyaStatement crashedMarker = new RyaStatement(new RyaIRI(counter.stringValue()),
                    new RyaIRI(markerPred.stringValue()), new RyaType("recovered-under-load"),
                    new RyaIRI(G1.stringValue()), null, null, null, now - 5_000L);
            dao1.txCoordinator().journal().writeCommittedAt(
                    new TxBatch("fuzz-crashed-tx", "", List.of(new TxBatch.Add(crashedMarker))),
                    now - 35_000L, now - 1_000L);

            final int workers = 4;
            final int opsPerWorker = 10;
            final java.util.concurrent.atomic.AtomicInteger[] acked = {
                new java.util.concurrent.atomic.AtomicInteger(),
                new java.util.concurrent.atomic.AtomicInteger(),
                new java.util.concurrent.atomic.AtomicInteger()
            };
            final java.util.List<Throwable> unexpectedErrors = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
            final SailRepository[] repos = {repo1, repo2};
            final Thread[] threads = new Thread[workers];
            for (int w = 0; w < workers; w++) {
                final int workerId = w;
                threads[w] = new Thread(() -> {
                    final java.util.Random rng = new java.util.Random(42L + workerId * 997L);
                    for (int op = 0; op < opsPerWorker; op++) {
                        // Occasionally fire an invalid update to verify it never poisons concurrent workers.
                        if (op == 4 && workerId == 0) {
                            try (SailRepositoryConnection bad = repos[0].getConnection()) {
                                bad.begin();
                                bad.prepareUpdate(QueryLanguage.SPARQL,
                                        "INSERT { GRAPH ?g { <urn:a> <urn:p> \"x\" } } WHERE { BIND(IRI(CONCAT(\"urn:bad\", \"\\u0000\", \"g\")) AS ?g) }")
                                        .execute();
                                bad.commit();
                                unexpectedErrors.add(new AssertionError("Invalid U+0000 update unexpectedly succeeded"));
                            } catch (final RuntimeException expected) {
                                if (!hasCause(expected, org.tripatha.api.resolver.UnsupportedValueException.class)) {
                                    unexpectedErrors.add(expected);
                                }
                            }
                        }

                        final int gi = rng.nextInt(graphs.length);
                        final IRI targetGraph = graphs[gi];
                        final int readMode = rng.nextInt(3); // 0=GRAPH <g>, 1=GRAPH ?g, 2=getStatements
                        boolean committed = false;
                        for (int retry = 0; retry < 40 && !committed; retry++) {
                            final SailRepository repo = repos[(workerId + retry) & 1];
                            try (SailRepositoryConnection c = repo.getConnection()) {
                                c.begin();
                                final int cur;
                                if (readMode == 0) {
                                    final List<Integer> vals = selectInts(c, "SELECT ?n WHERE { GRAPH <" + targetGraph + "> { <"
                                            + counter + "> <" + countPred + "> ?n } }");
                                    if (vals.size() != 1) {
                                        if (getStore().supportsSnapshots()) {
                                            throw new AssertionError("Snapshot reader saw " + vals.size() + " counter rows in " + targetGraph + ": " + vals);
                                        }
                                        c.rollback();
                                        Thread.sleep(5 + rng.nextInt(15));
                                        continue;
                                    }
                                    cur = vals.get(0);
                                } else if (readMode == 1) {
                                    final List<Integer> vals = selectInts(c, "SELECT ?n WHERE { GRAPH ?g { <" + counter + "> <"
                                            + countPred + "> ?n } FILTER(?g = <" + targetGraph + ">) }");
                                    if (vals.size() != 1) {
                                        if (getStore().supportsSnapshots()) {
                                            throw new AssertionError("Snapshot reader saw " + vals.size() + " counter rows in " + targetGraph + ": " + vals);
                                        }
                                        c.rollback();
                                        Thread.sleep(5 + rng.nextInt(15));
                                        continue;
                                    }
                                    cur = vals.get(0);
                                } else {
                                    final List<Statement> stmts = c.getStatements(counter, countPred, null, false, targetGraph)
                                            .stream().toList();
                                    if (stmts.size() != 1) {
                                        if (getStore().supportsSnapshots()) {
                                            throw new AssertionError("Snapshot reader saw " + stmts.size() + " counter triples in " + targetGraph + ": " + stmts);
                                        }
                                        c.rollback();
                                        Thread.sleep(5 + rng.nextInt(15));
                                        continue;
                                    }
                                    cur = ((org.eclipse.rdf4j.model.Literal) stmts.get(0).getObject()).intValue();
                                }
                                final int pauseMs = rng.nextInt(20);
                                if (pauseMs > 0) {
                                    Thread.sleep(pauseMs);
                                }
                                c.remove(counter, countPred, VF.createLiteral(cur), targetGraph);
                                c.add(counter, countPred, VF.createLiteral(cur + 1), targetGraph);
                                c.commit();
                                acked[gi].incrementAndGet();
                                committed = true;
                            } catch (final RepositoryException err) {
                                if (!hasCause(err, SailConflictException.class)) {
                                    unexpectedErrors.add(err);
                                    break;
                                }
                                try {
                                    Thread.sleep(5 + rng.nextInt(25));
                                } catch (final InterruptedException ie) {
                                    Thread.currentThread().interrupt();
                                    break;
                                }
                            } catch (final Throwable t) {
                                unexpectedErrors.add(t);
                                break;
                            }
                        }
                        if (!committed && unexpectedErrors.isEmpty()) {
                            unexpectedErrors.add(new AssertionError("Worker " + workerId + " exhausted retries on op " + op));
                        }
                    }
                }, "fuzz-tx-worker-" + w);
                threads[w].start();
            }

            for (final Thread t : threads) {
                t.join(60_000L);
                assertFalse(t.isAlive(), "Worker thread timed out: " + t.getName());
            }
            assertTrue(unexpectedErrors.isEmpty(), () -> "Unexpected errors during fuzz run: " + unexpectedErrors);

            // Drain any remaining expired recovery entries.
            dao1.recoverTransactions(true);
            assertTrue(dao1.pendingTransactions(false).isEmpty(), "All journal entries must be drained");

            // Strict conservation check: every graph has exactly 1 counter triple == total acknowledged increments.
            int totalAcked = 0;
            try (SailRepositoryConnection verify = repo2.getConnection()) {
                for (int i = 0; i < graphs.length; i++) {
                    final List<Statement> stmts = verify.getStatements(counter, countPred, null, false, graphs[i])
                            .stream().toList();
                    assertEquals(1, stmts.size(), "Expected exactly 1 counter triple in " + graphs[i] + ", got " + stmts);
                    final int actual = ((org.eclipse.rdf4j.model.Literal) stmts.get(0).getObject()).intValue();
                    assertEquals(acked[i].get(), actual, "Lost or duplicated update in " + graphs[i]);
                    totalAcked += acked[i].get();
                }
                assertEquals(workers * opsPerWorker, totalAcked);
                assertTrue(verify.hasStatement(counter, markerPred, VF.createLiteral("recovered-under-load"), false, G1),
                        "Crashed journal transaction marker must have been recovered cleanly");
            }
        } finally {
            repo2.shutDown();
            repo1.shutDown();
        }
    }

    /**
     * Regression test for non-conflict storage errors during {@code applyTxBatch}: any failure
     * (not only lease loss) must discard locally buffered writes in {@code CellWriter} so the next
     * commit on that server does not flush abandoned data from the failed commit.
     */
    @Test
    public void storageErrorDuringApplyDiscardsBufferedWrites() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxJournal(false);
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            try (SailRepositoryConnection seed = repo.getConnection()) {
                seed.begin();
                seed.add(ALICE, STATE, VF.createLiteral("seed"), G1);
                seed.commit();
            }

            // Simulate a storage I/O failure right after writes are buffered in CellWriter and before flush.
            dao.setBeforeTxFlushHookForTest(() -> {
                dao.setBeforeTxFlushHookForTest(null);
                throw new org.tripatha.api.persist.RyaDAOException("simulated storage I/O error");
            });
            try (SailRepositoryConnection failedTx = repo.getConnection()) {
                failedTx.begin();
                failedTx.add(ALICE, STATE, VF.createLiteral("leaked-after-io-error"), G1);
                assertThrows(RepositoryException.class, failedTx::commit);
                failedTx.rollback();
            }

            // Next commit replaces G1 and flushes on the exact same DAO/CellWriter.
            try (SailRepositoryConnection nextTx = repo.getConnection()) {
                nextTx.begin();
                nextTx.clear(G1);
                nextTx.add(ALICE, STATE, VF.createLiteral("replacement-ok"), G1);
                nextTx.add(BOB, STATE, VF.createLiteral("g2-ok"), G2);
                nextTx.commit();
            }

            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(Set.of("replacement-ok", "g2-ok"), selectStates(verify));
                assertFalse(verify.hasStatement(ALICE, STATE, VF.createLiteral("leaked-after-io-error"), false, G1),
                        "Buffered write from failed commit leaked after storage I/O error!");
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for shared-authorization writers using different write visibility labels:
     * two clients can both read labels A and B, Client 1 writes under A and Client 2 writes under B.
     * Both increment the same counter in {@code G1}; Client 2 MUST conflict and retry so the
     * counter ends at 2 (not 1), both with and without native snapshots.
     */
    @Test
    public void sharedAuthWritersWithDifferentLabelsDetectLostUpdates() {
        grantAuthorizations("TENANT_A", "TENANT_B");
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setAuths("TENANT_A", "TENANT_B");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final IRI counter = VF.createIRI("urn:vis:counter");
            final IRI countPred = VF.createIRI("urn:vis:count");
            final String q = "SELECT ?n WHERE { GRAPH <" + G1 + "> { <" + counter + "> <" + countPred + "> ?n } }";

            try (SailRepositoryConnection seed = repo.getConnection()) {
                ((RdfCloudTripleStoreConnection<?>) seed.getSailConnection()).getConf().setCv("TENANT_A");
                seed.begin();
                seed.add(counter, countPred, VF.createLiteral(0), G1);
                seed.commit();
            }

            try (SailRepositoryConnection cA = repo.getConnection();
                 SailRepositoryConnection cB = repo.getConnection()) {
                ((RdfCloudTripleStoreConnection<?>) cA.getSailConnection()).getConf().setCv("TENANT_A");
                ((RdfCloudTripleStoreConnection<?>) cB.getSailConnection()).getConf().setCv("TENANT_B");

                cB.begin();
                final int nB = selectInt(cB, q);
                assertEquals(0, nB);

                cA.begin();
                final int nA = selectInt(cA, q);
                assertEquals(0, nA);
                cA.remove(counter, countPred, VF.createLiteral(nA), G1);
                cA.add(counter, countPred, VF.createLiteral(nA + 1), G1);
                cA.commit();

                // Client B read the same counter and writes under TENANT_B -> MUST conflict!
                cB.remove(counter, countPred, VF.createLiteral(nB), G1);
                cB.add(counter, countPred, VF.createLiteral(nB + 1), G1);
                final RepositoryException err = assertThrows(RepositoryException.class, cB::commit);
                assertTrue(hasCause(err, SailConflictException.class),
                        () -> "Expected SailConflictException between shared-auth writers A and B, got: " + err);
                cB.rollback();
            }

            // Client B retries -> reads 1 (labeled TENANT_A), replaces with 2 (labeled TENANT_B).
            try (SailRepositoryConnection cBRetry = repo.getConnection()) {
                ((RdfCloudTripleStoreConnection<?>) cBRetry.getSailConnection()).getConf().setCv("TENANT_B");
                cBRetry.begin();
                final int nB = selectInt(cBRetry, q);
                assertEquals(1, nB);
                cBRetry.remove(counter, countPred, VF.createLiteral(nB), G1);
                cBRetry.add(counter, countPred, VF.createLiteral(nB + 1), G1);
                cBRetry.commit();
            }
            try (SailRepositoryConnection verify = repo.getConnection()) {
                assertEquals(2, selectInt(verify, q));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for saving totals computed from a half-applied cluster commit:
     * while Client 1 holds the lock replacing {@code G1} (after {@code Clear(G1)} and before
     * flushing the replacement triple), Client 2 reads across all graphs via {@code GRAPH ?g} and
     * tries to commit a summary triple to {@code G2}. Client 2 MUST be refused with
     * {@code SailConflictException} while Client 1's commit is in progress, then succeed on retry.
     */
    @Test
    public void crossGraphReadRejectsCommitWhileAnotherGraphCommitIsInProgress() throws Exception {
        final StoreRdfConfiguration conf1 = txConf("graph");
        conf1.setTxRecoveryIntervalMs(0L);
        final StoreRdfConfiguration conf2 = new StoreRdfConfiguration(conf1);
        // Disable consistent-read retry on conf2 so this test explicitly exercises the commit-time
        // live-lock fence even when a caller opts out of seqlock read retries.
        conf2.setTxConsistentReads(false);

        final RdfCloudTripleStore<StoreRdfConfiguration> sail1 = RyaSailFactory.createSail(getStore(), conf1);
        final SailRepository repo1 = new SailRepository(sail1);
        repo1.init();
        final RdfCloudTripleStore<StoreRdfConfiguration> sail2 = RyaSailFactory.createSail(getStore(), conf2);
        final SailRepository repo2 = new SailRepository(sail2);
        repo2.init();
        try {
            final RyaStoreDAO dao1 = (RyaStoreDAO) sail1.getRyaDAO();
            try (SailRepositoryConnection seed = repo1.getConnection()) {
                seed.begin();
                seed.add(ALICE, STATE, VF.createLiteral("v1"), G1);
                seed.commit();
            }

            final java.util.concurrent.CountDownLatch midReplace = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.CountDownLatch finishReplace = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.atomic.AtomicReference<Throwable> tx1Err =
                    new java.util.concurrent.atomic.AtomicReference<>();

            dao1.setBeforeTxFlushHookForTest(() -> {
                dao1.setBeforeTxFlushHookForTest(null);
                // Clear(G1) has already executed; replacement Add("v2") is buffered and not yet flushed.
                midReplace.countDown();
                try {
                    assertTrue(finishReplace.await(10, java.util.concurrent.TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            });

            final Thread tx1 = new Thread(() -> {
                try (SailRepositoryConnection c1 = repo1.getConnection()) {
                    c1.begin();
                    c1.clear(G1);
                    c1.add(ALICE, STATE, VF.createLiteral("v2"), G1);
                    c1.commit();
                } catch (final Throwable t) {
                    tx1Err.set(t);
                }
            });
            tx1.start();
            assertTrue(midReplace.await(10, java.util.concurrent.TimeUnit.SECONDS));

            // Client 2 counts triples across GRAPH ?g while Client 1 is mid-replace and tries to save to G2.
            final String countAllQuery = "SELECT (COUNT(*) AS ?n) WHERE { GRAPH ?g { ?s <urn:state> ?o } }";
            try (SailRepositoryConnection c2 = repo2.getConnection()) {
                c2.begin();
                final int observed = selectInt(c2, countAllQuery);
                c2.add(BOB, VF.createIRI("urn:total"), VF.createLiteral(observed), G2);
                final RepositoryException err = assertThrows(RepositoryException.class, c2::commit);
                assertTrue(hasCause(err, SailConflictException.class),
                        () -> "Cross-graph read commit must conflict while another commit is active, got: " + err);
                c2.rollback();
            }

            finishReplace.countDown();
            tx1.join(10_000L);
            assertEquals(null, tx1Err.get(), () -> "Tx1 should complete cleanly: " + tx1Err.get());

            // Retry Client 2 after Client 1 completes -> observes exact count 1 and commits cleanly.
            try (SailRepositoryConnection c2Retry = repo2.getConnection()) {
                c2Retry.begin();
                final int observed = selectInt(c2Retry, countAllQuery);
                assertEquals(1, observed);
                c2Retry.add(BOB, VF.createIRI("urn:total"), VF.createLiteral(observed), G2);
                c2Retry.commit();
            }
            try (SailRepositoryConnection verify = repo2.getConnection()) {
                assertTrue(verify.hasStatement(BOB, VF.createIRI("urn:total"), VF.createLiteral(1), false, G2));
            }
        } finally {
            repo2.shutDown();
            repo1.shutDown();
        }
    }

    /**
     * Regression test verifying that Sail {@code size()} / {@code size(graph)} and
     * {@code getContextIDs()} record read versions so subsequent commits detect concurrent writes.
     */
    @Test
    public void sizeAndGetContextIDsReadsDetectConcurrentCommits() {
        final StoreRdfConfiguration conf = txConf("graph");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            // 1. size(G1) observes G1 -> concurrent commit to G1 conflicts when c2 writes G2.
            try (SailRepositoryConnection c1 = repo.getConnection();
                 SailRepositoryConnection c2 = repo.getConnection()) {
                c2.begin();
                assertEquals(0L, c2.size(G1));

                c1.begin();
                c1.add(ALICE, STATE, VF.createLiteral("added-g1"), G1);
                c1.commit();

                c2.add(BOB, STATE, VF.createLiteral("from-size-g1"), G2);
                final RepositoryException err = assertThrows(RepositoryException.class, c2::commit);
                assertTrue(hasCause(err, SailConflictException.class),
                        () -> "Expected conflict after size(G1) observed stale version, got: " + err);
                c2.rollback();
            }

            // 2. getContextIDs() observes all graphs -> concurrent commit creating G2 conflicts when c2 writes G1.
            try (SailRepositoryConnection c1 = repo.getConnection();
                 SailRepositoryConnection c2 = repo.getConnection()) {
                c2.begin();
                assertEquals(Set.of(G1), new HashSet<>(c2.getContextIDs().stream().toList()));

                c1.begin();
                c1.add(BOB, STATE, VF.createLiteral("new-graph-g2"), G2);
                c1.commit();

                c2.add(ALICE, STATE, VF.createLiteral("from-contexts"), G1);
                final RepositoryException err = assertThrows(RepositoryException.class, c2::commit);
                assertTrue(hasCause(err, SailConflictException.class),
                        () -> "Expected conflict after getContextIDs() observed stale version, got: " + err);
                c2.rollback();
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for disjoint tenants replacing the same shared unlabelled triple at the same
     * instant: tenant A (auths=[TENANT_A], cv=TENANT_A) and tenant B (auths=[TENANT_B], cv=TENANT_B)
     * must serialize via lock escalation on the deleted unlabelled cell's visibility so both commits
     * never succeed simultaneously (verified both with and without snapshots across 5 rounds).
     */
    @Test
    public void tenantsReplacingSameUnlabelledTripleDetectConflict() throws Exception {
        grantAuthorizations("TENANT_A", "TENANT_B");
        for (final boolean useSnapshots : new boolean[] { true, false }) {
            final org.tripatha.store.spi.Store store = useSnapshots ? getStore() : withoutSnapshots(getStore());
            final StoreRdfConfiguration seedConf = txConf("graph");
            final RdfCloudTripleStore<StoreRdfConfiguration> seedSail = RyaSailFactory.createSail(store, seedConf);
            final SailRepository seedRepo = new SailRepository(seedSail);
            seedRepo.init();

            final StoreRdfConfiguration confA = txConf("graph");
            confA.setAuths("TENANT_A");
            confA.setCv("TENANT_A");
            final RdfCloudTripleStore<StoreRdfConfiguration> sailA = RyaSailFactory.createSail(store, confA);
            final SailRepository repoA = new SailRepository(sailA);
            repoA.init();

            final StoreRdfConfiguration confB = txConf("graph");
            confB.setAuths("TENANT_B");
            confB.setCv("TENANT_B");
            final RdfCloudTripleStore<StoreRdfConfiguration> sailB = RyaSailFactory.createSail(store, confB);
            final SailRepository repoB = new SailRepository(sailB);
            repoB.init();

            try {
                for (int round = 0; round < 5; round++) {
                    final int roundIdx = round;
                    final IRI graph = VF.createIRI("urn:shared-unlabelled-" + useSnapshots + "-" + roundIdx);
                    try (SailRepositoryConnection seed = seedRepo.getConnection()) {
                        seed.begin();
                        seed.clear(graph);
                        seed.add(ALICE, STATE, VF.createLiteral("shared-initial"), graph);
                        seed.commit();
                    }

                    final java.util.concurrent.CyclicBarrier barrier = new java.util.concurrent.CyclicBarrier(2);
                    final java.util.concurrent.atomic.AtomicInteger successes =
                            new java.util.concurrent.atomic.AtomicInteger();
                    final java.util.concurrent.atomic.AtomicInteger conflicts =
                            new java.util.concurrent.atomic.AtomicInteger();
                    final java.util.concurrent.atomic.AtomicReference<Throwable> unexpected =
                            new java.util.concurrent.atomic.AtomicReference<>();

                    final Runnable replace = () -> {
                        final boolean isA = Thread.currentThread().getName().endsWith("-A");
                        final SailRepository repo = isA ? repoA : repoB;
                        final String replacement = isA ? "from-A" : "from-B";
                        try (SailRepositoryConnection c = repo.getConnection()) {
                            c.begin();
                            assertTrue(c.hasStatement(ALICE, STATE, VF.createLiteral("shared-initial"), false, graph));
                            c.remove(ALICE, STATE, VF.createLiteral("shared-initial"), graph);
                            c.add(ALICE, STATE, VF.createLiteral(replacement), graph);
                            barrier.await(10, java.util.concurrent.TimeUnit.SECONDS);
                            c.commit();
                            successes.incrementAndGet();
                        } catch (final RepositoryException err) {
                            if (hasCause(err, SailConflictException.class)) {
                                conflicts.incrementAndGet();
                            } else {
                                unexpected.compareAndSet(null, err);
                            }
                        } catch (final Throwable t) {
                            unexpected.compareAndSet(null, t);
                        }
                    };

                    final Thread tA = new Thread(replace, "tenant-race-A");
                    final Thread tB = new Thread(replace, "tenant-race-B");
                    tA.start();
                    tB.start();
                    tA.join(15_000L);
                    tB.join(15_000L);

                    assertEquals(null, unexpected.get(),
                            () -> "Unexpected error (snapshots=" + useSnapshots + ", round=" + roundIdx + "): "
                                    + unexpected.get());
                    assertTrue(successes.get() == 1 && conflicts.get() == 1,
                            () -> "Expected exactly 1 success and 1 conflict (snapshots=" + useSnapshots
                                    + ", round=" + roundIdx + "), got successes=" + successes.get()
                                    + ", conflicts=" + conflicts.get());
                }
            } finally {
                repoB.shutDown();
                repoA.shutDown();
                seedRepo.shutDown();
            }
        }
    }

    /**
     * Regression test for stale write after a labelled client clears a graph containing unlabelled
     * data: an unlabelled client reads a triple in G1, a client with label TENANT_A clears G1
     * (deleting visible unlabelled triples as well), and the unlabelled client's subsequent commit
     * attempting to write its old value back must fail with {@link SailConflictException}.
     */
    @Test
    public void unlabelledClientConflictsAfterLabelledClientClearsGraph() {
        grantAuthorizations("TENANT_A");
        final StoreRdfConfiguration unlabelledConf = txConf("graph");
        final RdfCloudTripleStore<StoreRdfConfiguration> unlabelledSail =
                RyaSailFactory.createSail(getStore(), unlabelledConf);
        final SailRepository unlabelledRepo = new SailRepository(unlabelledSail);
        unlabelledRepo.init();

        final StoreRdfConfiguration tenantAConf = txConf("graph");
        tenantAConf.setAuths("TENANT_A");
        tenantAConf.setCv("TENANT_A");
        final RdfCloudTripleStore<StoreRdfConfiguration> tenantASail =
                RyaSailFactory.createSail(getStore(), tenantAConf);
        final SailRepository tenantARepo = new SailRepository(tenantASail);
        tenantARepo.init();

        try {
            try (SailRepositoryConnection seed = unlabelledRepo.getConnection()) {
                seed.begin();
                seed.add(ALICE, STATE, VF.createLiteral("unlabelled-v1"), G1);
                seed.commit();
            }

            try (SailRepositoryConnection reader = unlabelledRepo.getConnection()) {
                reader.begin();
                assertTrue(reader.hasStatement(ALICE, STATE, VF.createLiteral("unlabelled-v1"), false, G1));

                // Tenant A clears G1 -> removes unlabelled triples too and bumps unlabelled G1 version.
                try (SailRepositoryConnection clearer = tenantARepo.getConnection()) {
                    clearer.begin();
                    clearer.clear(G1);
                    clearer.commit();
                }

                // Unlabelled client tries to write its old value back -> must conflict.
                reader.add(ALICE, STATE, VF.createLiteral("unlabelled-v1"), G1);
                final RepositoryException err = assertThrows(RepositoryException.class, reader::commit);
                assertTrue(hasCause(err, SailConflictException.class),
                        () -> "Unlabelled client must conflict after labelled CLEAR GRAPH, got: " + err);
                reader.rollback();
            }

            try (SailRepositoryConnection verify = unlabelledRepo.getConnection()) {
                assertFalse(verify.hasStatement(ALICE, STATE, VF.createLiteral("unlabelled-v1"), false, G1));
            }
        } finally {
            tenantARepo.shutDown();
            unlabelledRepo.shutDown();
        }
    }

    /**
     * Regression test verifying that active-lock tracking stays bounded (O(1) active slots rather
     * than scanning all historical released lock rows) after writing many distinct graphs, and that
     * released lock rows on RocksDB/Accumulo are deleted rather than accumulating.
     */
    @Test
    public void activeLockRegistryStaysBoundedAcrossManyDistinctGraphs() {
        final StoreRdfConfiguration conf = txConf("graph");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final int graphs = "rocksdb".equals(getStore().backend()) ? 500 : 80;
            try (SailRepositoryConnection c = repo.getConnection()) {
                for (int i = 0; i < graphs; i++) {
                    final IRI g = VF.createIRI("urn:many-graphs:" + i);
                    c.begin();
                    c.add(ALICE, STATE, VF.createLiteral("v" + i), g);
                    c.commit();
                }
            }

            // Verify all-graph read + commit still works and active-lock registry stays <= 32 rows.
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                try (TupleQueryResult res = c.prepareTupleQuery("SELECT (COUNT(*) AS ?n) WHERE { ?s <urn:state> ?o }")
                        .evaluate()) {
                    assertTrue(res.hasNext());
                    assertEquals(graphs, ((org.eclipse.rdf4j.model.Literal) res.next().getValue("n")).intValue());
                }
                c.add(BOB, STATE, VF.createLiteral("after-many"), G2);
                c.commit();
            }

            final String txLog = conf.getTableLayoutStrategy().getTxLog();
            int actRows = 0;
            try (org.tripatha.store.spi.CellScanner cells = getStore().scan(txLog,
                    org.tripatha.store.spi.KeyRange.prefix("act:".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                    org.tripatha.store.spi.ScanSpec.builder(org.tripatha.store.spi.Auths.NONE).build())) {
                while (cells.hasNext()) {
                    cells.next();
                    actRows++;
                }
            }
            final int foundActRows = actRows;
            assertTrue(foundActRows <= 32,
                    () -> "Active-lock registry must stay bounded at <= 32 slots, found " + foundActRows);

            if ("rocksdb".equals(getStore().backend())) {
                int remainingLockRows = 0;
                try (org.tripatha.store.spi.CellScanner cells = getStore().scan(txLog,
                        org.tripatha.store.spi.KeyRange.prefix("lock:".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                        org.tripatha.store.spi.ScanSpec.builder(org.tripatha.store.spi.Auths.NONE).build())) {
                    while (cells.hasNext()) {
                        cells.next();
                        remainingLockRows++;
                    }
                }
                assertEquals(0, remainingLockRows,
                        "Released lock rows should be deleted on " + getStore().backend());
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Verifies seqlock read-verify-retry ({@code tx.consistentreads=true}) on non-snapshot stores
     * (Accumulo, HBase, and simulated no-snapshot RocksDB): read-only queries never observe a
     * half-applied commit, unrelated graphs do not block each other, exhausted retries fail safe
     * with {@link SailConflictException}, crashed commits are recovered on read, multi-query
     * transactions cannot mix versions, and the row buffer cap is enforced.
     */
    @Test
    public void consistentReadNeverObservesHalfAppliedCommitOnCluster() throws Exception {
        final org.tripatha.store.spi.Store noSnap = withoutSnapshots(getStore());
        final StoreRdfConfiguration conf1 = txConf("graph");
        conf1.setTxRecoveryIntervalMs(0L);
        conf1.setTxConsistentReads(true);
        conf1.setTxConsistentReadRetries(10);
        final StoreRdfConfiguration conf2 = new StoreRdfConfiguration(conf1);

        final RdfCloudTripleStore<StoreRdfConfiguration> sail1 = RyaSailFactory.createSail(noSnap, conf1);
        final SailRepository repo1 = new SailRepository(sail1);
        repo1.init();
        final RdfCloudTripleStore<StoreRdfConfiguration> sail2 = RyaSailFactory.createSail(noSnap, conf2);
        final SailRepository repo2 = new SailRepository(sail2);
        repo2.init();

        try {
            final RyaStoreDAO dao1 = (RyaStoreDAO) sail1.getRyaDAO();
            try (SailRepositoryConnection seed = repo1.getConnection()) {
                seed.begin();
                seed.add(ALICE, STATE, VF.createLiteral("v1"), G1);
                seed.add(BOB, STATE, VF.createLiteral("unrelated-g2"), G2);
                seed.commit();
            }

            // 1. Pause Tx1 mid-replace on G1 (Clear(G1) executed, Add("v2") not yet flushed).
            //    - Unrelated read-only GRAPH <G2> must succeed immediately without blocking.
            //    - Read-only GRAPH <G1> with low retry budget must throw SailConflictException (never return 0).
            //    - Read-only GRAPH ?g COUNT(*), getStatements(G1), size(G1), getContextIDs() running while
            //      Tx1 finishes after 40ms must retry and return exact consistent post-commit state (never 0).
            final java.util.concurrent.CountDownLatch midReplace = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.CountDownLatch releaseTx1 = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.atomic.AtomicReference<Throwable> tx1Err =
                    new java.util.concurrent.atomic.AtomicReference<>();

            dao1.setBeforeTxFlushHookForTest(() -> {
                dao1.setBeforeTxFlushHookForTest(null);
                midReplace.countDown();
                try {
                    assertTrue(releaseTx1.await(10, java.util.concurrent.TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            });

            final Thread tx1 = new Thread(() -> {
                try (SailRepositoryConnection c1 = repo1.getConnection()) {
                    c1.begin();
                    c1.clear(G1);
                    c1.add(ALICE, STATE, VF.createLiteral("v2"), G1);
                    c1.commit();
                } catch (final Throwable t) {
                    tx1Err.set(t);
                }
            });
            tx1.start();
            assertTrue(midReplace.await(10, java.util.concurrent.TimeUnit.SECONDS));

            // 1a. Unrelated graph G2 query succeeds immediately while G1 is mid-replace.
            try (SailRepositoryConnection cG2 = repo2.getConnection()) {
                final int g2Count = selectInt(cG2,
                        "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <" + G2 + "> { ?s <urn:state> ?o } }");
                assertEquals(1, g2Count);
            }

            // 1b. Read-only query on G1 with short wait budget fails safe with TxReadBusyException (HTTP 503 + Retry-After) rather than returning 0.
            final StoreRdfConfiguration lowRetryConf = new StoreRdfConfiguration(conf2);
            lowRetryConf.setTxConsistentReadRetries(1);
            lowRetryConf.setTxConsistentReadWaitMs(50L);
            final RdfCloudTripleStore<StoreRdfConfiguration> lowRetrySail =
                    RyaSailFactory.createSail(noSnap, lowRetryConf);
            final SailRepository lowRetryRepo = new SailRepository(lowRetrySail);
            lowRetryRepo.init();
            try (SailRepositoryConnection cFail = lowRetryRepo.getConnection()) {
                final RuntimeException err = assertThrows(RuntimeException.class, () ->
                        selectInt(cFail, "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <" + G1 + "> { ?s <urn:state> ?o } }"));
                assertTrue(hasCause(err, org.tripatha.store.tx.TxReadBusyException.class),
                        () -> "Expected TxReadBusyException when consistent read wait expires, got: " + err);
            } finally {
                lowRetryRepo.shutDown();
            }

            // 1c. Release Tx1 after 40ms while a read-only GRAPH ?g query is executing -> waits/retries and sees 2 (never 1).
            final Thread releaser = new Thread(() -> {
                try {
                    Thread.sleep(40L);
                } catch (final InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                } finally {
                    releaseTx1.countDown();
                }
            });
            releaser.start();
            try (SailRepositoryConnection cAll = repo2.getConnection()) {
                final int total = selectInt(cAll,
                        "SELECT (COUNT(*) AS ?n) WHERE { GRAPH ?g { ?s <urn:state> ?o } }");
                assertEquals(2, total, "Consistent read-only GRAPH ?g must never observe half-applied count 1");
                assertEquals(1L, cAll.size(G1));
                assertTrue(cAll.hasStatement(ALICE, STATE, VF.createLiteral("v2"), false, G1));
                assertEquals(Set.of(G1, G2), new HashSet<>(cAll.getContextIDs().stream().toList()));
            }
            releaser.join(5_000L);
            tx1.join(10_000L);
            assertEquals(null, tx1Err.get(), () -> "Tx1 failed: " + tx1Err.get());

            // 2. Crashed mid-apply commit (expired journal entry) is recovered automatically by a read-only query.
            final long now = System.currentTimeMillis();
            final RyaStatement crashedStmt = new RyaStatement(new RyaIRI(ALICE.stringValue()),
                    new RyaIRI(STATE.stringValue()), new RyaType("from-crashed-tx"), new RyaIRI(G1.stringValue()),
                    null, null, null, now - 5_000L);
            final TxBatch crashedBatch = new TxBatch("crashed-read-recover", "", List.of(
                    new TxBatch.Clear(List.of(new RyaIRI(G1.stringValue()))),
                    new TxBatch.Add(crashedStmt)));
            dao1.txCoordinator().journal().writeCommittedAt(crashedBatch, now - 35_000L, now - 2_000L);
            try (SailRepositoryConnection reader = repo2.getConnection()) {
                final Set<String> vals = new HashSet<>();
                try (TupleQueryResult res = reader.prepareTupleQuery(
                        "SELECT ?v WHERE { GRAPH <" + G1 + "> { ?s <urn:state> ?v } }").evaluate()) {
                    while (res.hasNext()) {
                        vals.add(res.next().getValue("v").stringValue());
                    }
                }
                assertEquals(Set.of("from-crashed-tx"), vals);
            }

            // 3. Multi-query read-only transaction detects concurrent commit between Q1 and Q2.
            try (SailRepositoryConnection txRead = repo2.getConnection();
                 SailRepositoryConnection writer = repo1.getConnection()) {
                txRead.begin();
                assertEquals(1, selectInt(txRead,
                        "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <" + G1 + "> { ?s <urn:state> ?o } }"));

                writer.begin();
                writer.add(BOB, STATE, VF.createLiteral("v3"), G1);
                writer.commit();

                final RuntimeException err = assertThrows(RuntimeException.class, () ->
                        selectInt(txRead, "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <" + G1 + "> { ?s <urn:state> ?o } }"));
                assertTrue(hasCause(err, SailConflictException.class),
                        () -> "Multi-query read tx must reject version drift between Q1 and Q2, got: " + err);
                txRead.rollback();
            }

            // 4. Row cap enforcement: fails fast with TxConsistentReadLimitException (HTTP 413),
            //    while hasStatement() stops at the first match and succeeds even on graphs above the cap.
            try (SailRepositoryConnection addMore = repo1.getConnection()) {
                addMore.begin();
                addMore.add(VF.createIRI("urn:charlie"), STATE, VF.createLiteral("v4"), G1);
                addMore.commit();
            }
            final StoreRdfConfiguration cappedConf = new StoreRdfConfiguration(conf2);
            cappedConf.setTxConsistentReadMaxRows(1);
            final RdfCloudTripleStore<StoreRdfConfiguration> cappedSail =
                    RyaSailFactory.createSail(noSnap, cappedConf);
            final SailRepository cappedRepo = new SailRepository(cappedSail);
            cappedRepo.init();
            try (SailRepositoryConnection cCap = cappedRepo.getConnection()) {
                assertTrue(cCap.hasStatement(null, null, null, false, G1),
                        "hasStatement must stop at the first match even when graph size exceeds consistentReadMaxRows");
                final RuntimeException err = assertThrows(RuntimeException.class, () ->
                        cCap.getStatements(null, STATE, null, false, G1).stream().toList());
                assertTrue(hasCause(err, org.tripatha.store.tx.TxConsistentReadLimitException.class),
                        () -> "Expected TxConsistentReadLimitException (HTTP 413), got: " + err);
            } finally {
                cappedRepo.shutDown();
            }

            // 5. Batched txlog RPCs: a single-triple consistent lookup must issue <= 5 total store
            //    scans (1 pre batchScan + data lookup + 2 ordered post batchScans: locks/tx then versions)
            //    rather than 12 separate scans.
            final java.util.concurrent.atomic.AtomicInteger scanCalls =
                    new java.util.concurrent.atomic.AtomicInteger();
            final org.tripatha.store.spi.Store countingStore = countingNoSnapshotStore(getStore(), scanCalls);
            final RdfCloudTripleStore<StoreRdfConfiguration> countSail =
                    RyaSailFactory.createSail(countingStore, new StoreRdfConfiguration(conf2));
            final SailRepository countRepo = new SailRepository(countSail);
            countRepo.init();
            try (SailRepositoryConnection cCount = countRepo.getConnection()) {
                scanCalls.set(0);
                final List<Statement> got = cCount.getStatements(ALICE, STATE, null, false, G1).stream().toList();
                assertEquals(1, got.size());
                final int totalScans = scanCalls.get();
                assertTrue(totalScans <= 5,
                        () -> "Single-triple consistent lookup should use <= 5 store scans (1 pre + data + 2 ordered post), used " + totalScans);
            } finally {
                countRepo.shutDown();
            }
        } finally {
            repo2.shutDown();
            repo1.shutDown();
        }
    }

    /**
     * Regression test for multi-graph read-only transactions on non-snapshot stores: while a writer
     * continuously transfers balances between G1 and G2 (invariant G1 + G2 == 100), a reader running
     * two separate queries (Q1 on G1, then Q2 on G2) inside one read-only transaction and committing
     * must NEVER return a torn sum != 100, and read-only commit() must also detect post-read drift.
     */
    @Test
    public void multiGraphReadOnlyTransactionNeverSeesTornTransferOnCluster() throws Exception {
        final org.tripatha.store.spi.Store noSnap = withoutSnapshots(getStore());
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        conf.setTxConsistentReads(true);
        conf.setTxConsistentReadWaitMs(100L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(noSnap, conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final IRI bal = VF.createIRI("urn:balance");
            final IRI acct = VF.createIRI("urn:acct");
            try (SailRepositoryConnection seed = repo.getConnection()) {
                seed.begin();
                seed.add(acct, bal, VF.createLiteral(50), G1);
                seed.add(acct, bal, VF.createLiteral(50), G2);
                seed.commit();
            }

            // 1. Explicit read-only commit check: Q1 reads G1, writer updates G1 before commit() -> commit() conflicts.
            try (SailRepositoryConnection ro = repo.getConnection();
                 SailRepositoryConnection wr = repo.getConnection()) {
                ro.begin();
                assertEquals(50, selectInt(ro, "SELECT ?n WHERE { GRAPH <" + G1 + "> { <urn:acct> <urn:balance> ?n } }"));

                wr.begin();
                wr.clear(G1);
                wr.add(acct, bal, VF.createLiteral(40), G1);
                wr.clear(G2);
                wr.add(acct, bal, VF.createLiteral(60), G2);
                wr.commit();

                final RepositoryException err = assertThrows(RepositoryException.class, ro::commit);
                assertTrue(hasCause(err, SailConflictException.class),
                        () -> "Read-only commit() must reject version drift after Q1, got: " + err);
                ro.rollback();
            }

            // 2. Concurrent invariant test: writer continuously transfers between G1 and G2 (sum == 100),
            //    reader executes Q1(G1) then Q2(G2) in one read-only tx. Zero torn sums allowed!
            final java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean(false);
            final java.util.concurrent.atomic.AtomicReference<Throwable> writerErr =
                    new java.util.concurrent.atomic.AtomicReference<>();
            final Thread writer = new Thread(() -> {
                final java.util.Random rng = new java.util.Random(42L);
                while (!stop.get()) {
                    final int a = rng.nextInt(101);
                    final int b = 100 - a;
                    try (SailRepositoryConnection w = repo.getConnection()) {
                        w.begin();
                        w.clear(G1);
                        w.add(acct, bal, VF.createLiteral(a), G1);
                        w.clear(G2);
                        w.add(acct, bal, VF.createLiteral(b), G2);
                        w.commit();
                        Thread.sleep("rocksdb".equals(getStore().backend()) ? 5L : 50L);
                    } catch (final RepositoryException conflict) {
                        if (!hasCause(conflict, SailConflictException.class)) {
                            writerErr.compareAndSet(null, conflict);
                            return;
                        }
                    } catch (final Throwable t) {
                        writerErr.compareAndSet(null, t);
                        return;
                    }
                }
            }, "transfer-writer");
            writer.start();

            int consistentReads = 0;
            int conflicts = 0;
            try {
                final String qG1 = "SELECT ?n WHERE { GRAPH <" + G1 + "> { <urn:acct> <urn:balance> ?n } }";
                final String qG2 = "SELECT ?n WHERE { GRAPH <" + G2 + "> { <urn:acct> <urn:balance> ?n } }";
                for (int i = 0; i < 40; i++) {
                    try (SailRepositoryConnection r = repo.getConnection()) {
                        r.begin();
                        try {
                            final int a = selectInt(r, qG1);
                            final int b = selectInt(r, qG2);
                            r.commit();
                            assertEquals(100, a + b,
                                    () -> "Torn multi-graph read-only transaction: G1=" + a + ", G2=" + b);
                            consistentReads++;
                        } catch (final RuntimeException err) {
                            if (hasCause(err, SailConflictException.class)) {
                                conflicts++;
                                r.rollback();
                            } else {
                                throw err;
                            }
                        }
                    }
                }
            } finally {
                stop.set(true);
                writer.join(10_000L);
            }
            assertEquals(null, writerErr.get(), () -> "Writer failed: " + writerErr.get());
            assertTrue(consistentReads > 0, "Expected at least one consistent multi-graph read-only tx to succeed");
            assertTrue(consistentReads + conflicts == 40,
                    "Every read-only tx must either observe sum == 100 or cleanly conflict");
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for the post-read {@code batchScan} reordering race: adversarially evaluates
     * {@code ver:*} ranges BEFORE {@code lock:*}/{@code act:*}/{@code tx:*} ranges inside every
     * {@code batchScan} with a 2 ms inter-range delay while a writer continuously replaces G1.
     * Because the post-read barrier scans locks/journal first and versions in a separate subsequent
     * call, a read-only query must NEVER accept a half-applied count of 0.
     */
    @Test
    public void postReadLockBeforeVersionOrderPreventsBatchScanReorderingRace() throws Exception {
        final org.tripatha.store.spi.Store adversarial = versionFirstDelayedNoSnapshotStore(getStore());
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        conf.setTxConsistentReads(true);
        conf.setTxConsistentReadWaitMs(500L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(adversarial, conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            try (SailRepositoryConnection seed = repo.getConnection()) {
                seed.begin();
                seed.add(ALICE, STATE, VF.createLiteral("v0"), G1);
                seed.commit();
            }

            final java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean(false);
            final java.util.concurrent.atomic.AtomicReference<Throwable> writerErr =
                    new java.util.concurrent.atomic.AtomicReference<>();
            final Thread writer = new Thread(() -> {
                int i = 1;
                while (!stop.get()) {
                    try (SailRepositoryConnection w = repo.getConnection()) {
                        w.begin();
                        w.clear(G1);
                        w.add(ALICE, STATE, VF.createLiteral("v" + (i++)), G1);
                        w.commit();
                        Thread.sleep(15L + (i % 15));
                    } catch (final RepositoryException conflict) {
                        if (!hasCause(conflict, SailConflictException.class)) {
                            writerErr.compareAndSet(null, conflict);
                            return;
                        }
                    } catch (final Throwable t) {
                        writerErr.compareAndSet(null, t);
                        return;
                    }
                }
            }, "reorder-writer");
            writer.start();

            int goodReads = 0;
            try {
                final String q = "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <" + G1 + "> { ?s <urn:state> ?o } }";
                for (int i = 0; i < 40; i++) {
                    try (SailRepositoryConnection r = repo.getConnection()) {
                        final int count = selectInt(r, q);
                        assertEquals(1, count,
                                "Ordered post-read check (locks/journal then versions) must never return half-applied 0");
                        goodReads++;
                    } catch (final RuntimeException busy) {
                        if (!hasCause(busy, SailConflictException.class)) {
                            throw busy;
                        }
                    }
                }
            } finally {
                stop.set(true);
                writer.join(10_000L);
            }
            assertEquals(null, writerErr.get(), () -> "Writer failed: " + writerErr.get());
            final int completed = goodReads;
            assertTrue(completed >= 5,
                    () -> "Expected at least 5 consistent reads to succeed under reordering, got " + completed);
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Verifies that {@link RyaStoreDAO#init()} refuses to initialize transactional mode
     * ({@code tx.enabled=true}) on a store configured with eventual scan consistency
     * (such as {@code accumulo.scan-consistency=eventual}).
     */
    @Test
    public void transactionsRefuseEventualScanConsistencyStore() {
        final org.tripatha.store.spi.Store eventualStore = (org.tripatha.store.spi.Store)
                java.lang.reflect.Proxy.newProxyInstance(
                        org.tripatha.store.spi.Store.class.getClassLoader(),
                        new Class<?>[] { org.tripatha.store.spi.Store.class },
                        (proxy, method, args) -> {
                            if ("eventualScans".equals(method.getName()) && method.getParameterCount() == 0) {
                                return true;
                            }
                            try {
                                return method.invoke(getStore(), args);
                            } catch (final java.lang.reflect.InvocationTargetException e) {
                                throw e.getTargetException();
                            }
                        });
        final StoreRdfConfiguration conf = txConf("graph");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(eventualStore, conf);
        final SailRepository repo = new SailRepository(sail);
        try {
            final RuntimeException err = assertThrows(RuntimeException.class, repo::init);
            assertTrue(err.getMessage().contains("eventual")
                            || (err.getCause() != null && err.getCause().getMessage().contains("eventual")),
                    () -> "Expected eventual scan consistency rejection, got: " + err);
        } finally {
            try {
                repo.shutDown();
            } catch (final RuntimeException ignored) {
            }
        }
    }

    private static org.tripatha.store.spi.Store versionFirstDelayedNoSnapshotStore(
            final org.tripatha.store.spi.Store delegate) {
        return (org.tripatha.store.spi.Store) java.lang.reflect.Proxy.newProxyInstance(
                org.tripatha.store.spi.Store.class.getClassLoader(),
                new Class<?>[] { org.tripatha.store.spi.Store.class },
                (proxy, method, args) -> {
                    final String name = method.getName();
                    if ("supportsSnapshots".equals(name) && method.getParameterCount() == 0) {
                        return false;
                    }
                    if ("batchScan".equals(name) && args.length == 3
                            && args[1] instanceof java.util.Collection<?> rawRanges) {
                        final String table = (String) args[0];
                        final org.tripatha.store.spi.ScanSpec spec = (org.tripatha.store.spi.ScanSpec) args[2];
                        final List<org.tripatha.store.spi.KeyRange> sorted = new java.util.ArrayList<>();
                        for (final Object o : rawRanges) {
                            sorted.add((org.tripatha.store.spi.KeyRange) o);
                        }
                        // Put ver:* ranges strictly FIRST (reverse of safe order) to expose any
                        // single-batchScan ordering bug.
                        sorted.sort((a, b) -> {
                            final boolean aVer = a.start() != null && a.start().length >= 4
                                    && a.start()[0] == 'v' && a.start()[1] == 'e' && a.start()[2] == 'r' && a.start()[3] == ':';
                            final boolean bVer = b.start() != null && b.start().length >= 4
                                    && b.start()[0] == 'v' && b.start()[1] == 'e' && b.start()[2] == 'r' && b.start()[3] == ':';
                            return Boolean.compare(bVer, aVer);
                        });
                        final List<org.tripatha.store.spi.Cell> collected = new java.util.ArrayList<>();
                        for (int idx = 0; idx < sorted.size(); idx++) {
                            if (idx > 0) {
                                try {
                                    Thread.sleep(2L);
                                } catch (final InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                            try (org.tripatha.store.spi.CellScanner sc = delegate.scan(table, sorted.get(idx), spec)) {
                                while (sc.hasNext()) {
                                    collected.add(sc.next());
                                }
                            }
                        }
                        final java.util.Iterator<org.tripatha.store.spi.Cell> it = collected.iterator();
                        return new org.tripatha.store.spi.CellScanner() {
                            @Override
                            public boolean hasNext() {
                                return it.hasNext();
                            }

                            @Override
                            public org.tripatha.store.spi.Cell next() {
                                return it.next();
                            }

                            @Override
                            public void close() {
                            }
                        };
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (final java.lang.reflect.InvocationTargetException e) {
                        throw e.getTargetException();
                    }
                });
    }

    private static int selectInt(final SailRepositoryConnection conn, final String sparql) {
        final List<Integer> vals = selectInts(conn, sparql);
        assertEquals(1, vals.size(), () -> "Expected 1 integer binding for " + sparql + ", got: " + vals);
        return vals.get(0);
    }

    private static List<Integer> selectInts(final SailRepositoryConnection conn, final String sparql) {
        final List<Integer> out = new java.util.ArrayList<>();
        try (TupleQueryResult res = conn.prepareTupleQuery(sparql).evaluate()) {
            while (res.hasNext()) {
                out.add(((org.eclipse.rdf4j.model.Literal) res.next().getValue("n")).intValue());
            }
        }
        return out;
    }

    private static Set<String> selectStates(final SailRepositoryConnection conn) {
        final Set<String> values = new HashSet<>();
        try (TupleQueryResult res = conn.prepareTupleQuery("SELECT ?v WHERE { ?s <urn:state> ?v }").evaluate()) {
            while (res.hasNext()) {
                values.add(res.next().getValue("v").stringValue());
            }
        }
        return values;
    }

    private static org.tripatha.store.spi.Store countingNoSnapshotStore(final org.tripatha.store.spi.Store delegate,
            final java.util.concurrent.atomic.AtomicInteger scanCalls) {
        return (org.tripatha.store.spi.Store) java.lang.reflect.Proxy.newProxyInstance(
                org.tripatha.store.spi.Store.class.getClassLoader(),
                new Class<?>[] { org.tripatha.store.spi.Store.class },
                (proxy, method, args) -> {
                    final String name = method.getName();
                    if ("supportsSnapshots".equals(name) && method.getParameterCount() == 0) {
                        return false;
                    }
                    if ("scan".equals(name) || "batchScan".equals(name)) {
                        scanCalls.incrementAndGet();
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (final java.lang.reflect.InvocationTargetException e) {
                        throw e.getTargetException();
                    }
                });
    }

    /** A commit that clears two graphs and refills them, paused before its last write: no read sees a part of it. */
    @Test
    public void readsOnSnapshotStoreNeverSeeHalfAppliedClear() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(getStore().supportsSnapshots(),
                "clusters are covered by consistentReadNeverObservesHalfAppliedCommitOnCluster");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), txConf("graph"));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            replaceBoth(repo, "v1");
            final java.util.concurrent.CountDownLatch paused = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.CountDownLatch resume = new java.util.concurrent.CountDownLatch(1);
            dao.setBeforeTxFlushHookForTest(() -> {
                dao.setBeforeTxFlushHookForTest(null);
                paused.countDown();
                try {
                    assertTrue(resume.await(20, java.util.concurrent.TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            });
            final java.util.concurrent.CompletableFuture<Void> commit =
                    java.util.concurrent.CompletableFuture.runAsync(() -> replaceBoth(repo, "v2"));
            try {
                assertTrue(paused.await(20, java.util.concurrent.TimeUnit.SECONDS));
                for (final boolean inTransaction : new boolean[] {false, true}) {
                    try (SailRepositoryConnection c = repo.getConnection()) {
                        if (inTransaction) {
                            c.begin();
                        }
                        assertEquals(Set.of("v1"), selectStates(c));
                        assertEquals(1, selectInt(c, "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <" + G1 + "> { ?s <" + STATE
                                + "> ?v } GRAPH <" + G2 + "> { ?t <" + STATE + "> ?v } }"));
                        assertEquals(1, c.getStatements(ALICE, STATE, null, false, G1).stream().count());
                        assertTrue(c.hasStatement(BOB, STATE, null, false, G2));
                    }
                }
            } finally {
                resume.countDown();
            }
            commit.get(20, java.util.concurrent.TimeUnit.SECONDS);
            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(Set.of("v2"), selectStates(c));
                assertEquals(2L, c.size());
            }
        } finally {
            repo.shutDown();
        }
    }

    /** A join looks up its second row after a commit replaced both graphs: it still sees the first state. */
    @Test
    public void queryOutsideTransactionReadsOneSnapshotToTheEnd() {
        org.junit.jupiter.api.Assumptions.assumeTrue(getStore().supportsSnapshots(), "needs native snapshots");
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setJoinBatchSize(1); // one lookup per row, made when the row is asked for
        final SailRepository repo = new SailRepository(RyaSailFactory.createSail(getStore(), conf));
        repo.init();
        try {
            replaceJoined(repo, "v1");
            try (SailRepositoryConnection c = repo.getConnection();
                    TupleQueryResult res = c.prepareTupleQuery("SELECT ?v ?w WHERE { GRAPH <" + G1 + "> { ?s <" + STATE
                            + "> ?v } GRAPH <" + G2 + "> { ?s <" + STATE + "> ?w } }").evaluate()) {
                for (int row = 0; row < 3; row++) {
                    final org.eclipse.rdf4j.query.BindingSet found = res.next();
                    assertEquals("v1", found.getValue("v").stringValue());
                    assertEquals("v1", found.getValue("w").stringValue(), "row " + row);
                    if (row == 0) {
                        replaceJoined(repo, "v2");
                    }
                }
                assertFalse(res.hasNext());
                // The next query of the same connection is up to date.
                assertEquals(Set.of("v2"), selectStates(c));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for the cluster crash-recovery bug on Accumulo and HBase: when a commit
     * contains {@code CLEAR GRAPH} + {@code INSERT} and Server 1 crashes after writing the new rows
     * at timestamp {@code T} (before completing the commit), Server 2's recovery replays
     * {@code CLEAR} (writing {@code Delete(T)} tombstones) and then re-inserts. On Accumulo and
     * HBase, {@code Delete(T)} beats {@code Put(T)} on a same-timestamp tie; recovery must stamp
     * the re-inserted rows (and {@code graphs} marker) strictly newer than {@code T}.
     */
    @Test
    public void recoveryAfterClearAndInsertCrashPreservesCommittedDataOnAllBackends() throws Exception {
        final StoreRdfConfiguration conf = txConf("graph");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            dao.txCoordinator().ensureTable();

            // Seed G1 with an older statement.
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("old-v1"), G1);
                c.commit();
            }

            // Build a committed journal batch: CLEAR G1 + INSERT (ALICE, STATE, "recovered-v2") at T.
            final long commitTs = System.currentTimeMillis() + 5_000L;
            final RyaIRI ryaG1 = RdfToRyaConversions.convertIRI(G1);
            final RyaStatement addStmt = new RyaStatement(
                    RdfToRyaConversions.convertIRI(ALICE),
                    RdfToRyaConversions.convertIRI(STATE),
                    RdfToRyaConversions.convertValue(VF.createLiteral("recovered-v2")),
                    ryaG1, null, new byte[0], new byte[0], commitTs);
            final String txId = "crash-clear-insert-1";
            final String scopeG1 = TxLockManager.graphScope(ryaG1, "");
            final String scopeAny = TxLockManager.anyWriteScope("");
            final long preG1 = dao.txCoordinator().locks().readVersion(scopeG1);
            final long preAny = dao.txCoordinator().locks().readVersion(scopeAny);
            final TxBatch batch = new TxBatch(
                    txId, "",
                    List.of(new TxBatch.Clear(List.of(ryaG1)), new TxBatch.Add(addStmt)),
                    List.of(scopeG1),
                    List.of(scopeG1, scopeAny),
                    Map.of(scopeG1, preG1, scopeAny, preAny));

            // Persist the journal entry as already expired, and simulate Server 1 writing all rows
            // at commitTs before crashing (never bumping versions or removing the journal entry).
            final long past = System.currentTimeMillis() - 60_000L;
            dao.txCoordinator().journal().writeCommittedAt(batch, past - 5_000L, past);
            dao.applyTxBatch(batch, conf, true);

            // Server 2 recovers the expired journal entry: CLEAR deletes the commitTs rows, then
            // re-inserts them with a strictly greater timestamp so Delete(commitTs) cannot shadow them.
            assertEquals(1, dao.recoverTransactions(true));
            assertEquals(0, dao.pendingTransactions(false).size());

            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(Set.of("recovered-v2"), selectStates(c),
                        "Committed row must survive CLEAR+INSERT crash recovery on " + getStore().backend());
                assertTrue(c.hasStatement(ALICE, STATE, VF.createLiteral("recovered-v2"), false, G1),
                        "Statement must be visible via SPO lookup");
                assertEquals(1, selectInt(c,
                        "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <" + G1 + "> { ?s <" + STATE + "> \"recovered-v2\" } }"),
                        "Statement must be visible via PO/OSP lookup");
                assertTrue(c.getContextIDs().stream().toList().contains(G1),
                        "Named graph marker must survive CLEAR+INSERT crash recovery");
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for consecutive crashes during recovery of {@code CLEAR} + {@code INSERT}:
     * Attempt 1 writes {@code Put(T)} and crashes; Recovery 1 deletes {@code Put(T)} with
     * {@code Delete(T)} (leaving the graph empty) and crashes before re-inserting; Recovery 2 scans
     * an empty graph and must still stamp its re-inserted rows strictly above {@code T} using the
     * durable {@code j:mints} floor in {@code <prefix>txlog}.
     */
    @Test
    public void doubleCrashBetweenClearAndInsertDuringRecoveryStillPreservesCommittedData() throws Exception {
        final StoreRdfConfiguration conf = txConf("graph");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            dao.txCoordinator().ensureTable();

            final long commitTs = System.currentTimeMillis() + 10_000L;
            final RyaIRI ryaG1 = RdfToRyaConversions.convertIRI(G1);
            final RyaStatement addStmt = new RyaStatement(
                    RdfToRyaConversions.convertIRI(ALICE),
                    RdfToRyaConversions.convertIRI(STATE),
                    RdfToRyaConversions.convertValue(VF.createLiteral("double-crash-v2")),
                    ryaG1, null, new byte[0], new byte[0], commitTs);
            final String txId = "double-crash-clear-insert-1";
            final String scopeG1 = TxLockManager.graphScope(ryaG1, "");
            final String scopeAny = TxLockManager.anyWriteScope("");
            final long preG1 = dao.txCoordinator().locks().readVersion(scopeG1);
            final long preAny = dao.txCoordinator().locks().readVersion(scopeAny);
            final TxBatch batch = new TxBatch(
                    txId, "",
                    List.of(new TxBatch.Clear(List.of(ryaG1)), new TxBatch.Add(addStmt)),
                    List.of(scopeG1),
                    List.of(scopeG1, scopeAny),
                    Map.of(scopeG1, preG1, scopeAny, preAny));

            // Attempt 1 writes Put(commitTs) and crashes.
            final long past = System.currentTimeMillis() - 60_000L;
            dao.txCoordinator().journal().writeCommittedAt(batch, past - 5_000L, past);
            dao.applyTxBatch(batch, conf, true);

            // Recovery 1 starts, runs CLEAR (leaving Delete(commitTs) tombstones and an empty G1),
            // and crashes before writing the Add entries.
            assertThrows(RuntimeException.class, () -> dao.txCoordinator().journal().recover(b -> {
                dao.dropGraph(conf, ryaG1);
                throw new RuntimeException("simulated crash right after CLEAR during recovery 1");
            }, true, conf.getTxLockLeaseMs()));
            assertEquals(1, dao.pendingTransactions(false).size(), "Journal entry must remain pending after failed recovery 1");

            // Verify G1 currently appears empty directly at the DAO layer (without triggering
            // seqlock consistent-read auto-recovery) because Delete(commitTs) hid Put(commitTs).
            assertEquals(0L, dao.size(conf, ryaG1),
                    "G1 must physically appear empty after recovery 1 crashed between CLEAR and INSERT");

            // Recovery 2 sees an empty graph, reads durable j:mints > commitTs, and re-inserts safely.
            assertEquals(1, dao.recoverTransactions(true));
            assertEquals(0, dao.pendingTransactions(false).size());

            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(Set.of("double-crash-v2"), selectStates(c),
                        "Committed row must survive double crash between CLEAR and INSERT on " + getStore().backend());
                assertTrue(c.getContextIDs().stream().toList().contains(G1));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for clock skew across endpoints on Accumulo and HBase: if an earlier writer
     * with a fast clock wrote a cell in {@code G1} at {@code now + 60s}, a subsequent transactional
     * {@code CLEAR GRAPH G1; INSERT ...} from a server with a normal clock deletes that cell at
     * {@code now + 60s} and must stamp the replacement strictly above the deleted timestamp.
     */
    @Test
    public void clearAndInsertWithClockSkewedExistingCellPreservesNewData() throws Exception {
        final StoreRdfConfiguration conf = txConf("graph");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final RyaIRI ryaG1 = RdfToRyaConversions.convertIRI(G1);
            final long futureTs = System.currentTimeMillis() + 60_000L;
            final RyaStatement skewed = new RyaStatement(
                    RdfToRyaConversions.convertIRI(ALICE),
                    RdfToRyaConversions.convertIRI(STATE),
                    RdfToRyaConversions.convertValue(VF.createLiteral("skew-safe")),
                    ryaG1, null, new byte[0], new byte[0], futureTs);
            dao.add(skewed);
            dao.flush();

            // Replace G1 with the exact same triple in a normal transaction (wall clock is 60s behind).
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.clear(G1);
                c.add(ALICE, STATE, VF.createLiteral("skew-safe"), G1);
                c.commit();
            }

            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(Set.of("skew-safe"), selectStates(c),
                        "Replacement row must not be hidden by Delete(futureTs) under clock skew on " + getStore().backend());
                assertTrue(c.getContextIDs().stream().toList().contains(G1));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * A server whose clock is ahead writes a triple, a commit deletes it, and a later commit of a
     * server on time adds it again: the delete must not hide it on Accumulo and HBase.
     */
    private void addAgainAfterDeleteFromFastClock(final IRI graph,
            final java.util.function.Consumer<SailRepositoryConnection> delete) {
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), txConf("graph"));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            dao.add(new RyaStatement(new RyaIRI(ALICE.stringValue()), new RyaIRI(STATE.stringValue()), new RyaType("again"),
                    graph == null ? null : new RyaIRI(graph.stringValue()), null, null, null,
                    System.currentTimeMillis() + 60_000L));
            dao.flush();
            // Twice: the second delete removes a cell stamped above the first one.
            for (int round = 0; round < 2; round++) {
                try (SailRepositoryConnection c = repo.getConnection()) {
                    c.begin();
                    delete.accept(c);
                    c.commit();
                    assertEquals(Set.of(), selectStates(c));
                    c.begin();
                    c.add(ALICE, STATE, VF.createLiteral("again"), graph);
                    c.commit();
                    assertEquals(Set.of("again"), selectStates(c), "round " + round + " on " + getStore().backend());
                    assertTrue(c.hasStatement(null, STATE, VF.createLiteral("again"), false, graph));
                    assertEquals(graph == null ? Set.of() : Set.of(graph),
                            new HashSet<>(c.getContextIDs().stream().toList()));
                }
            }
        } finally {
            repo.shutDown();
        }
    }

    @Test
    public void addAfterClearFromFastClockIsVisible() {
        addAgainAfterDeleteFromFastClock(G1, c -> c.clear(G1));
    }

    @Test
    public void addAfterClearAllFromFastClockIsVisible() {
        addAgainAfterDeleteFromFastClock(G1, c -> c.clear());
    }

    @Test
    public void addAfterRemoveFromFastClockIsVisible() {
        addAgainAfterDeleteFromFastClock(G1, c -> c.remove(ALICE, STATE, VF.createLiteral("again"), G1));
    }

    @Test
    public void addAfterRemoveFromFastClockIsVisibleInDefaultGraph() {
        addAgainAfterDeleteFromFastClock(null, c -> c.remove(ALICE, STATE, VF.createLiteral("again")));
    }

    /** Replaces both graphs with the same three subjects, all with this value. */
    private static void replaceJoined(final SailRepository repo, final String value) {
        try (SailRepositoryConnection c = repo.getConnection()) {
            c.begin();
            c.clear(G1);
            c.clear(G2);
            for (int i = 0; i < 3; i++) {
                c.add(VF.createIRI("urn:joined" + i), STATE, VF.createLiteral(value), G1);
                c.add(VF.createIRI("urn:joined" + i), STATE, VF.createLiteral(value), G2);
            }
            c.commit();
        }
    }

    private static void replaceBoth(final SailRepository repo, final String value) {
        try (SailRepositoryConnection c = repo.getConnection()) {
            c.begin();
            c.clear(G1);
            c.clear(G2);
            c.add(ALICE, STATE, VF.createLiteral(value), G1);
            c.add(BOB, STATE, VF.createLiteral(value), G2);
            c.commit();
        }
    }

    private static org.tripatha.store.spi.Store withoutSnapshots(final org.tripatha.store.spi.Store delegate) {
        return (org.tripatha.store.spi.Store) java.lang.reflect.Proxy.newProxyInstance(
                org.tripatha.store.spi.Store.class.getClassLoader(),
                new Class<?>[] { org.tripatha.store.spi.Store.class },
                (proxy, method, args) -> {
                    if ("supportsSnapshots".equals(method.getName()) && method.getParameterCount() == 0) {
                        return false;
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (final java.lang.reflect.InvocationTargetException e) {
                        throw e.getTargetException();
                    }
                });
    }

    private static boolean hasCause(final Throwable t, final Class<? extends Throwable> type) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (type.isInstance(cur)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Without snapshots, a consistent read waits only while a commit writes: a commit that holds its
     * locks but has not written its journal entry has changed nothing yet.
     */
    @Test
    public void consistentReadWaitsOnlyWhileCommitWrites() throws Exception {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        conf.setTxConsistentReadRetries(1);
        conf.setTxConsistentReadWaitMs(50L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail =
                RyaSailFactory.createSail(withoutSnapshots(getStore()), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            replaceStates(repo, "old");
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final java.util.concurrent.Semaphore reached = new java.util.concurrent.Semaphore(0);
            final java.util.concurrent.Semaphore go = new java.util.concurrent.Semaphore(0);
            final java.util.concurrent.CompletableFuture<Void> commit =
                    commitInSteps(dao, conf, "new", reached, go);
            final String inG1 = "SELECT ?v WHERE { GRAPH <" + G1 + "> { ?s <urn:state> ?v } }";
            final String inAny = "SELECT ?v WHERE { GRAPH ?g { ?s <urn:state> ?v } }";

            // The locks are held, nothing is written: both kinds of read answer.
            assertTrue(reached.tryAcquire(30, java.util.concurrent.TimeUnit.SECONDS));
            assertFalse(dao.txCoordinator().journal().hasPending("stepwise"));
            assertEquals(Set.of("old"), selectValues(repo, inG1));
            assertEquals(Set.of("old"), selectValues(repo, inAny));

            // The commit writes: neither does.
            go.release();
            assertTrue(reached.tryAcquire(30, java.util.concurrent.TimeUnit.SECONDS));
            for (final String query : List.of(inG1, inAny)) {
                final RuntimeException err = assertThrows(RuntimeException.class, () -> selectValues(repo, query));
                assertTrue(hasCause(err, org.tripatha.store.tx.TxReadBusyException.class), () -> "got: " + err);
            }

            go.release();
            commit.get(30, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(Set.of("new"), selectValues(repo, inG1));
            assertEquals(Set.of("new"), selectValues(repo, inAny));
        } finally {
            repo.shutDown();
        }
    }

    /** A read that began before a commit wrote anything, and ended after it was done, is repeated. */
    @Test
    public void consistentReadThatSpansWholeCommitIsRepeated() throws Exception {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail =
                RyaSailFactory.createSail(withoutSnapshots(getStore()), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            replaceStates(repo, "old");
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            for (final String scope : List.of(TxLockManager.graphScope(new RyaIRI(G1.stringValue()), ""),
                    TxLockManager.anyWriteScope(""))) {
                final java.util.concurrent.Semaphore reached = new java.util.concurrent.Semaphore(0);
                final java.util.concurrent.Semaphore go = new java.util.concurrent.Semaphore(0);
                final java.util.concurrent.CompletableFuture<Void> commit =
                        commitInSteps(dao, conf, "new", reached, go);
                assertTrue(reached.tryAcquire(30, java.util.concurrent.TimeUnit.SECONDS));
                final java.util.concurrent.atomic.AtomicInteger reads = new java.util.concurrent.atomic.AtomicInteger();
                dao.txCoordinator().executeConsistentRead(conf, Set.of(scope), null, b -> { }, () -> {
                    if (reads.incrementAndGet() == 1) {
                        go.release(2);
                        commit.join();
                    }
                    return null;
                });
                assertEquals(2, reads.get(), "the first read may have seen part of the commit: " + scope);
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Without snapshots, {@code CLEAR} of a graph is resolved to its statements before the commit
     * writes, and leaves the same data, graph list and counters, also when recovery repeats it.
     */
    @Test
    public void clearOfGraphIsResolvedToItsStatementsBeforeWriting() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail =
                RyaSailFactory.createSail(withoutSnapshots(getStore()), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("kept"), G1);
                c.add(ALICE, STATE, VF.createLiteral("gone"), G1);
                c.add(BOB, STATE, VF.createLiteral("removed first"), G1);
                c.add(BOB, STATE, VF.createLiteral("other graph"), G2);
                c.add(BOB, STATE, VF.createLiteral("no graph"));
                c.commit();
            }

            // One statement is removed twice, one is added again as it was.
            final TxBatch replace = captureBatch(dao, () -> {
                try (SailRepositoryConnection c = repo.getConnection()) {
                    c.begin();
                    c.remove(BOB, STATE, null, G1);
                    c.clear(G1);
                    c.add(ALICE, STATE, VF.createLiteral("kept"), G1);
                    c.commit();
                }
            });
            assertEquals(3, replace.entries().stream().filter(TxBatch.Delete.class::isInstance).count());
            assertTrue(replace.entries().stream().noneMatch(TxBatch.Clear.class::isInstance));
            final String all = "SELECT ?v WHERE { { ?s <urn:state> ?v } UNION { GRAPH ?g { ?s <urn:state> ?v } } }";
            assertEquals(Set.of("kept", "other graph", "no graph"), selectValues(repo, all));
            assertEquals(3L, predicateCount(dao, conf));

            // A crash after all writes: recovery repeats them and must not lose the new statement.
            final long now = System.currentTimeMillis();
            dao.txCoordinator().journal().writeCommittedAt(replace, now - 60_000L, now - 1_000L);
            assertEquals(1, dao.recoverTransactions(true));
            assertEquals(Set.of("kept", "other graph", "no graph"), selectValues(repo, all));
            try (SailRepositoryConnection c = repo.getConnection()) {
                assertTrue(c.hasStatement(ALICE, STATE, VF.createLiteral("kept"), false, G1));
                assertEquals(Set.of(G1, G2), new HashSet<>(c.getContextIDs().stream().toList()));

                c.begin();
                c.clear(G1);
                c.commit();
                assertEquals(Set.of(G2), new HashSet<>(c.getContextIDs().stream().toList()));
                assertEquals(2L, c.size());
            }

            // The default graph is left to the DAO.
            final TxBatch clearDefault = captureBatch(dao, () -> {
                try (SailRepositoryConnection c = repo.getConnection()) {
                    c.begin();
                    c.clear((Resource) null);
                    c.commit();
                }
            });
            assertTrue(clearDefault.entries().stream().allMatch(TxBatch.Clear.class::isInstance));
            assertEquals(Set.of("other graph"), selectValues(repo, all));
        } finally {
            repo.shutDown();
        }
    }

    /** However many graphs a commit clears, their statements are found by reading {@code spo} once. */
    @Test
    public void clearsOfSeveralGraphsReadTheTableOnce() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final java.util.concurrent.atomic.AtomicInteger reads = new java.util.concurrent.atomic.AtomicInteger();
        final String spo = conf.getTableLayoutStrategy().getSpo();
        final org.tripatha.store.spi.Store delegate = withoutSnapshots(getStore());
        final org.tripatha.store.spi.Store counting = (org.tripatha.store.spi.Store) java.lang.reflect.Proxy.newProxyInstance(
                org.tripatha.store.spi.Store.class.getClassLoader(),
                new Class<?>[] { org.tripatha.store.spi.Store.class },
                (proxy, method, args) -> {
                    if (args != null && args.length == 3 && spo.equals(args[0])
                            && (("scan".equals(method.getName()) && args[1] == org.tripatha.store.spi.KeyRange.all())
                                    || ("batchScan".equals(method.getName())
                                            && args[1] instanceof java.util.Collection<?> ranges
                                            && ranges.contains(org.tripatha.store.spi.KeyRange.all())))) {
                        reads.incrementAndGet();
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (final java.lang.reflect.InvocationTargetException e) {
                        throw e.getTargetException();
                    }
                });
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(counting, conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            replaceBoth(repo, "old");
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.add(ALICE, STATE, VF.createLiteral("no graph"));
            }
            reads.set(0);
            final TxBatch replace = captureBatch(dao, () -> replaceBoth(repo, "new"));
            assertEquals(1, reads.get());
            assertEquals(2, replace.entries().stream().filter(TxBatch.Delete.class::isInstance).count());
            assertTrue(replace.entries().stream().noneMatch(TxBatch.Clear.class::isInstance));
            assertEquals(Set.of("new", "no graph"), selectValues(repo,
                    "SELECT ?v WHERE { { ?s <urn:state> ?v } UNION { GRAPH ?g { ?s <urn:state> ?v } } }"));

            // The same graph twice, with an add between: it is deleted and counted once.
            final TxBatch twice = captureBatch(dao, () -> {
                try (SailRepositoryConnection c = repo.getConnection()) {
                    c.begin();
                    c.clear(G1);
                    c.add(BOB, STATE, VF.createLiteral("cancelled"), G1);
                    c.clear(G1, G2);
                    c.add(BOB, STATE, VF.createLiteral("last"), G2);
                    c.commit();
                }
            });
            assertEquals(2, twice.entries().stream().filter(TxBatch.Delete.class::isInstance).count());
            assertEquals(Set.of("last", "no graph"), selectValues(repo,
                    "SELECT ?v WHERE { { ?s <urn:state> ?v } UNION { GRAPH ?g { ?s <urn:state> ?v } } }"));
            assertEquals(2L, predicateCount(dao, conf));
        } finally {
            repo.shutDown();
        }
    }

    /** A graph with more statements than one journal entry should hold is still cleared as a whole. */
    @Test
    public void clearOfLargeGraphIsLeftToTheDao() throws Exception {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail =
                RyaSailFactory.createSail(withoutSnapshots(getStore()), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            dao.add(java.util.stream.IntStream.rangeClosed(0, 20_000).mapToObj(i -> new RyaStatement(
                    new RyaIRI("urn:s:" + i), new RyaIRI("urn:p"), new RyaType("" + i),
                    new RyaIRI(G1.stringValue()))).iterator());
            dao.add(new RyaStatement(new RyaIRI("urn:s:small"), new RyaIRI("urn:p"), new RyaType("small"),
                    new RyaIRI(G2.stringValue())));
            dao.flush();
            final TxBatch cleared = captureBatch(dao, () -> {
                try (SailRepositoryConnection c = repo.getConnection()) {
                    c.begin();
                    c.clear(G1);
                    c.clear(G2);
                    c.add(ALICE, STATE, VF.createLiteral("after"), G1);
                    c.commit();
                }
            });
            // The small graph cleared with it is resolved all the same.
            assertEquals(1, cleared.entries().stream().filter(TxBatch.Clear.class::isInstance).count());
            assertEquals(1, cleared.entries().stream().filter(TxBatch.Delete.class::isInstance).count());
            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(1L, c.size());
                assertTrue(c.hasStatement(ALICE, STATE, VF.createLiteral("after"), false, G1));
            }
        } finally {
            repo.shutDown();
        }
    }

    /** Commits {@code value} to G1, and waits for {@code go} before its journal entry and before its writes. */
    private static java.util.concurrent.CompletableFuture<Void> commitInSteps(final RyaStoreDAO dao,
            final StoreRdfConfiguration conf, final String value, final java.util.concurrent.Semaphore reached,
            final java.util.concurrent.Semaphore go) {
        final String g1 = TxLockManager.graphScope(new RyaIRI(G1.stringValue()), "");
        final Runnable step = () -> {
            reached.release();
            try {
                assertTrue(go.tryAcquire(30, java.util.concurrent.TimeUnit.SECONDS));
            } catch (final InterruptedException e) {
                throw new IllegalStateException(e);
            }
        };
        return java.util.concurrent.CompletableFuture.runAsync(() -> dao.txCoordinator().commit("stepwise", conf,
                Set.of(g1), Map.of(), Set.of(g1, TxLockManager.anyWriteScope("")), () -> {
                    step.run();
                    return new TxBatch("stepwise", "", List.of(
                            new TxBatch.Clear(List.of(new RyaIRI(G1.stringValue()))),
                            new TxBatch.Add(new RyaStatement(new RyaIRI(ALICE.stringValue()),
                                    new RyaIRI(STATE.stringValue()), new RyaType(value),
                                    new RyaIRI(G1.stringValue()), null, null, null,
                                    System.currentTimeMillis() + 1_000L))));
                }, batch -> {
                    step.run();
                    dao.applyTxBatch(batch, conf, true);
                }));
    }

    private static void replaceStates(final SailRepository repo, final String value) {
        try (SailRepositoryConnection c = repo.getConnection()) {
            c.begin();
            c.clear(G1);
            c.add(ALICE, STATE, VF.createLiteral(value), G1);
            c.commit();
        }
    }

    /** The batch that the commit in {@code work} wrote to its journal entry. */
    private static TxBatch captureBatch(final RyaStoreDAO dao, final Runnable work) {
        final java.util.concurrent.atomic.AtomicReference<TxBatch> batch =
                new java.util.concurrent.atomic.AtomicReference<>();
        dao.setBeforeTxFlushHookForTest(() ->
                batch.compareAndSet(null, dao.txCoordinator().journal()
                        .getPending(dao.pendingTransactions(false).get(0).txId()).batch()));
        try {
            work.run();
        } finally {
            dao.setBeforeTxFlushHookForTest(null);
        }
        return batch.get();
    }

    private static Set<String> selectValues(final SailRepository repo, final String sparql) {
        final Set<String> out = new HashSet<>();
        try (SailRepositoryConnection c = repo.getConnection();
             TupleQueryResult res = c.prepareTupleQuery(sparql).evaluate()) {
            while (res.hasNext()) {
                out.add(res.next().getValue("v").stringValue());
            }
        }
        return out;
    }

    private long predicateCount(final RyaStoreDAO dao, final StoreRdfConfiguration conf) {
        dao.flush();
        final RyaStoreEvalStatsDAO stats = new RyaStoreEvalStatsDAO(getStore(), conf);
        stats.init();
        return (long) stats.getCardinality(conf,
                org.tripatha.api.persist.RdfEvalStatsDAO.CARDINALITY_OF.PREDICATE, List.of(STATE));
    }

    /** Statements enough for an entry that is stored as a head and a body (above 16 KiB). */
    private static final int LARGE = 400;

    private static void addLarge(final SailRepositoryConnection c, final String value) {
        for (int i = 0; i < LARGE; i++) {
            c.add(VF.createIRI("urn:large:subject:" + i), STATE, VF.createLiteral(value + " " + i), G1);
        }
    }

    /**
     * A large commit's entry holds only its head where the entries of running commits are read: the
     * operations are in a row of their own, read for a replay only, and both are gone afterwards.
     */
    @Test
    public void largeCommitJournalsItsOperationsApartFromItsScopes() {
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), txConf("graph"));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            final java.util.concurrent.atomic.AtomicReference<String> seen = new java.util.concurrent.atomic.AtomicReference<>();
            dao.setBeforeTxFlushHookForTest(() -> {
                dao.setBeforeTxFlushHookForTest(null);
                final var pending = dao.pendingTransactions(false);
                final var journal = dao.txCoordinator().journal();
                final var whole = pending.size() == 1 ? journal.getPending(pending.get(0).txId()) : null;
                seen.set(pending.size() + " pending"
                        + (whole == null ? "" : ", head only " + pending.get(0).headOnly()
                                + ", operations " + pending.get(0).operations()
                                + ", read with the scopes " + pending.get(0).batch().entries().size()
                                + ", scopes " + !pending.get(0).batch().effectiveLockScopes().isEmpty()
                                + ", read whole " + whole.batch().entries().size() + " head only " + whole.headOnly()
                                + ", bodies " + journal.bodyIds().equals(List.of(pending.get(0).txId()))));
            });
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                addLarge(c, "v1");
                c.commit();
            } finally {
                dao.setBeforeTxFlushHookForTest(null);
            }
            assertEquals("1 pending, head only true, operations " + LARGE + ", read with the scopes 0, scopes true"
                    + ", read whole " + LARGE + " head only false, bodies true", seen.get());
            assertTrue(dao.pendingTransactions(false).isEmpty());
            assertEquals(List.of(), dao.txCoordinator().journal().bodyIds(), "a completed commit leaves no body");
            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(LARGE, c.size(G1));
            }

            if (Integer.getInteger("tripatha.test.txJournalInline") != null) {
                return; // this run stores every entry in two parts
            }
            // A small one is stored in one piece, as before.
            dao.setBeforeTxFlushHookForTest(() -> {
                dao.setBeforeTxFlushHookForTest(null);
                final var pending = dao.pendingTransactions(false);
                seen.set(pending.size() + " pending, head only " + pending.get(0).headOnly() + ", bodies "
                        + dao.txCoordinator().journal().bodyIds().size());
            });
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("small"), G2);
                c.commit();
            } finally {
                dao.setBeforeTxFlushHookForTest(null);
            }
            assertEquals("1 pending, head only false, bodies 0", seen.get());
        } finally {
            repo.shutDown();
        }
    }

    /** A large commit that crashed while applying is replayed whole, from its body, by another reader. */
    @Test
    public void crashedLargeCommitIsReplayedFromItsBody() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxLockLeaseMs(1_000L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.add(ALICE, STATE, VF.createLiteral("before"), G1);
                c.commit();
            }
            dao.setBeforeTxFlushHookForTest(() -> {
                dao.setBeforeTxFlushHookForTest(null);
                throw new RuntimeException("simulated crash while applying a large commit");
            });
            try (SailRepositoryConnection c = repo.getConnection()) {
                c.begin();
                c.clear(G1);
                addLarge(c, "v2");
                assertThrows(RepositoryException.class, c::commit);
            } finally {
                dao.setBeforeTxFlushHookForTest(null);
            }
            final var pending = dao.pendingTransactions(false);
            assertEquals(1, pending.size());
            assertTrue(pending.get(0).headOnly());
            assertEquals(List.of(pending.get(0).txId()), dao.txCoordinator().journal().bodyIds());

            final long deadline = System.currentTimeMillis() + 60_000L;
            int recovered = 0;
            while (recovered == 0 && System.currentTimeMillis() < deadline) {
                recovered = dao.recoverTransactions(true);
                if (recovered == 0) {
                    try {
                        Thread.sleep(200L);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
            }
            assertEquals(1, recovered);
            assertTrue(dao.pendingTransactions(false).isEmpty());
            assertEquals(List.of(), dao.txCoordinator().journal().bodyIds(), "a replayed entry leaves no body");
            try (SailRepositoryConnection c = repo.getConnection()) {
                assertEquals(LARGE, c.size(G1));
                assertFalse(c.hasStatement(ALICE, STATE, null, false, G1));
                assertTrue(c.hasStatement(VF.createIRI("urn:large:subject:7"), STATE, VF.createLiteral("v2 7"), false, G1));
            }
        } finally {
            repo.shutDown();
        }
    }

    /**
     * A body that no entry refers to (its commit crashed before writing its head, or after clearing
     * it) is deleted once it is old; a young one may be about to get its head, and one with an
     * entry is needed for the replay, however old.
     */
    @Test
    public void bodiesWithoutAnEntryAreDeletedOnceOld() {
        final StoreRdfConfiguration conf = txConf("graph");
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            dao.txCoordinator().ensureTable();
            final var journal = dao.txCoordinator().journal();
            final long now = System.currentTimeMillis();
            final String txLog = conf.getTableLayoutStrategy().getTxLog();
            final byte[] family = "j".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            try (var writer = getStore().newWriter(org.tripatha.store.spi.WriterOptions.DEFAULT)) {
                for (final var body : Map.of("old-orphan", now - 2 * org.tripatha.store.tx.TxJournal.ORPHAN_BODY_AGE_MS,
                        "young-orphan", now - 1_000L).entrySet()) {
                    writer.table(txLog).write(new org.tripatha.store.spi.RowMutation(
                            ("txb:" + body.getKey()).getBytes(java.nio.charset.StandardCharsets.UTF_8))
                            .put(family, "created".getBytes(java.nio.charset.StandardCharsets.UTF_8), new byte[0],
                                    java.nio.ByteBuffer.allocate(Long.BYTES).putLong(body.getValue()).array())
                            .put(family, "entry".getBytes(java.nio.charset.StandardCharsets.UTF_8), new byte[0],
                                    new byte[] {2}));
                }
                writer.flush();
            }
            // An entry with its body, pending since before the age limit (seen from two hours ahead).
            final RyaIRI ryaG1 = RdfToRyaConversions.convertIRI(G1);
            final String scopeG1 = TxLockManager.graphScope(ryaG1, "");
            final String scopeAny = TxLockManager.anyWriteScope("");
            final RyaStatement add = new RyaStatement(RdfToRyaConversions.convertIRI(ALICE),
                    RdfToRyaConversions.convertIRI(STATE), new RyaType("kept"), ryaG1, null, null, null, now);
            journal.setInlineBytesForTest(0);
            journal.writeCommittedAt(new TxBatch("pending-large", "", List.of(new TxBatch.Add(add)), List.of(scopeG1),
                    List.of(scopeG1, scopeAny), Map.of()), now, now + 600_000L);
            assertEquals(Set.of("old-orphan", "young-orphan", "pending-large"), new HashSet<>(journal.bodyIds()));

            assertEquals(1, journal.deleteOrphanBodies(now, true));
            assertEquals(Set.of("young-orphan", "pending-large"), new HashSet<>(journal.bodyIds()));

            final long later = now + 2 * org.tripatha.store.tx.TxJournal.ORPHAN_BODY_AGE_MS;
            assertEquals(1, journal.deleteOrphanBodies(later, true));
            assertEquals(List.of("pending-large"), journal.bodyIds());
            assertEquals(1, journal.getPending("pending-large").batch().entries().size());

            journal.markComplete("pending-large");
            assertEquals(List.of(), journal.bodyIds());
            assertTrue(dao.pendingTransactions(false).isEmpty());
        } finally {
            repo.shutDown();
        }
    }

    /** A large entry that can never be replayed is quarantined whole: its operations too, and no body is left. */
    @Test
    public void quarantinedLargeEntryKeepsItsOperations() {
        final StoreRdfConfiguration conf = txConf("graph");
        conf.setTxRecoveryIntervalMs(0L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            final RyaStoreDAO dao = (RyaStoreDAO) sail.getRyaDAO();
            dao.txCoordinator().ensureTable();
            final var journal = dao.txCoordinator().journal();
            final long now = System.currentTimeMillis();
            final RyaIRI bad = new RyaIRI("urn:bad\u0000g");
            final String scope = TxLockManager.graphScope(bad, "");
            final TxBatch batch = new TxBatch("poison-pill-large", "", List.of(new TxBatch.Add(new RyaStatement(
                    new RyaIRI("urn:a"), new RyaIRI("urn:p"), new RyaType("x"), bad, null, null, null, now - 5_000L))),
                    List.of(scope), List.of(scope, TxLockManager.anyWriteScope("")), Map.of());
            journal.setInlineBytesForTest(0);
            journal.writeCommittedAt(batch, now - 35_000L, now - 2_000L);
            assertTrue(dao.pendingTransactions(false).get(0).headOnly());

            assertEquals(0, dao.recoverTransactions(true));
            assertTrue(dao.pendingTransactions(false).isEmpty());
            assertEquals(List.of(), journal.bodyIds());
            // The entry as one stored in one piece: 17 bytes of status and times, then the whole batch.
            final byte[] preserved = journal.readQuarantinedEntry("poison-pill-large");
            final TxBatch kept = org.tripatha.store.tx.TxSerializer.deserialize(
                    java.util.Arrays.copyOfRange(preserved, 17, preserved.length));
            assertEquals("poison-pill-large", kept.txId());
            assertEquals(1, kept.entries().size());
        } finally {
            repo.shutDown();
        }
    }

    /**
     * Regression test for multi-statement SPARQL 1.2 updates inside an active transaction:
     * {@code INSERT DATA} stages writes into {@link TransactionBuffer}, so the subsequent
     * {@code INSERT ... WHERE} evaluates over {@link TransactionBuffer.BufferedTripleSource}.
     * That source must implement {@code NativeTripleTermSource} so non-constant {@code TripleRef}
     * patterns ({@code <<( ?s ?p ?o )>>}) are evaluated by {@code TripleRefStep} rather than
     * falling back to RDF4J's {@code EncodedTripleTermQueryEvaluationStep}.
     */
    @Test
    public void multiStatementUpdateWithTripleTermInSameTransaction() {
        final StoreRdfConfiguration conf = txConf("graph");
        final SailRepository repo = new SailRepository(RyaSailFactory.createSail(getStore(), conf));
        repo.init();
        try (SailRepositoryConnection conn = repo.getConnection()) {
            final String update = """
                    INSERT DATA {
                      GRAPH <urn:2:g> {
                        <urn:2:a> <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( <urn:2:s> <urn:2:p> <urn:2:o> )>> .
                        <urn:2:b> <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( <urn:2:s> <urn:2:p> <urn:2:other> )>> .
                      }
                    } ;
                    INSERT { GRAPH <urn:2:h> { ?s ?p ?o } } WHERE {
                      VALUES (?s ?p ?o) { (<urn:2:s> <urn:2:p> <urn:2:o>) (<urn:2:s> <urn:2:p> <urn:2:other>) }
                      GRAPH <urn:2:g> { ?a <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( ?s ?p ?o )>> }
                    }
                    """;
            conn.begin();
            conn.prepareUpdate(org.eclipse.rdf4j.query.QueryLanguage.SPARQL, update).execute();
            conn.commit();

            final IRI gH = VF.createIRI("urn:2:h");
            final IRI s = VF.createIRI("urn:2:s");
            final IRI p = VF.createIRI("urn:2:p");
            assertTrue(conn.hasStatement(s, p, VF.createIRI("urn:2:o"), false, gH));
            assertTrue(conn.hasStatement(s, p, VF.createIRI("urn:2:other"), false, gH));

            // Also verify uncommitted deletion of a triple term is invisible within the same transaction.
            conn.begin();
            conn.prepareUpdate(org.eclipse.rdf4j.query.QueryLanguage.SPARQL, """
                    DELETE DATA {
                      GRAPH <urn:2:g> {
                        <urn:2:b> <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( <urn:2:s> <urn:2:p> <urn:2:other> )>> .
                      }
                    }
                    """).execute();
            final List<String> remaining = new java.util.ArrayList<>();
            try (var res = conn.prepareTupleQuery("""
                    SELECT ?o WHERE {
                      GRAPH <urn:2:g> { ?a <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( <urn:2:s> <urn:2:p> ?o )>> }
                    }
                    """).evaluate()) {
                while (res.hasNext()) {
                    remaining.add(res.next().getValue("o").stringValue());
                }
            }
            assertEquals(List.of("urn:2:o"), remaining);
            conn.rollback();
        } finally {
            repo.shutDown();
        }
    }
}
