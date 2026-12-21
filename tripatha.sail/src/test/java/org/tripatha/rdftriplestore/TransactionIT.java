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
import org.tripatha.store.RyaStoreDAO;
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
                ((RdfCloudTripleStoreConnection<?>) cA.getSailConnection()).getConf().setCv("TENANT_A");
                ((RdfCloudTripleStoreConnection<?>) cB.getSailConnection()).getConf().setCv("TENANT_B");

                cA.begin();
                cB.begin();
                cA.add(ALICE, STATE, VF.createLiteral("a-secret"), G1);
                cB.add(BOB, STATE, VF.createLiteral("b-secret"), G1);

                // Disjoint visibility scopes on the same graph G1 must not conflict.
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

    private static Set<String> selectStates(final SailRepositoryConnection conn) {
        final Set<String> values = new HashSet<>();
        try (TupleQueryResult res = conn.prepareTupleQuery("SELECT ?v WHERE { ?s <urn:state> ?v }").evaluate()) {
            while (res.hasNext()) {
                values.add(res.next().getValue("v").stringValue());
            }
        }
        return values;
    }

    private static boolean hasCause(final Throwable t, final Class<? extends Throwable> type) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (type.isInstance(cur)) {
                return true;
            }
        }
        return false;
    }
}
