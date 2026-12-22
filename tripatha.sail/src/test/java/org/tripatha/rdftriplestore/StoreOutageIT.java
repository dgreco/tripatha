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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.sail.SailConflictException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.tripatha.RyaSailITBase;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.spi.WriterOptions;
import org.tripatha.test.accumulo.MiniAccumuloSingleton;
import org.tripatha.test.hbase.MiniHBaseSingleton;

/**
 * A server whose cluster could not take its writes for a while writes again once it can: without a
 * restart, and without blaming the next client for the failure.
 */
public class StoreOutageIT extends RyaSailITBase {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final IRI P = VF.createIRI("urn:p");

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void writesGoOnAfterAnOutage(final boolean transactions) throws Exception {
        assumeFalse("rocksdb".equals(getStore().backend()), "A cluster's outage");
        final StoreRdfConfiguration conf = newConf();
        conf.setTxEnabled(transactions);
        conf.setTxLockLeaseMs(2_000L);
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(getStore(), conf);
        // Give up soon: by default, a write is tried for a minute.
        final WriterOptions defaults = WriterOptions.DEFAULT;
        ((RyaStoreDAO) sail.getRyaDAO()).setWriterOptions(new WriterOptions(defaults.maxMemoryBytes(),
                defaults.maxLatencyMs(), 5_000L, defaults.threads(), defaults.durability()));
        final SailRepository repo = new SailRepository(sail);
        repo.init();
        try {
            add(repo, "before");
            final String po = conf.getTablePrefix() + "po";
            setOnline(po, false);
            assertThrows(RuntimeException.class, () -> add(repo, "during"));
            setOnline(po, true);

            // Let the lease of the interrupted commit pass: the next one finishes it first.
            Thread.sleep(3_000L);
            try {
                add(repo, "after");
            } catch (final RepositoryException e) {
                // Finishing it changed the version this one had read: a conflict, to be retried. Nothing else.
                assertInstanceOf(SailConflictException.class, e.getCause(), () -> "got: " + e);
                add(repo, "after");
            }
            try (SailRepositoryConnection c = repo.getConnection()) {
                assertTrue(c.hasStatement(VF.createIRI("urn:before"), P, null, false));
                assertTrue(c.hasStatement(VF.createIRI("urn:after"), P, null, false));
                assertTrue(c.hasStatement(null, P, VF.createLiteral("after"), false));
                if (transactions) {
                    assertTrue(c.hasStatement(null, P, VF.createLiteral("during"), false),
                            "a journaled commit is finished");
                    assertEquals(3L, c.size());
                }
            }
        } finally {
            repo.shutDown();
        }
    }

    private void setOnline(final String table, final boolean online) throws Exception {
        if ("accumulo".equals(getStore().backend())) {
            try (AccumuloClient client = Accumulo.newClient().from(MiniAccumuloSingleton.getClientProperties()).build()) {
                if (online) {
                    client.tableOperations().online(table, true);
                } else {
                    client.tableOperations().offline(table, true);
                }
            }
            return;
        }
        try (Admin admin = MiniHBaseSingleton.adminConnection().getAdmin()) {
            if (online) {
                admin.enableTable(TableName.valueOf(table));
            } else {
                admin.disableTable(TableName.valueOf(table));
            }
        }
    }

    private static void add(final SailRepository repo, final String name) {
        try (SailRepositoryConnection c = repo.getConnection()) {
            c.begin();
            c.add(VF.createIRI("urn:" + name), P, VF.createLiteral(name));
            c.commit();
        }
    }
}
