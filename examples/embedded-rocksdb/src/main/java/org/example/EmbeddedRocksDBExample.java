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
package org.example;

import java.nio.file.Files;
import java.nio.file.Path;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.sail.SailConflictException;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection;
import org.tripatha.rdftriplestore.RyaSailFactory;
import org.tripatha.rocksdb.RocksStore;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Minimal Java 25 embedded Tripatha example on RocksDB (v1.2+):
 * <ul>
 *   <li>Opens a local RocksDB store with entity, full-text, GeoSPARQL indexes, and ACID
 *       transactions ({@code tx.enabled=true}, {@code tx.journal=true}, {@code tx.locking=graph}).</li>
 *   <li>Writes RDF 1.2 annotated statements with cell-level visibility labels ({@code PUBLIC} and {@code SECRET}).</li>
 *   <li>Demonstrates Level 1 buffered {@code rollback()} &amp; read-your-own-writes, Level 3
 *       Optimistic Concurrency Control ({@link SailConflictException}), and Level 4a native
 *       RocksDB {@code Snapshot} isolation.</li>
 *   <li>Queries the same store as two different callers (different per-connection authorizations).</li>
 * </ul>
 *
 * <p>Run with JDK 25:
 * <pre>
 *   MAVEN_OPTS="--enable-native-access=ALL-UNNAMED" \
 *     mvn -f examples/embedded-rocksdb/pom.xml compile exec:java \
 *     -Dexec.mainClass=org.example.EmbeddedRocksDBExample
 * </pre>
 */
public final class EmbeddedRocksDBExample {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    public static void main(final String[] args) throws Exception {
        final Path dbDir = Files.createTempDirectory("tripatha-embedded-");
        System.out.println("Opening embedded RocksDB store at " + dbDir);

        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix("demo_");
        conf.setEntityIndex(true);
        conf.setTextIndex(true);
        conf.setGeoIndex(true);
        conf.setMaintainStats(true);
        conf.setUseStats(true);
        // Enable Levels 1–3 + Level 4a native RocksDB Snapshot Isolation.
        conf.setTxEnabled(true);
        conf.setTxJournal(true);
        conf.setTxLocking("graph");

        try (RocksStore store = RocksStore.open(dbDir)) {
            final SailRepository repo = RyaSailFactory.createRepository(store, conf);
            repo.init();
            try {
                // 1. Insert PUBLIC RDF 1.2 annotated statement + GeoSPARQL geometry inside a transaction
                try (SailRepositoryConnection conn = repo.getConnection()) {
                    ((RdfCloudTripleStoreConnection<?>) conn.getSailConnection()).getConf().setCv("PUBLIC");
                    conn.begin();
                    conn.prepareUpdate(QueryLanguage.SPARQL, """
                            PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
                            PREFIX geo:  <http://www.opengis.net/ont/geosparql#>
                            INSERT DATA {
                              <urn:site:colosseum> rdfs:label "Colosseum, Flavian Amphitheatre"@en ;
                                <urn:ex:builtBy> <urn:person:vespasian> {| <urn:ex:certainty> 0.95 |} ;
                                geo:hasGeometry <urn:geom:colosseum> .
                              <urn:geom:colosseum> geo:asWKT "POINT(12.4922 41.8902)"^^geo:wktLiteral .
                            }
                            """).execute();
                    conn.commit();
                }

                // 2. Insert a SECRET statement on the same subject
                try (SailRepositoryConnection conn = repo.getConnection()) {
                    ((RdfCloudTripleStoreConnection<?>) conn.getSailConnection()).getConf().setCv("SECRET");
                    conn.begin();
                    conn.prepareUpdate(QueryLanguage.SPARQL, """
                            INSERT DATA {
                              <urn:site:colosseum> <urn:ex:internalNote> "Structural sensor calibration due Q4" .
                            }
                            """).execute();
                    conn.commit();
                }

                // 3. Query with PUBLIC auths only (sees RDF 1.2 annotation + full-text + geo, NOT the secret note)
                runQuery(repo, "PUBLIC", """
                        PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
                        PREFIX text: <urn:tripatha:text#>
                        SELECT ?s ?builder ?certainty ?note WHERE {
                          ?s rdfs:label ?l ;
                             <urn:ex:builtBy> ?builder {| <urn:ex:certainty> ?certainty |} .
                          FILTER(text:matches(?l, "flavian"))
                          OPTIONAL { ?s <urn:ex:internalNote> ?note }
                        }
                        """);

                // 4. Query with PUBLIC,SECRET auths (sees the secret note too)
                runQuery(repo, "PUBLIC,SECRET", """
                        SELECT ?s ?note WHERE {
                          ?s <urn:ex:internalNote> ?note .
                        }
                        """);

                // 5. Level 1: buffered rollback + read-your-own-writes
                final IRI ledger = VF.createIRI("urn:graph:ledger");
                final IRI account = VF.createIRI("urn:account:42");
                final IRI balance = VF.createIRI("urn:ex:balance");
                try (SailRepositoryConnection conn = repo.getConnection()) {
                    ((RdfCloudTripleStoreConnection<?>) conn.getSailConnection()).getConf().setCv("PUBLIC");
                    ((RdfCloudTripleStoreConnection<?>) conn.getSailConnection()).getConf().setAuths("PUBLIC");
                    conn.begin();
                    conn.add(account, balance, VF.createLiteral(100), ledger);
                    conn.commit();

                    conn.begin();
                    conn.remove(account, balance, VF.createLiteral(100), ledger);
                    conn.add(account, balance, VF.createLiteral(999), ledger);
                    System.out.println("\n--- Level 1 (RYW before rollback): balance=999 visible? "
                            + conn.hasStatement(account, balance, VF.createLiteral(999), false, ledger));
                    conn.rollback();
                    System.out.println("--- Level 1 (after rollback): balance=100 restored? "
                            + conn.hasStatement(account, balance, VF.createLiteral(100), false, ledger));
                }

                // 6. Level 4a (Snapshot Isolation) + Level 3 (Optimistic Concurrency Control)
                try (SailRepositoryConnection reader = repo.getConnection();
                     SailRepositoryConnection writer = repo.getConnection()) {
                    ((RdfCloudTripleStoreConnection<?>) reader.getSailConnection()).getConf().setCv("PUBLIC");
                    ((RdfCloudTripleStoreConnection<?>) reader.getSailConnection()).getConf().setAuths("PUBLIC");
                    ((RdfCloudTripleStoreConnection<?>) writer.getSailConnection()).getConf().setCv("PUBLIC");
                    ((RdfCloudTripleStoreConnection<?>) writer.getSailConnection()).getConf().setAuths("PUBLIC");

                    reader.begin(); // pins native RocksDB Snapshot at balance=100
                    writer.begin();
                    writer.remove(account, balance, VF.createLiteral(100), ledger);
                    writer.add(account, balance, VF.createLiteral(250), ledger);
                    writer.commit();

                    // Reader's open transaction still sees 100 (Snapshot Isolation), not 250!
                    System.out.println("--- Level 4a (RocksDB Snapshot Isolation): reader still sees 100? "
                            + reader.hasStatement(account, balance, VF.createLiteral(100), false, ledger)
                            + ", sees 250? "
                            + reader.hasStatement(account, balance, VF.createLiteral(250), false, ledger));

                    // If reader also tries to modify the same graph, Level 3 OCC prevents the lost update.
                    reader.add(account, balance, VF.createLiteral(300), ledger);
                    try {
                        reader.commit();
                        throw new AssertionError("Expected SailConflictException");
                    } catch (final RepositoryException conflict) {
                        final boolean isOcc = conflict.getCause() instanceof SailConflictException;
                        System.out.println("--- Level 3 (OCC conflict prevented): SailConflictException=" + isOcc
                                + " (" + conflict.getCause().getMessage() + ")");
                        reader.rollback();
                    }
                }
            } finally {
                repo.shutDown();
            }
        }
    }

    private static void runQuery(final SailRepository repo, final String auths, final String sparql) {
        System.out.println("\n--- Query as auths=[" + auths + "] ---");
        try (SailRepositoryConnection conn = repo.getConnection()) {
            ((RdfCloudTripleStoreConnection<?>) conn.getSailConnection()).getConf().setAuths(auths);
            try (TupleQueryResult res = conn.prepareTupleQuery(QueryLanguage.SPARQL, sparql).evaluate()) {
                while (res.hasNext()) {
                    final BindingSet bs = res.next();
                    System.out.println("  " + bs);
                }
            }
        }
    }
}
