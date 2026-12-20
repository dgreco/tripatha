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

import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection;
import org.tripatha.rdftriplestore.RyaSailFactory;
import org.tripatha.rocksdb.RocksStore;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Minimal Java 25 embedded Tripatha example on RocksDB:
 * <ul>
 *   <li>Opens a local RocksDB store with entity, full-text, and GeoSPARQL indexes enabled.</li>
 *   <li>Writes RDF 1.2 annotated statements with cell-level visibility labels ({@code PUBLIC} and {@code SECRET}).</li>
 *   <li>Queries the same store as two different callers (different per-connection authorizations).</li>
 * </ul>
 *
 * <p>Run with JDK 25:
 * <pre>
 *   mvn compile exec:java -Dexec.mainClass=org.example.EmbeddedRocksDBExample \
 *     -Dexec.args="--enable-native-access=ALL-UNNAMED"
 * </pre>
 */
public final class EmbeddedRocksDBExample {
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

        try (RocksStore store = RocksStore.open(dbDir)) {
            final SailRepository repo = RyaSailFactory.createRepository(store, conf);
            repo.init();
            try {
                // 1. Insert PUBLIC RDF 1.2 annotated statement + GeoSPARQL geometry
                try (SailRepositoryConnection conn = repo.getConnection()) {
                    ((RdfCloudTripleStoreConnection) conn.getSailConnection()).getConf().setCv("PUBLIC");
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
                }

                // 2. Insert a SECRET statement on the same subject
                try (SailRepositoryConnection conn = repo.getConnection()) {
                    ((RdfCloudTripleStoreConnection) conn.getSailConnection()).getConf().setCv("SECRET");
                    conn.prepareUpdate(QueryLanguage.SPARQL, """
                            INSERT DATA {
                              <urn:site:colosseum> <urn:ex:internalNote> "Structural sensor calibration due Q4" .
                            }
                            """).execute();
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
            } finally {
                repo.shutDown();
            }
        }
    }

    private static void runQuery(final SailRepository repo, final String auths, final String sparql) {
        System.out.println("\n--- Query as auths=[" + auths + "] ---");
        try (SailRepositoryConnection conn = repo.getConnection()) {
            ((RdfCloudTripleStoreConnection) conn.getSailConnection()).getConf().setAuths(auths);
            try (TupleQueryResult res = conn.prepareTupleQuery(QueryLanguage.SPARQL, sparql).evaluate()) {
                while (res.hasNext()) {
                    final BindingSet bs = res.next();
                    System.out.println("  " + bs);
                }
            }
        }
    }
}
