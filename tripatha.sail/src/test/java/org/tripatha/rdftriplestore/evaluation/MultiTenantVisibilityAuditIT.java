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
package org.tripatha.rdftriplestore.evaluation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.junit.jupiter.api.Test;
import org.tripatha.RyaSailITBase;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.domain.StatementMetadata;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Multi-tenant cell-visibility zero-leak audit exercising {@code O58}/{@code O58b}, {@code O59}
 * two-stage prefetch, {@code O60} streaming PO group-count, {@code O61} batched BFS paths, and
 * {@code O62} raw-byte {@link AdaptivePredicateCache} under concurrent disjoint and boolean
 * ({@code A&amp;SECRET}, {@code A|B}) authorizations.
 */
class MultiTenantVisibilityAuditIT extends RyaSailITBase {

    private static byte[] vis(final String expr) {
        return expr.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void concurrentMultiTenantQueriesNeverLeakAcrossO58ThroughO62() throws Exception {
        grantAuthorizations("TENANT_A", "TENANT_B", "SECRET");
        final StoreRdfConfiguration loadConf = newConf();
        loadConf.setEntityIndex(true);
        final RyaStoreDAO dao = newDao(loadConf);

        final RyaIRI rdfType = new RyaIRI("http://www.w3.org/1999/02/22-rdf-syntax-ns#type");
        final RyaIRI subClassOf = new RyaIRI("http://www.w3.org/2000/01/rdf-schema#subClassOf");
        final RyaIRI tag = new RyaIRI("urn:audit:tag");
        final RyaIRI flag = new RyaIRI("urn:audit:flag");
        final RyaIRI payload = new RyaIRI("urn:audit:payload");
        final RyaIRI likes = new RyaIRI("urn:audit:likes");

        // Shared hierarchy + tenant-specific subclasses for O61 batched BFS
        dao.add(new RyaStatement(new RyaIRI("urn:audit:ClassA"), subClassOf, new RyaIRI("urn:audit:Root"),
                null, null, new StatementMetadata(), vis("TENANT_A")));
        dao.add(new RyaStatement(new RyaIRI("urn:audit:SubA"), subClassOf, new RyaIRI("urn:audit:ClassA"),
                null, null, new StatementMetadata(), vis("TENANT_A")));
        dao.add(new RyaStatement(new RyaIRI("urn:audit:ClassB"), subClassOf, new RyaIRI("urn:audit:Root"),
                null, null, new StatementMetadata(), vis("TENANT_B")));
        dao.add(new RyaStatement(new RyaIRI("urn:audit:SubB"), subClassOf, new RyaIRI("urn:audit:ClassB"),
                null, null, new StatementMetadata(), vis("TENANT_B")));
        dao.add(new RyaStatement(new RyaIRI("urn:audit:SecretClass"), subClassOf, new RyaIRI("urn:audit:ClassA"),
                null, null, new StatementMetadata(), vis("TENANT_A&SECRET")));
        dao.add(new RyaStatement(new RyaIRI("urn:audit:SharedClass"), subClassOf, new RyaIRI("urn:audit:Root"),
                null, null, new StatementMetadata(), vis("TENANT_A|TENANT_B")));

        // 40 entities per tenant + 10 shared + 10 secret (triggers O59 staging + O60 group-count + O62 semi-join)
        for (int i = 0; i < 40; i++) {
            addEntity(dao, "urn:audit:a" + i, "urn:audit:ClassA", "A_" + i, i < 10, vis("TENANT_A"),
                    rdfType, tag, flag, payload, likes);
            addEntity(dao, "urn:audit:b" + i, "urn:audit:ClassB", "B_" + i, i < 10, vis("TENANT_B"),
                    rdfType, tag, flag, payload, likes);
        }
        for (int i = 0; i < 10; i++) {
            addEntity(dao, "urn:audit:sh" + i, "urn:audit:SharedClass", "SH_" + i, true, vis("TENANT_A|TENANT_B"),
                    rdfType, tag, flag, payload, likes);
            addEntity(dao, "urn:audit:sec" + i, "urn:audit:SecretClass", "SEC_" + i, true, vis("TENANT_A&SECRET"),
                    rdfType, tag, flag, payload, likes);
        }
        dao.destroy();

        final StoreRdfConfiguration queryConf = newConf();
        queryConf.setEntityIndex(true);
        final SailRepository repo = new SailRepository(newStore(queryConf, false));
        repo.init();
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            final List<Callable<Void>> tasks = new ArrayList<>();
            for (int r = 0; r < 4; r++) {
                tasks.add(() -> {
                    verifyTenant(repo, "TENANT_A", Set.of("urn:audit:ClassA", "urn:audit:SubA", "urn:audit:SharedClass"),
                            Map.of("urn:audit:ClassA", 40L, "urn:audit:SharedClass", 10L), 20, "B_", "SEC_");
                    return null;
                });
                tasks.add(() -> {
                    verifyTenant(repo, "TENANT_B", Set.of("urn:audit:ClassB", "urn:audit:SubB", "urn:audit:SharedClass"),
                            Map.of("urn:audit:ClassB", 40L, "urn:audit:SharedClass", 10L), 20, "A_", "SEC_");
                    return null;
                });
                tasks.add(() -> {
                    verifyTenant(repo, "TENANT_A,SECRET",
                            Set.of("urn:audit:ClassA", "urn:audit:SubA", "urn:audit:SecretClass", "urn:audit:SharedClass"),
                            Map.of("urn:audit:ClassA", 40L, "urn:audit:SharedClass", 10L, "urn:audit:SecretClass", 10L),
                            30, "B_", "NO_SUCH_TOKEN");
                    return null;
                });
                tasks.add(() -> {
                    verifyTenant(repo, "", Set.of(), Map.of(), 0, "A_", "B_");
                    return null;
                });
            }
            for (final Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            repo.shutDown();
        }
    }

    private static void addEntity(final RyaStoreDAO dao, final String iri, final String cls, final String val,
            final boolean flagged, final byte[] v, final RyaIRI rdfType, final RyaIRI tag, final RyaIRI flag,
            final RyaIRI payload, final RyaIRI likes) {
        final RyaIRI s = new RyaIRI(iri);
        dao.add(new RyaStatement(s, rdfType, new RyaIRI(cls), null, null, new StatementMetadata(), v));
        dao.add(new RyaStatement(s, tag, new RyaIRI("urn:audit:all"), null, null, new StatementMetadata(), v));
        dao.add(new RyaStatement(s, payload, new RyaType(val), null, null, new StatementMetadata(), v));
        if (flagged) {
            dao.add(new RyaStatement(s, flag, new RyaIRI("urn:audit:yes"), null, null, new StatementMetadata(), v));
            dao.add(new RyaStatement(s, likes, new RyaIRI("urn:audit:target"), null, null, new StatementMetadata(), v));
        }
    }

    private static void verifyTenant(final SailRepository repo, final String auths,
            final Set<String> expectedSubclasses, final Map<String, Long> expectedTypeCounts,
            final int expectedStarCount, final String forbiddenPrefix1, final String forbiddenPrefix2) {
        try (SailRepositoryConnection conn = repo.getConnection()) {
            final RdfCloudTripleStoreConnection<?> ryaConn = (RdfCloudTripleStoreConnection<?>) conn.getSailConnection();
            ryaConn.getConf().setAuths(auths);

            // 1. O61 batched BFS path
            final Set<String> subs = new HashSet<>();
            try (TupleQueryResult res = conn.prepareTupleQuery(
                    "SELECT ?sub WHERE { ?sub <http://www.w3.org/2000/01/rdf-schema#subClassOf>+ <urn:audit:Root> }")
                    .evaluate()) {
                while (res.hasNext()) {
                    subs.add(res.next().getValue("sub").stringValue());
                }
            }
            assertEquals(expectedSubclasses, subs, "O61 path leak for auths=" + auths);

            // 2. O60 streaming PO group-count
            final Map<String, Long> counts = new HashMap<>();
            try (TupleQueryResult res = conn.prepareTupleQuery(
                    "SELECT ?c (COUNT(?s) AS ?n) WHERE { ?s <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?c } GROUP BY ?c")
                    .evaluate()) {
                while (res.hasNext()) {
                    final BindingSet bs = res.next();
                    counts.put(bs.getValue("c").stringValue(), Long.parseLong(bs.getValue("n").stringValue()));
                }
            }
            assertEquals(expectedTypeCounts, counts, "O60 group-count leak for auths=" + auths);

            // 3. O59 two-stage selective prefetch + O62 adaptive semi-join
            int starRows = 0;
            try (TupleQueryResult res = conn.prepareTupleQuery(
                    "SELECT ?s ?p WHERE { ?s <urn:audit:tag> <urn:audit:all> ; "
                            + "<urn:audit:flag> <urn:audit:yes> ; <urn:audit:likes> <urn:audit:target> ; "
                            + "<urn:audit:payload> ?p }").evaluate()) {
                while (res.hasNext()) {
                    final String p = res.next().getValue("p").stringValue();
                    assertFalse(p.startsWith(forbiddenPrefix1), "Leaked " + p + " to auths=" + auths);
                    assertFalse(p.startsWith(forbiddenPrefix2), "Leaked " + p + " to auths=" + auths);
                    starRows++;
                }
            }
            assertEquals(expectedStarCount, starRows, "O59/O62 star row mismatch for auths=" + auths);
            assertTrue(starRows >= 0);
        }
    }
}
