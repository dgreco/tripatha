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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.eclipse.rdf4j.model.vocabulary.XSD;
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
import org.tripatha.store.trace.StoreTrace;

/**
 * Verifies {@code O63} streaming {@code po} hash-join fallback in {@link BatchedJoinStep}:
 * exact bag-semantics parity (single-valued, multi-valued, missing, duplicate left subjects,
 * typed literals) and strict cell-visibility isolation across backends.
 */
class StreamingHashJoinIT extends RyaSailITBase {

    @Test
    void streamingHashJoinMatchesBatchedJoinAndEnforcesVisibility() throws Exception {
        grantAuthorizations("TENANT_A", "TENANT_B");
        final StoreRdfConfiguration loadConf = newConf();
        final RyaStoreDAO dao = newDao(loadConf);

        final RyaIRI seed = new RyaIRI("urn:o63:seed");
        final RyaIRI target = new RyaIRI("urn:o63:target");
        final RyaIRI extra = new RyaIRI("urn:o63:extra");
        final byte[] visA = "TENANT_A".getBytes(StandardCharsets.UTF_8);
        final byte[] visB = "TENANT_B".getBytes(StandardCharsets.UTF_8);

        // 120 seed entities for TENANT_A (every 5th has 2 left rows via duplicate seed values;
        // every 3rd has 2 target values; every 10th has no target; 40 extra TENANT_B rows).
        for (int i = 0; i < 120; i++) {
            final RyaIRI s = new RyaIRI("urn:o63:item" + i);
            dao.add(new RyaStatement(s, seed, new RyaType("v1"), null, null, new StatementMetadata(), visA));
            if (i % 5 == 0) {
                dao.add(new RyaStatement(s, seed, new RyaType("v2"), null, null, new StatementMetadata(), visA));
            }
            if (i % 10 != 0) {
                dao.add(new RyaStatement(s, target, new RyaType(XSD.INTEGER, Integer.toString(i)),
                        null, null, new StatementMetadata(), visA));
                if (i % 3 == 0) {
                    dao.add(new RyaStatement(s, target, new RyaType("label-" + i),
                            null, null, new StatementMetadata(), visA));
                }
            }
            // Add a TENANT_B triple on the SAME subject to verify O63 never leaks across labels
            dao.add(new RyaStatement(s, target, new RyaType("SECRET_B_" + i),
                    null, null, new StatementMetadata(), visB));
        }
        // Unmatched noise triples on target predicate
        for (int i = 0; i < 80; i++) {
            dao.add(new RyaStatement(new RyaIRI("urn:o63:noise" + i), target, new RyaType("noise-" + i),
                    null, null, new StatementMetadata(), visA));
            dao.add(new RyaStatement(new RyaIRI("urn:o63:b" + i), extra, new RyaType("x"),
                    null, null, new StatementMetadata(), visB));
        }
        dao.destroy();

        final StoreRdfConfiguration queryConf = newConf();
        queryConf.setJoinBatchSize(16);
        final SailRepository repo = new SailRepository(newStore(queryConf, false));
        repo.init();
        final String sparql = "SELECT ?s ?v ?t WHERE { ?s <urn:o63:seed> ?v . ?s <urn:o63:target> ?t }";
        try {
            final List<String> baseline = runQuery(repo, "TENANT_A", sparql, null);

            final List<String> traceReasons = new CopyOnWriteArrayList<>();
            final String prev = System.getProperty("tripatha.test.streamHashTrigger");
            System.setProperty("tripatha.test.streamHashTrigger", "16");
            final List<String> streamed;
            try {
                streamed = runQuery(repo, "TENANT_A", sparql, traceReasons);
            } finally {
                if (prev == null) {
                    System.clearProperty("tripatha.test.streamHashTrigger");
                } else {
                    System.setProperty("tripatha.test.streamHashTrigger", prev);
                }
            }

            assertEquals(baseline, streamed, "O63 streaming hash-join must match batched join exactly");
            assertTrue(streamed.stream().noneMatch(row -> row.contains("SECRET_B_")),
                    "O63 must never leak TENANT_B cells to TENANT_A");
            assertTrue(traceReasons.stream().anyMatch(r -> r.contains("streaming PO hash-join (O63)")),
                    "Expected O63 streaming PO hash-join trace event, got: " + traceReasons);
        } finally {
            repo.shutDown();
        }
    }

    @Test
    void streamingHashJoinPushesValueRangesAndEnforcesVisibility() throws Exception {
        grantAuthorizations("TENANT_A", "TENANT_B");
        final StoreRdfConfiguration loadConf = newConf();
        final RyaStoreDAO dao = newDao(loadConf);

        final RyaIRI seed = new RyaIRI("urn:o63c:seed");
        final RyaIRI score = new RyaIRI("urn:o63c:score");
        final byte[] visA = "TENANT_A".getBytes(StandardCharsets.UTF_8);
        final byte[] visB = "TENANT_B".getBytes(StandardCharsets.UTF_8);

        for (int i = 0; i < 120; i++) {
            final RyaIRI s = new RyaIRI("urn:o63c:item" + i);
            dao.add(new RyaStatement(s, seed, new RyaType("v1"), null, null, new StatementMetadata(), visA));
            dao.add(new RyaStatement(s, score, new RyaType(XSD.DOUBLE, Double.toString(i)),
                    null, null, new StatementMetadata(), visA));
            dao.add(new RyaStatement(s, score, new RyaType(XSD.DOUBLE, Double.toString(1000 + i)),
                    null, null, new StatementMetadata(), visB));
        }
        // Make score larger than seed so seed drives the join and ValueRangePattern stays on the right
        for (int i = 0; i < 400; i++) {
            dao.add(new RyaStatement(new RyaIRI("urn:o63c:noise" + i), score,
                    new RyaType(XSD.DOUBLE, Double.toString(60 + (i % 60))),
                    null, null, new StatementMetadata(), visA));
        }
        dao.destroy();

        final StoreRdfConfiguration queryConf = newConf();
        queryConf.setJoinBatchSize(16);
        final SailRepository repo = new SailRepository(newStore(queryConf, false));
        repo.init();
        final String sparql = "SELECT ?s ?v ?t WHERE { ?s <urn:o63c:seed> ?v . ?s <urn:o63c:score> ?t FILTER(?t >= 60.0e0) }";
        try {
            final List<String> baseline = runQuery(repo, "TENANT_A", sparql, null);
            assertEquals(60, baseline.size(), "Expected 60 TENANT_A items with score >= 60");

            final List<String> traceReasons = new CopyOnWriteArrayList<>();
            final String prev = System.getProperty("tripatha.test.streamHashTrigger");
            System.setProperty("tripatha.test.streamHashTrigger", "16");
            final List<String> streamed;
            try {
                streamed = runQuery(repo, "TENANT_A", sparql, traceReasons);
            } finally {
                if (prev == null) {
                    System.clearProperty("tripatha.test.streamHashTrigger");
                } else {
                    System.setProperty("tripatha.test.streamHashTrigger", prev);
                }
            }

            assertEquals(baseline, streamed, "O63c range streaming hash-join must match batched join exactly");
            assertTrue(traceReasons.stream().anyMatch(r -> r.contains("streaming PO range hash-join (O63c)")),
                    "Expected O63c streaming PO range hash-join trace event, got: " + traceReasons);
        } finally {
            repo.shutDown();
        }
    }

    @Test
    void entityPrefetchStagesMultiFilterChains() throws Exception {
        final StoreRdfConfiguration loadConf = newConf();
        final RyaStoreDAO dao = newDao(loadConf);

        final RyaIRI val = new RyaIRI("urn:o59b:val");
        final RyaIRI sel = new RyaIRI("urn:o59b:sel");
        final RyaIRI broad = new RyaIRI("urn:o59b:broad");
        final RyaIRI hit = new RyaIRI("urn:o59b:hit");
        final RyaIRI miss = new RyaIRI("urn:o59b:miss");
        final RyaIRI all = new RyaIRI("urn:o59b:all");

        // 80 driver items: 20 match sel=hit (25% survival), all 80 match broad=all.
        // Add extra broad=all rows so sel=hit is ordered before broad=all in EntityPrefetchStep.
        for (int i = 0; i < 80; i++) {
            final RyaIRI s = new RyaIRI("urn:o59b:item" + i);
            dao.add(new RyaStatement(s, val, new RyaType(XSD.INTEGER, Integer.toString(i))));
            dao.add(new RyaStatement(s, sel, i % 4 == 0 ? hit : miss));
            dao.add(new RyaStatement(s, broad, all));
        }
        for (int i = 0; i < 300; i++) {
            dao.add(new RyaStatement(new RyaIRI("urn:o59b:extra" + i), broad, all));
        }
        for (int i = 0; i < 120; i++) {
            dao.add(new RyaStatement(new RyaIRI("urn:o59b:selExtra" + i), sel, hit));
        }
        dao.destroy();

        final StoreRdfConfiguration queryConf = newConf();
        queryConf.setJoinBatchSize(64);
        final SailRepository repo = new SailRepository(newStore(queryConf, false));
        repo.init();
        final String sparql = "SELECT ?s ?v WHERE { ?s <urn:o59b:val> ?v . ?s <urn:o59b:sel> <urn:o59b:hit> . ?s <urn:o59b:broad> <urn:o59b:all> }";
        try {
            final List<String> traceReasons = new CopyOnWriteArrayList<>();
            final List<String> rows = new ArrayList<>();
            try (SailRepositoryConnection conn = repo.getConnection();
                    AutoCloseable scope = StoreTrace.start(e -> traceReasons.add(e.toString()));
                    TupleQueryResult res = conn.prepareTupleQuery(sparql).evaluate()) {
                while (res.hasNext()) {
                    final BindingSet bs = res.next();
                    rows.add(bs.getValue("s") + "|" + bs.getValue("v"));
                }
            }
            assertEquals(20, rows.size(), "Expected 20 items matching both filters");
            if (getStore().capabilities().lookupCost() <= 10) {
                assertTrue(traceReasons.stream().anyMatch(r -> r.contains("entity prefetch (stage 1 filter)")),
                        "Expected O59b stage-1 filter prefetch on local multi-filter chain, got: " + traceReasons);
            } else {
                assertTrue(traceReasons.stream().anyMatch(r -> r.contains("entity prefetch:")),
                        "Expected single-stage entity prefetch on distributed store, got: " + traceReasons);
            }
        } finally {
            repo.shutDown();
        }
    }

    private static List<String> runQuery(final SailRepository repo, final String auths, final String sparql,
            final List<String> traceReasons) {
        final List<String> rows = new ArrayList<>();
        try (SailRepositoryConnection conn = repo.getConnection()) {
            final RdfCloudTripleStoreConnection<?> ryaConn = (RdfCloudTripleStoreConnection<?>) conn.getSailConnection();
            ryaConn.getConf().setAuths(auths);
            final AutoCloseable scope = traceReasons == null ? () -> { } : StoreTrace.start(event ->
                    traceReasons.add(event.toString()));
            try (scope; TupleQueryResult res = conn.prepareTupleQuery(sparql).evaluate()) {
                while (res.hasNext()) {
                    final BindingSet bs = res.next();
                    rows.add(bs.getValue("s") + "|" + bs.getValue("v") + "|" + bs.getValue("t"));
                }
            } catch (final Exception e) {
                throw new RuntimeException(e);
            }
        }
        Collections.sort(rows);
        return rows;
    }
}
