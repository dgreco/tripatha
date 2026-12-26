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
