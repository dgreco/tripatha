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
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.junit.jupiter.api.Test;
import org.tripatha.RyaSailITBase;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.domain.StatementMetadata;
import org.tripatha.store.RyaStoreDAO;

/**
 * Verifies streaming PO group-count ({@code O60}, {@link SortedPoGroupCountStep}) and
 * level-synchronous batched BFS property paths ({@code O61}, {@link BatchedArbitraryLengthPathStep}).
 */
class SortedPoGroupCountAndPathIT extends RyaSailITBase {

    @Test
    void streamingPoGroupCountMatchesExactCountsMixedTypesAndVisibility() {
        grantAuthorizations("PUB", "SEC");
        final RyaStoreDAO dao = newDao(newConf());
        final RyaIRI pred = new RyaIRI("urn:tag");
        for (int i = 0; i < 10; i++) {
            // Same lexical bytes as IRI vs plain string to verify mixed-type handling
            dao.add(new RyaStatement(new RyaIRI("urn:s" + i), pred, new RyaIRI("urn:shared"),
                    null, null, new StatementMetadata(), "PUB".getBytes(StandardCharsets.UTF_8)));
            if (i < 4) {
                dao.add(new RyaStatement(new RyaIRI("urn:s" + i), pred, new RyaType("urn:shared"),
                        null, null, new StatementMetadata(), "PUB".getBytes(StandardCharsets.UTF_8)));
            }
            // Same subject in two named graphs to verify COUNT(?s) vs COUNT(DISTINCT ?s)
            if (i < 3) {
                dao.add(new RyaStatement(new RyaIRI("urn:s" + i), pred, new RyaIRI("urn:shared"),
                        new RyaIRI("urn:g2"), null, new StatementMetadata(), "PUB".getBytes(StandardCharsets.UTF_8)));
            }
            // Secret label hidden from PUB-only readers
            dao.add(new RyaStatement(new RyaIRI("urn:s" + i), pred, new RyaIRI("urn:secret"),
                    null, null, new StatementMetadata(), "SEC".getBytes(StandardCharsets.UTF_8)));
        }
        dao.destroy();

        final var conf = newConf();
        conf.setAuths("PUB");
        final SailRepository repo = new SailRepository(newStore(conf, false));
        repo.init();
        try (RepositoryConnection conn = repo.getConnection()) {
            final Map<Value, Long> allCounts = new HashMap<>();
            final var trace = ReadTrace.capture(() -> {
                try (TupleQueryResult res = conn.prepareTupleQuery(
                        "SELECT ?o (COUNT(?s) AS ?n) WHERE { ?s <urn:tag> ?o } GROUP BY ?o").evaluate()) {
                    while (res.hasNext()) {
                        final BindingSet bs = res.next();
                        allCounts.put(bs.getValue("o"), Long.parseLong(bs.getValue("n").stringValue()));
                    }
                }
                return allCounts.size();
            });
            assertTrue(trace.scans().stream().anyMatch(s -> s.forReason("streaming PO group-count")), trace.scans()::toString);
            assertEquals(2, allCounts.size(), allCounts.toString());
            assertEquals(13L, allCounts.get(conn.getValueFactory().createIRI("urn:shared")));
            assertEquals(4L, allCounts.get(conn.getValueFactory().createLiteral("urn:shared")));

            final Map<Value, Long> distinctCounts = new HashMap<>();
            try (TupleQueryResult res = conn.prepareTupleQuery(
                    "SELECT ?o (COUNT(DISTINCT ?s) AS ?n) WHERE { ?s <urn:tag> ?o } GROUP BY ?o").evaluate()) {
                while (res.hasNext()) {
                    final BindingSet bs = res.next();
                    distinctCounts.put(bs.getValue("o"), Long.parseLong(bs.getValue("n").stringValue()));
                }
            }
            assertEquals(10L, distinctCounts.get(conn.getValueFactory().createIRI("urn:shared")));
            assertEquals(4L, distinctCounts.get(conn.getValueFactory().createLiteral("urn:shared")));
        } finally {
            repo.shutDown();
        }
    }

    @Test
    void batchedBfsPathHandlesForwardReverseCyclesAndZeroLength() {
        final SailRepository repo = new SailRepository(newStore(newConf(), false));
        repo.init();
        try (RepositoryConnection conn = repo.getConnection()) {
            conn.prepareUpdate("INSERT DATA { "
                    + "<urn:c1> <urn:sub> <urn:root> . "
                    + "<urn:c2> <urn:sub> <urn:root> . "
                    + "<urn:g1> <urn:sub> <urn:c1> . "
                    + "<urn:g2> <urn:sub> <urn:c1> . "
                    + "<urn:g3> <urn:sub> <urn:c2> . "
                    + "<urn:root> <urn:sub> <urn:g1> . " // cycle back to root!
                    + "<urn:loop> <urn:sub> <urn:loop> . " // self-loop!
                    + "}").execute();

            // Reverse p+ from <urn:root> (includes root via cycle root -> g1 -> c1 -> root)
            final Set<String> revPlus = new HashSet<>();
            final var trace = ReadTrace.capture(() -> {
                try (TupleQueryResult res = conn.prepareTupleQuery(
                        "SELECT ?s WHERE { ?s <urn:sub>+ <urn:root> }").evaluate()) {
                    while (res.hasNext()) {
                        revPlus.add(res.next().getValue("s").stringValue());
                    }
                }
                return revPlus.size();
            });
            assertTrue(trace.scans().stream().anyMatch(s -> s.forReason("batched BFS path")), trace.scans()::toString);
            assertEquals(Set.of("urn:c1", "urn:c2", "urn:g1", "urn:g2", "urn:g3", "urn:root"), revPlus);

            // Forward p+ from <urn:g2> (acyclic: g2 -> c1 -> root -> g1 -> c1 ...)
            final Set<String> fwdPlus = new HashSet<>();
            try (TupleQueryResult res = conn.prepareTupleQuery(
                    "SELECT ?o WHERE { <urn:g2> <urn:sub>+ ?o }").evaluate()) {
                while (res.hasNext()) {
                    fwdPlus.add(res.next().getValue("o").stringValue());
                }
            }
            assertEquals(Set.of("urn:c1", "urn:root", "urn:g1"), fwdPlus);

            // Forward p* from <urn:g2> includes <urn:g2> itself
            final Set<String> fwdStar = new HashSet<>();
            try (TupleQueryResult res = conn.prepareTupleQuery(
                    "SELECT ?o WHERE { <urn:g2> <urn:sub>* ?o }").evaluate()) {
                while (res.hasNext()) {
                    fwdStar.add(res.next().getValue("o").stringValue());
                }
            }
            assertEquals(Set.of("urn:g2", "urn:c1", "urn:root", "urn:g1"), fwdStar);

            // Self-loop p+ must emit <urn:loop>
            final Set<String> selfLoop = new HashSet<>();
            try (TupleQueryResult res = conn.prepareTupleQuery(
                    "SELECT ?o WHERE { <urn:loop> <urn:sub>+ ?o }").evaluate()) {
                while (res.hasNext()) {
                    selfLoop.add(res.next().getValue("o").stringValue());
                }
            }
            assertEquals(Set.of("urn:loop"), selfLoop);
        } finally {
            repo.shutDown();
        }
    }
}
