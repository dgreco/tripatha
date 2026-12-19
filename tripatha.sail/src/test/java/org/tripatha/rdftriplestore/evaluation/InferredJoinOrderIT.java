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

import java.util.ArrayList;
import java.util.List;

import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.tripatha.RyaSailITBase;
import org.tripatha.rdftriplestore.RdfCloudTripleStore;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Verifies O47 inferred join ordering: composite {@code PO}/{@code SP} inference cardinality and
 * scaled {@link org.tripatha.rdftriplestore.utils.FixedStatementPattern} cost prevent a large
 * {@code rdfs:subClassOf} expansion from driving ahead of a small anchored join or subproperty
 * lookup.
 */
public class InferredJoinOrderIT extends RyaSailITBase {
    private SailRepository repo;

    @BeforeEach
    public void load() throws Exception {
        final StoreRdfConfiguration conf = newConf();
        repo = new SailRepository(newStore(conf, true));
        repo.init();
        final StringBuilder data = new StringBuilder("""
                PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
                PREFIX owl: <http://www.w3.org/2002/07/owl#>
                PREFIX ub: <urn:ub:>
                INSERT DATA {
                  ub:Undergrad rdfs:subClassOf ub:Student .
                  ub:Grad rdfs:subClassOf ub:Student .
                  ub:Student rdfs:subClassOf ub:Person .
                  ub:Prof rdfs:subClassOf ub:Person .
                  ub:worksFor rdfs:subPropertyOf ub:memberOf .
                  ub:headOf rdfs:subPropertyOf ub:worksFor .
                  ub:member owl:inverseOf ub:memberOf .
                  <urn:prof0> ub:teacherOf <urn:c0> .
                """);
        for (int i = 0; i < 400; i++) {
            final String cls = (i % 2 == 0) ? "ub:Undergrad" : "ub:Grad";
            final String dept = "<urn:d" + (i % 80) + ">";
            data.append("  <urn:s").append(i).append("> a ").append(cls)
                    .append(" ; ub:memberOf ").append(dept).append(" .\n");
            data.append("  <urn:s").append(i).append("> ub:takesCourse <urn:c").append(i % 100).append("> .\n");
        }
        data.append("  <urn:p0> a ub:Prof ; ub:headOf <urn:d0> .\n");
        data.append("  <urn:p1> a ub:Prof ; ub:worksFor <urn:d0> .\n");
        data.append("}\n");
        try (RepositoryConnection conn = repo.getConnection()) {
            conn.prepareUpdate(data.toString()).execute();
        }
        ((RdfCloudTripleStore<?>) repo.getSail()).getInferenceEngine().refreshGraph();
    }

    @AfterEach
    public void close() {
        if (repo != null) {
            repo.shutDown();
        }
    }

    @Test
    public void anchoredSubPropertyDrivesBeforeLargeSubClassExpansion() {
        final String q = """
                PREFIX ub: <urn:ub:>
                SELECT ?x WHERE {
                  ?x a ub:Person ;
                     ub:memberOf <urn:d0> .
                }""";
        final var trace = ReadTrace.capture(() -> run(q));
        assertEquals(7, trace.rows().size()); // 5 students (i=0,80,160,240,320) + p0 (headOf) + p1 (worksFor)
        assertTrue(trace.cells() < 100,
                "expected anchored memberOf <urn:d0> to drive instead of scanning all 402 Person instances, read "
                        + trace.cells() + " cells");
    }

    @Test
    public void anchoredCourseJoinDrivesBeforeLargeStudentSubClassExpansion() {
        final String q = """
                PREFIX ub: <urn:ub:>
                SELECT ?s ?c WHERE {
                  <urn:prof0> ub:teacherOf ?c .
                  ?s ub:takesCourse ?c ;
                     a ub:Student .
                }""";
        final var trace = ReadTrace.capture(() -> run(q));
        assertEquals(4, trace.rows().size()); // s0, s100, s200, s300
        assertTrue(trace.cells() < 80,
                "expected <urn:prof0> teacherOf ?c -> takesCourse to drive instead of scanning 400 students, read "
                        + trace.cells() + " cells");
    }

    private List<String> run(final String query) {
        final List<String> out = new ArrayList<>();
        try (RepositoryConnection conn = repo.getConnection();
                TupleQueryResult rs = conn.prepareTupleQuery(query).evaluate()) {
            while (rs.hasNext()) {
                out.add(rs.next().toString());
            }
        }
        return out;
    }
}
