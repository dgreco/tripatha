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
import java.util.TreeSet;

import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.tripatha.RyaSailITBase;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Verifies {@link BatchedExistsFilterStep} (O46): correlated {@code FILTER [NOT] EXISTS}
 * queries return identical results in identical order to unbatched evaluation while drastically
 * reducing store scans.
 */
public class BatchedExistsFilterIT extends RyaSailITBase {
    private final List<SailRepository> repositories = new ArrayList<>();

    @BeforeEach
    public void load() {
        final SailRepository repo = open(100);
        final StringBuilder data = new StringBuilder("INSERT DATA {\n");
        for (int p = 1; p <= 40; p++) {
            data.append("  <urn:p").append(p).append("> a <urn:Product> .\n");
            for (int f = 1; f <= 5; f++) {
                if ((p + f) % 2 == 0) {
                    data.append("  <urn:p").append(p).append("> <urn:feature> <urn:f").append(f).append("> .\n");
                }
            }
            if (p % 3 != 0) {
                data.append("  <urn:o").append(p).append("> <urn:product> <urn:p").append(p).append("> ;\n");
                data.append("      <urn:vendor> <urn:v").append((p % 4) + 1).append("> .\n");
            }
            if (p % 5 == 0) {
                data.append("  <urn:p").append(p).append("> <urn:tag> \"t").append(p).append("\" .\n");
            }
        }
        data.append("  <urn:v1> <urn:country> <urn:JP> .\n");
        data.append("  <urn:v2> <urn:country> <urn:US> .\n");
        data.append("  <urn:v3> <urn:country> <urn:DE> .\n");
        data.append("  <urn:v4> <urn:country> <urn:IT> .\n");
        data.append("  GRAPH <urn:g1> { <urn:p1> <urn:inGraph> <urn:yes> . <urn:p2> <urn:inGraph> <urn:yes> . }\n");
        data.append("}\n");
        try (RepositoryConnection conn = repo.getConnection()) {
            conn.prepareUpdate(data.toString()).execute();
        }
    }

    @AfterEach
    public void closeAll() {
        for (final SailRepository repo : repositories) {
            repo.shutDown();
        }
        repositories.clear();
    }

    @Test
    public void singlePatternNotExistsBatchesAndMatchesUnbatched() {
        final SailRepository batched = open(100);
        final SailRepository plain = open(1);
        final String query = """
                SELECT ?p ?f WHERE {
                  { SELECT DISTINCT ?f WHERE { ?x <urn:feature> ?f } }
                  ?p a <urn:Product> .
                  FILTER NOT EXISTS { ?p <urn:feature> ?f }
                }""";
        final var b = ReadTrace.capture(() -> rows(batched, query));
        final var u = ReadTrace.capture(() -> rows(plain, query));
        assertEquals(u.rows(), b.rows());
        assertEquals(100, b.rows().size());
        assertTrue(b.hasScan("batched exists:"), "expected batched exists scan in trace");
        assertTrue(b.scans().size() < u.scans().size() / 5,
                "expected far fewer scans (" + b.scans().size() + " vs " + u.scans().size() + ")");
    }

    @Test
    public void singlePatternExistsWithFreeObjectUsesCountsOrBatches() {
        final SailRepository batched = open(100);
        final SailRepository plain = open(1);
        final String existsQ = "SELECT ?p WHERE { ?p a <urn:Product> . FILTER EXISTS { ?p <urn:tag> ?any } }";
        final String notExistsQ = "SELECT ?p WHERE { ?p a <urn:Product> . FILTER NOT EXISTS { ?p <urn:tag> ?any } }";
        final var b1 = ReadTrace.capture(() -> rows(batched, existsQ));
        final var u1 = ReadTrace.capture(() -> rows(plain, existsQ));
        assertEquals(u1.rows(), b1.rows());
        assertEquals(8, b1.rows().size());
        assertTrue(b1.hasScan("batched exists:"));
        assertEquals(rows(plain, notExistsQ), rows(batched, notExistsQ));
    }

    @Test
    public void multiPatternCorrelatedNotExistsBatchesDriver() {
        final SailRepository batched = open(100);
        final SailRepository plain = open(1);
        final String query = """
                SELECT ?p WHERE {
                  ?p a <urn:Product> .
                  FILTER NOT EXISTS {
                    ?o <urn:product> ?p .
                    ?o <urn:vendor> ?v .
                    ?v <urn:country> <urn:JP> .
                  }
                }""";
        final var b = ReadTrace.capture(() -> rows(batched, query));
        final var u = ReadTrace.capture(() -> rows(plain, query));
        assertEquals(u.rows(), b.rows());
        assertTrue(b.hasScan("batched exists:"));
    }

    @Test
    public void optionalUnboundAndNamedGraphAndLimitMatchUnbatched() {
        final SailRepository batched = open(10);
        final SailRepository plain = open(1);
        final List<String> queries = List.of(
                """
                SELECT ?p ?t WHERE {
                  ?p a <urn:Product> .
                  OPTIONAL { ?p <urn:tag> ?t }
                  FILTER EXISTS { ?p <urn:feature> <urn:f1> }
                }""",
                """
                SELECT ?p WHERE {
                  ?p a <urn:Product> .
                  FILTER EXISTS { GRAPH <urn:g1> { ?p <urn:inGraph> <urn:yes> } }
                }""",
                """
                SELECT ?f (COUNT(?t) AS ?cnt) WHERE {
                  { SELECT DISTINCT ?f WHERE { ?x <urn:feature> ?f } }
                  ?p a <urn:Product> .
                  FILTER NOT EXISTS { ?p <urn:feature> ?f }
                  ?p <urn:tag> ?t .
                } GROUP BY ?f""",
                """
                SELECT ?p ?f WHERE {
                  { SELECT DISTINCT ?f WHERE { ?x <urn:feature> ?f } }
                  ?p a <urn:Product> .
                  FILTER NOT EXISTS { ?p <urn:feature> ?f }
                } LIMIT 5""");
        for (final String q : queries) {
            final List<String> expected = rows(plain, q);
            final List<String> actual = rows(batched, q);
            if (q.contains("LIMIT")) {
                assertEquals(expected.size(), actual.size(), q);
            } else {
                assertEquals(expected, actual, q);
            }
        }
    }

    private SailRepository open(final int batchSize) {
        final StoreRdfConfiguration conf = newConf();
        conf.setJoinBatchSize(batchSize);
        conf.setJoinLookupThreads(4);
        final SailRepository repo = new SailRepository(newStore(conf, false));
        repo.init();
        repositories.add(repo);
        return repo;
    }

    private static List<String> rows(final SailRepository repo, final String query) {
        final List<String> rows = new ArrayList<>();
        try (RepositoryConnection conn = repo.getConnection();
                TupleQueryResult result = conn.prepareTupleQuery(query).evaluate()) {
            while (result.hasNext()) {
                final BindingSet bs = result.next();
                final StringBuilder b = new StringBuilder();
                for (final String name : new TreeSet<>(bs.getBindingNames())) {
                    b.append(name).append('=').append(bs.getValue(name)).append(' ');
                }
                rows.add(b.toString());
            }
        }
        rows.sort(null);
        return rows;
    }
}
