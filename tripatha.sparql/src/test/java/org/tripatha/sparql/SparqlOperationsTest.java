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
package org.tripatha.sparql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.eclipse.rdf4j.query.Query;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.junit.jupiter.api.Test;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection;
import org.tripatha.store.StoreRdfConfiguration;

class SparqlOperationsTest {
    private static final String TEXT = "SELECT * WHERE { ?s ?p ?o }";
    private static final SparqlRequest REQUEST = new SparqlRequest(0, List.of(), null, List.of(), List.of());

    @Test
    void overlappingQueriesUseSeparateBudgetsAndAFailedStreamReleasesItsShare() throws IOException {
        final var properties = RyaPropertiesTest.bind(Map.of("tripatha.backend", "rocksdb",
                "tripatha.rocksdb.path", "example", "tripatha.adaptive-lookups", "true"));
        final int cores = Runtime.getRuntime().availableProcessors();
        final var first = new StoreRdfConfiguration();
        final var second = new StoreRdfConfiguration();
        final var third = new StoreRdfConfiguration();
        final var query = mock(Query.class);
        final var repository = mock(SailRepository.class);
        final var one = connection(first, query);
        final var two = connection(second, query);
        final var three = connection(third, query);
        when(repository.getConnection()).thenReturn(one, two, three);
        final var endpoint = new SparqlOperations(repository, properties, new MetricsCollector(properties),
                new QueryResultCache(properties));
        final var stream = mock(SparqlResults.class);
        final var other = mock(SparqlResults.class);
        doAnswer(invocation -> {
            endpoint.query(TEXT, REQUEST, other);
            assertEquals(Math.max(1, cores / 2), second.getJoinLookupThreads());
            assertEquals(cores, first.getJoinLookupThreads());
            assertEquals(Math.max(1, cores / 2), second.getJoinMergeSlices());
            assertEquals(cores, first.getJoinMergeSlices());
            throw new IOException("client disconnected");
        }).when(stream).write(query);
        assertThrows(IOException.class, () -> endpoint.query(TEXT, REQUEST, stream));
        verify(one).close();
        verify(two).close();
        endpoint.query(TEXT, REQUEST, other);
        verify(three).close();
        assertEquals(cores, third.getJoinLookupThreads());
        assertEquals(cores, third.getJoinMergeSlices());
    }

    @SuppressWarnings("unchecked")
    private static SailRepositoryConnection connection(final StoreRdfConfiguration conf, final Query query) {
        conf.setJoinLookupThreads(Runtime.getRuntime().availableProcessors());
        conf.setJoinMergeSlices(Runtime.getRuntime().availableProcessors());
        final RdfCloudTripleStoreConnection<StoreRdfConfiguration> sail = mock(RdfCloudTripleStoreConnection.class);
        when(sail.getConf()).thenReturn(conf);
        final var connection = mock(SailRepositoryConnection.class);
        when(connection.getSailConnection()).thenReturn(sail);
        when(connection.prepareQuery(QueryLanguage.SPARQL, TEXT)).thenReturn(query);
        return connection;
    }
}
