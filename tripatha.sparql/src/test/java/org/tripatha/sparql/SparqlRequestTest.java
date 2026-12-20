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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.List;
import java.util.Map;

import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.util.LinkedMultiValueMap;

class SparqlRequestTest {
    private final RyaProperties properties = RyaPropertiesTest.bind(Map.of("tripatha.backend", "hbase",
            "tripatha.sparql.authorizations", "A,B"));

    @Test
    void snapshotsRepeatedGraphsAndDistinguishesEmptyAuthsFromAbsent() {
        final var params = new LinkedMultiValueMap<String, String>();
        params.add("default-graph-uri", "urn:first");
        params.add("default-graph-uri", "urn:second");
        final var request = SparqlRequest.parse(params, properties.sparql(), false);
        params.clear();
        assertEquals(List.of("A", "B"), request.authorizations());
        assertEquals(2, request.defaultGraphs().size());
        assertThrows(UnsupportedOperationException.class, request.defaultGraphs()::clear);
        params.add("auths", "");
        assertEquals(List.of(), SparqlRequest.parse(params, properties.sparql(), false).authorizations());
    }

    @Test
    void badOptionsNeverAcquireAConnection() {
        final var repository = mock(SailRepository.class);
        final var metrics = new MetricsCollector(properties);
        final var cache = new QueryResultCache(properties);
        final var ops = new SparqlOperations(repository, properties, metrics, cache);
        final var controller = new SparqlController(ops, properties,
                mock(TraceHub.class), metrics, new ServiceDescriptionController(ops, properties), cache,
                new AuditLogger(properties));
        final var params = new LinkedMultiValueMap<String, String>();
        params.add("query", "ASK {}");
        for (final var pair : Map.of("timeout", "0", "default-graph-uri", "relative", "auths", "C", "visibility", "A").entrySet()) {
            params.add(pair.getKey(), pair.getValue());
            assertThrows(SparqlRequestException.class, () -> controller.get(new MockHttpServletRequest(), params, null, new MockHttpServletResponse()));
            params.remove(pair.getKey());
        }
        params.add("timeout", "1");
        params.add("timeout", "2");
        assertThrows(SparqlRequestException.class, () -> controller.get(new MockHttpServletRequest(), params, null, new MockHttpServletResponse()));
        verifyNoInteractions(repository);
    }
}
