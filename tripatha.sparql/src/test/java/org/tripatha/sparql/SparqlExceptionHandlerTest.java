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
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.eclipse.rdf4j.query.QueryInterruptedException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockHttpServletResponse;

class SparqlExceptionHandlerTest {
    private final SparqlExceptionHandler handler = new SparqlExceptionHandler();
    private final MockHttpServletResponse response = new MockHttpServletResponse();
    private final Exception failure = new IllegalStateException(new QueryInterruptedException("limit"));

    @Test
    void cyclicCausesHaveAFiniteGenericResponse() {
        final var first = new IllegalStateException("internal detail");
        first.initCause(new RuntimeException(first));
        final SparqlFailure result = SparqlFailure.classify(first);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.status());
        assertEquals("Request failed", result.message());
        assertEquals("error", result.traceStatus());
    }

    @Test
    void wrappedTimeoutBeforeCommitReplacesBufferedData() throws IOException {
        response.getOutputStream().write("partial".getBytes(StandardCharsets.UTF_8));
        final var result = handler.failed(failure, response);
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, result.getStatusCode());
        assertEquals("Query timed out: limit\n", result.getBody());
        assertEquals(0, response.getContentAsByteArray().length);
        assertEquals("timeout", SparqlFailure.classify(failure).traceStatus());
    }

    @Test
    void committedResponseKeepsItsStatusAndBytes() throws IOException {
        response.setContentType("text/csv");
        response.getOutputStream().write("partial".getBytes(StandardCharsets.UTF_8));
        response.flushBuffer();
        assertNull(handler.failed(failure, response));
        assertEquals(200, response.getStatus());
        assertEquals("text/csv", response.getContentType());
        assertEquals("partial", response.getContentAsString());
    }
}
