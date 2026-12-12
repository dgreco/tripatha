package org.tripatha.sparql;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * 
 *   http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.io.IOException;

import org.tripatha.store.trace.StoreTrace;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import jakarta.servlet.http.HttpServletResponse;

/**
 * SPARQL Protocol endpoint (https://www.w3.org/TR/sparql11-protocol/), for SPARQL 1.1 and 1.2
 * queries and updates.
 *
 * <ul>
 *   <li>Query: {@code GET /sparql?query=...}, {@code POST} with a {@code query} form field, or
 *       {@code POST} with an {@code application/sparql-query} body.</li>
 *   <li>Update: {@code POST} with an {@code update} form field, or {@code POST} with an
 *       {@code application/sparql-update} body.</li>
 *   <li>Dataset: {@code default-graph-uri} / {@code named-graph-uri} for queries,
 *       {@code using-graph-uri} / {@code using-named-graph-uri} for updates.</li>
 *   <li>Tripatha extensions: {@code auths} (comma-separated) narrows the configured read
 *       authorizations; {@code visibility} labels inserted statements when enabled;
 *       {@code timeout} (seconds) replaces the default time limit, up to the configured maximum;
 *       {@code trace} streams the request's storage operations to {@code /sparql/trace/<trace>}
 *       (see {@link TraceController}).</li>
 * </ul>
 */
@RestController
@RequestMapping("/sparql")
public class SparqlController {
    static final String SPARQL_QUERY = "application/sparql-query";
    static final String SPARQL_UPDATE = "application/sparql-update";

    private final SparqlOperations operations;
    private final RyaProperties.Sparql settings;
    private final TraceHub traces;

    public SparqlController(final SparqlOperations operations, final RyaProperties props, final TraceHub traces) {
        this.operations = operations;
        this.settings = props.sparql();
        this.traces = traces;
    }

    @GetMapping
    public void get(@RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept,
            final HttpServletResponse response) throws IOException {
        if (params.containsKey("update")) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Updates must be sent with POST");
        }
        query(SparqlRequest.single(params, "query"), params, accept, response);
    }

    @PostMapping(consumes = MediaType.APPLICATION_FORM_URLENCODED_VALUE)
    public void postForm(@RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept,
            final HttpServletResponse response) throws IOException {
        final boolean hasQuery = params.containsKey("query");
        final boolean hasUpdate = params.containsKey("update");
        if (hasQuery == hasUpdate) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Send exactly one of 'query' or 'update'");
        }
        if (hasQuery) {
            query(SparqlRequest.single(params, "query"), params, accept, response);
        } else {
            update(SparqlRequest.single(params, "update"), params);
            response.setStatus(HttpServletResponse.SC_NO_CONTENT);
        }
    }

    @PostMapping(consumes = SPARQL_QUERY)
    public void postQuery(@RequestBody final String query, @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept,
            final HttpServletResponse response) throws IOException {
        query(query, params, accept, response);
    }

    @PostMapping(consumes = SPARQL_UPDATE)
    public ResponseEntity<Void> postUpdate(@RequestBody final String update,
            @RequestParam final MultiValueMap<String, String> params) throws IOException {
        update(update, params);
        return ResponseEntity.noContent().build();
    }

    private void query(final String queryString, final MultiValueMap<String, String> params, final String accept,
            final HttpServletResponse response) throws IOException {
        traced(params, "query", queryString, () -> operations.query(queryString,
                SparqlRequest.parse(params, settings, false), new SparqlResults(accept, response)));
    }

    private void update(final String updateString, final MultiValueMap<String, String> params) throws IOException {
        traced(params, "update", updateString, () -> operations.update(updateString,
                SparqlRequest.parse(params, settings, true)));
    }

    private interface Work {
        void run() throws IOException;
    }

    /**
     * Runs the work, traced into the request's {@code trace} channel when it names one. The trace
     * always ends, with status ok, error or timeout, and never outlives the request's thread.
     */
    private void traced(final MultiValueMap<String, String> params, final String kind, final String text, final Work work)
            throws IOException {
        final String id = SparqlRequest.optional(params, "trace");
        if (id == null) {
            work.run();
            return;
        }
        if (!settings.allowTrace()) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN, "Tracing is turned off (tripatha.sparql.allow-trace)");
        }
        final TraceChannel channel = traces.forRequest(id);
        String status = "error";
        try {
            try (StoreTrace.Scope scope = StoreTrace.start(event -> channel.publish(event.type(), event))) {
                StoreTrace.note(kind, () -> text);
                work.run();
                status = "ok";
            }
        } catch (final RuntimeException | IOException e) {
            status = SparqlFailure.classify(e).traceStatus();
            throw e;
        } finally {
            channel.finish(status);
        }
    }
}
