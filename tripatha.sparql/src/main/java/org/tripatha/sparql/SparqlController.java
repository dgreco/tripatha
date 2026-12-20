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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

import jakarta.servlet.http.HttpServletRequest;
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
    private static final Logger log = LoggerFactory.getLogger(SparqlController.class);
    static final String SPARQL_QUERY = "application/sparql-query";
    static final String SPARQL_UPDATE = "application/sparql-update";

    private final SparqlOperations operations;
    private final RyaProperties.Sparql settings;
    private final TraceHub traces;
    private final MetricsCollector metrics;
    private final ServiceDescriptionController serviceDescription;
    private final QueryResultCache resultCache;
    private final AuditLogger audit;

    public SparqlController(final SparqlOperations operations, final RyaProperties props, final TraceHub traces,
            final MetricsCollector metrics, final ServiceDescriptionController serviceDescription,
            final QueryResultCache resultCache, final AuditLogger audit) {
        this.operations = operations;
        this.settings = props.sparql();
        this.traces = traces;
        this.metrics = metrics;
        this.serviceDescription = serviceDescription;
        this.resultCache = resultCache;
        this.audit = audit;
    }

    @GetMapping
    public void get(final HttpServletRequest request,
            @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept,
            final HttpServletResponse response) throws IOException {
        if (params.containsKey("update")) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Updates must be sent with POST");
        }
        if (!params.containsKey("query") && ServiceDescriptionController.wantsRdf(accept)) {
            serviceDescription.write(request, params, accept, response);
            return;
        }
        query(request, SparqlRequest.single(params, "query"), params, accept, response);
    }

    @PostMapping(consumes = MediaType.APPLICATION_FORM_URLENCODED_VALUE)
    public void postForm(final HttpServletRequest request,
            @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept,
            final HttpServletResponse response) throws IOException {
        final boolean hasQuery = params.containsKey("query");
        final boolean hasUpdate = params.containsKey("update");
        if (hasQuery == hasUpdate) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Send exactly one of 'query' or 'update'");
        }
        if (hasQuery) {
            query(request, SparqlRequest.single(params, "query"), params, accept, response);
        } else {
            update(request, SparqlRequest.single(params, "update"), params);
            response.setStatus(HttpServletResponse.SC_NO_CONTENT);
        }
    }

    @PostMapping(consumes = SPARQL_QUERY)
    public void postQuery(final HttpServletRequest request, @RequestBody final String query,
            @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept,
            final HttpServletResponse response) throws IOException {
        query(request, query, params, accept, response);
    }

    @PostMapping(consumes = SPARQL_UPDATE)
    public ResponseEntity<Void> postUpdate(final HttpServletRequest request, @RequestBody final String update,
            @RequestParam final MultiValueMap<String, String> params) throws IOException {
        update(request, update, params);
        return ResponseEntity.noContent().build();
    }

    private void query(final HttpServletRequest httpRequest, final String queryString,
            final MultiValueMap<String, String> params, final String accept,
            final HttpServletResponse response) throws IOException {
        final RyaProperties.Sparql eff = ApiKeyPrincipal.effectiveSettings(httpRequest, settings);
        final long t0 = System.nanoTime();
        metrics.queryStarted();
        final String[] status = {"error"};
        String cacheStatus = null;
        java.util.List<String> reqAuths = eff.authorizations();
        try {
            final SparqlRequest request = SparqlRequest.parse(params, eff, false);
            reqAuths = request.authorizations();
            final boolean tracedRequest = SparqlRequest.optional(params, "trace") != null;
            final boolean useCache = !tracedRequest && resultCache.isCacheable(queryString);
            if (useCache) {
                final QueryResultCache.CacheKey key = resultCache.keyOf(queryString, accept, request);
                final QueryResultCache.Entry cached = resultCache.get(key);
                if (cached != null) {
                    metrics.cacheHit();
                    cacheStatus = "HIT";
                    response.setHeader("X-Tripatha-Cache", "HIT");
                    response.setContentType(cached.contentType());
                    response.getOutputStream().write(cached.body());
                    response.flushBuffer();
                    status[0] = "ok";
                    return;
                }
                metrics.cacheMiss();
                cacheStatus = "MISS";
                final long gen = resultCache.currentGeneration();
                response.setHeader("X-Tripatha-Cache", "MISS");
                final SparqlResults results = new SparqlResults(accept, response, resultCache.maxEntryBytes());
                traced(params, "query", queryString, status, channel -> operations.query(queryString, request, results, channel));
                if ("ok".equals(status[0]) && results.capturedBytes() != null) {
                    resultCache.put(key, results.capturedContentType(), results.capturedBytes(), gen);
                }
                return;
            }
            traced(params, "query", queryString, status, channel -> operations.query(queryString,
                    request, new SparqlResults(accept, response), channel));
        } finally {
            final long elapsedNanos = System.nanoTime() - t0;
            metrics.queryFinished(status[0], elapsedNanos);
            audit.record(httpRequest, "query", reqAuths, status[0], cacheStatus, elapsedNanos / 1_000_000L, queryString);
            final long slowThresholdNanos = eff.slowQueryThreshold().toNanos();
            if (slowThresholdNanos > 0 && elapsedNanos >= slowThresholdNanos) {
                metrics.slowQuery();
                final String compact = queryString == null ? ""
                        : queryString.replaceAll("\\s+", " ").trim();
                final String snippet = compact.length() > 300 ? compact.substring(0, 300) + "..." : compact;
                log.warn("Slow SPARQL query ({} ms, status={}): {}", elapsedNanos / 1_000_000L, status[0], snippet);
            }
        }
    }

    private void update(final HttpServletRequest httpRequest, final String updateString,
            final MultiValueMap<String, String> params) throws IOException {
        final RyaProperties.Sparql eff = ApiKeyPrincipal.effectiveSettings(httpRequest, settings);
        if (eff.readOnly()) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN,
                    settings.readOnly()
                            ? "This endpoint is configured as read-only (tripatha.sparql.read-only=true)"
                            : "This API key is configured as read-only");
        }
        final long t0 = System.nanoTime();
        final String[] status = {"error"};
        java.util.List<String> reqAuths = eff.authorizations();
        try {
            final SparqlRequest req = SparqlRequest.parse(params, eff, true);
            reqAuths = req.authorizations();
            traced(params, "update", updateString, status, channel -> operations.update(updateString, req, channel));
        } finally {
            metrics.updateFinished(status[0]);
            audit.record(httpRequest, "update", reqAuths, status[0], null, (System.nanoTime() - t0) / 1_000_000L,
                    updateString);
        }
    }

    private interface Work {
        void run(TraceChannel channel) throws IOException;
    }

    /**
     * Runs the work, traced into the request's {@code trace} channel when it names one. The trace
     * always ends, with status ok, error, timeout or cancelled, and never outlives the request's thread.
     */
    private void traced(final MultiValueMap<String, String> params, final String kind, final String text,
            final String[] outcome, final Work work) throws IOException {
        final String id = SparqlRequest.optional(params, "trace");
        if (id == null) {
            try {
                work.run(null);
                outcome[0] = "ok";
                return;
            } catch (final RuntimeException | IOException e) {
                outcome[0] = SparqlFailure.classify(e).traceStatus();
                throw e;
            }
        }
        if (!settings.allowTrace()) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN, "Tracing is turned off (tripatha.sparql.allow-trace)");
        }
        final TraceChannel channel = traces.forRequest(id);
        String status = "error";
        try {
            try (StoreTrace.Scope scope = StoreTrace.start(event -> channel.publish(event.type(), event))) {
                StoreTrace.note(kind, () -> text);
                work.run(channel);
                status = channel.isCancelled() ? "cancelled" : "ok";
            }
        } catch (final RuntimeException | IOException e) {
            status = channel.isCancelled() ? "cancelled" : SparqlFailure.classify(e).traceStatus();
            throw e;
        } finally {
            outcome[0] = status;
            channel.finish(status);
        }
    }
}
