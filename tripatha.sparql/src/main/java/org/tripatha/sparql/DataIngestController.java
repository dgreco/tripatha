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

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPInputStream;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import org.tripatha.store.visibility.VisibilityExpression;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Streaming bulk RDF ingest endpoint ({@code POST /sparql/data}).
 *
 * <p>Accepts N-Triples, N-Quads, Turtle, TriG, RDF/XML, and JSON-LD (plain or
 * {@code Content-Encoding: gzip}) and writes statements in 50,000-triple {@code RyaDAO} batches
 * (using {@code CounterBatch} O35) with bounded memory.
 */
@RestController
public class DataIngestController {
    static final String DEFAULT_BASE_URI = "http://tripatha.org/ingest/";
    private static final Map<String, RDFFormat> FORMATS = Map.of(
            "application/n-triples", RDFFormat.NTRIPLES,
            "application/n-quads", RDFFormat.NQUADS,
            "text/turtle", RDFFormat.TURTLE,
            "application/trig", RDFFormat.TRIG,
            "application/rdf+xml", RDFFormat.RDFXML,
            "application/ld+json", RDFFormat.JSONLD);
    static final String ACCEPTED = String.join(", ",
            List.of("application/n-triples", "application/n-quads", "text/turtle",
                    "application/trig", "application/rdf+xml", "application/ld+json"));

    private final SparqlOperations operations;
    private final RyaProperties.Sparql settings;
    private final MetricsCollector metrics;
    private final AuditLogger audit;

    public DataIngestController(final SparqlOperations operations, final RyaProperties props,
            final MetricsCollector metrics, final AuditLogger audit) {
        this.operations = operations;
        this.settings = props.sparql();
        this.metrics = metrics;
        this.audit = audit;
    }

    @PostMapping(path = "/sparql/data", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> ingest(final HttpServletRequest request,
            @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.CONTENT_TYPE, required = false) final String contentType,
            @RequestHeader(value = HttpHeaders.CONTENT_ENCODING, required = false) final String contentEncoding)
            throws IOException {
        final RyaProperties.Sparql eff = ApiKeyPrincipal.effectiveSettings(request, settings);
        if (eff.readOnly()) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN,
                    settings.readOnly()
                            ? "This endpoint is configured as read-only (tripatha.sparql.read-only=true)"
                            : "This API key is configured as read-only");
        }
        final RDFFormat format = resolveFormat(contentType);
        if (format == null) {
            return ResponseEntity.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE)
                    .header(HttpHeaders.ACCEPT, ACCEPTED)
                    .contentType(MediaType.TEXT_PLAIN)
                    .body("Unsupported Content-Type. Supported RDF formats: " + ACCEPTED);
        }
        final boolean gzip;
        if (contentEncoding == null || contentEncoding.isBlank() || "identity".equalsIgnoreCase(contentEncoding.trim())) {
            gzip = false;
        } else if ("gzip".equalsIgnoreCase(contentEncoding.trim())) {
            gzip = true;
        } else {
            return ResponseEntity.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE)
                    .contentType(MediaType.TEXT_PLAIN)
                    .body("Unsupported Content-Encoding: " + contentEncoding + " (supported: gzip)");
        }

        final IRI graph = parseGraph(SparqlRequest.optional(params, "graph"));
        final String visibility = parseVisibility(SparqlRequest.optional(params, "visibility"), eff);
        final String base = parseBase(SparqlRequest.optional(params, "base"));

        final long t0 = System.nanoTime();
        String status = "error";
        long statements = 0;
        try (InputStream raw = request.getInputStream();
                InputStream in = gzip ? new GZIPInputStream(raw, 1 << 16) : raw) {
            statements = operations.ingest(in, format, base, graph, visibility);
            status = "ok";
            final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            return ResponseEntity.ok()
                    .contentType(MediaType.APPLICATION_JSON)
                    .body("{\"statements\":" + statements + ",\"elapsedMs\":" + elapsedMs + "}\n");
        } finally {
            final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            metrics.updateFinished(status);
            audit.record(request, "ingest", eff.authorizations(), status, null, elapsedMs,
                    "statements=" + statements + (graph != null ? " graph=" + graph : "")
                            + (visibility != null ? " visibility=" + visibility : ""));
        }
    }

    static RDFFormat resolveFormat(final String contentType) {
        if (contentType == null || contentType.isBlank()) {
            return null;
        }
        final int semi = contentType.indexOf(';');
        final String mime = (semi >= 0 ? contentType.substring(0, semi) : contentType).trim().toLowerCase();
        return FORMATS.get(mime);
    }

    static boolean isGzip(final String contentEncoding) {
        if (contentEncoding == null || contentEncoding.isBlank() || "identity".equalsIgnoreCase(contentEncoding.trim())) {
            return false;
        }
        if ("gzip".equalsIgnoreCase(contentEncoding.trim())) {
            return true;
        }
        throw new SparqlRequestException(HttpStatus.UNSUPPORTED_MEDIA_TYPE,
                "Unsupported Content-Encoding: " + contentEncoding + " (supported: gzip)");
    }

    static IRI parseGraph(final String graph) {
        if (graph == null) {
            return null;
        }
        if (graph.isBlank()) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Parameter 'graph' must be a valid IRI");
        }
        try {
            return SimpleValueFactory.getInstance().createIRI(graph.trim());
        } catch (final IllegalArgumentException e) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Invalid graph IRI: " + graph);
        }
    }

    static String parseVisibility(final String visibility, final RyaProperties.Sparql settings) {
        if (visibility == null) {
            final String def = settings.defaultVisibility();
            return def != null && !def.isBlank() ? def.trim() : null;
        }
        if (!settings.allowRequestVisibility()) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN,
                    "Per-request visibility is disabled (tripatha.sparql.allow-request-visibility)");
        }
        if (visibility.isBlank()) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Parameter 'visibility' must not be blank");
        }
        final String trimmed = visibility.trim();
        try {
            VisibilityExpression.parse(trimmed);
        } catch (final IllegalArgumentException e) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Invalid visibility expression: " + e.getMessage());
        }
        return trimmed;
    }

    static String parseBase(final String base) {
        if (base == null) {
            return DEFAULT_BASE_URI;
        }
        if (base.isBlank()) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Parameter 'base' must be a valid IRI");
        }
        try {
            return SimpleValueFactory.getInstance().createIRI(base.trim()).stringValue();
        } catch (final IllegalArgumentException e) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Invalid base IRI: " + base);
        }
    }
}
