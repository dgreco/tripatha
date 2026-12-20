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
import java.util.zip.GZIPInputStream;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * W3C SPARQL 1.1 Graph Store HTTP Protocol endpoint ({@code /sparql/graph-store}).
 *
 * <p>Supports indirect graph identification via mutually exclusive {@code ?default} or
 * {@code ?graph=<iri>} query parameters:
 * <ul>
 *   <li>{@code GET} / {@code HEAD}: stream the target graph in the negotiated RDF format
 *       (Turtle, N-Triples, N-Quads, JSON-LD, RDF/XML, TriG), respecting {@code auths=}.</li>
 *   <li>{@code POST}: append streaming RDF payload (plain or {@code Content-Encoding: gzip}) into
 *       the target graph.</li>
 *   <li>{@code PUT}: replace the target graph with the streaming RDF payload.</li>
 *   <li>{@code DELETE}: clear the target graph ({@code 204 No Content}, or {@code 404} when a
 *       named graph has no visible statements).</li>
 * </ul>
 */
@RestController
@RequestMapping("/sparql/graph-store")
public class GraphStoreController {
    private static final ContentNegotiation<RDFFormat> GRAPH_FORMATS = new ContentNegotiation<>(List.of(
            RDFFormat.TURTLE, RDFFormat.NTRIPLES, RDFFormat.NQUADS, RDFFormat.JSONLD, RDFFormat.RDFXML, RDFFormat.TRIG));

    private final SparqlOperations operations;
    private final RyaProperties.Sparql settings;
    private final MetricsCollector metrics;

    public GraphStoreController(final SparqlOperations operations, final RyaProperties props,
            final MetricsCollector metrics) {
        this.operations = operations;
        this.settings = props.sparql();
        this.metrics = metrics;
    }

    @GetMapping
    public void get(@RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept,
            final HttpServletResponse response) throws IOException {
        final IRI graph = targetGraph(params);
        final var selected = GRAPH_FORMATS.choose(accept);
        final SparqlRequest req = SparqlRequest.parse(params, settings, false);
        final long t0 = System.nanoTime();
        metrics.queryStarted();
        String status = "error";
        try {
            if (!operations.exportGraph(graph, req, selected, response)) {
                status = "not_found";
                response.sendError(HttpServletResponse.SC_NOT_FOUND, "Graph not found: " + graph);
                return;
            }
            status = "ok";
        } finally {
            metrics.queryFinished(status, System.nanoTime() - t0);
        }
    }

    @RequestMapping(method = RequestMethod.HEAD)
    public ResponseEntity<Void> head(@RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept) {
        final IRI graph = targetGraph(params);
        final var selected = GRAPH_FORMATS.choose(accept);
        final SparqlRequest req = SparqlRequest.parse(params, settings, false);
        if (!operations.graphExists(graph, req)) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok().contentType(selected.type()).build();
    }

    @PostMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> post(final HttpServletRequest request,
            @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.CONTENT_TYPE, required = false) final String contentType,
            @RequestHeader(value = HttpHeaders.CONTENT_ENCODING, required = false) final String contentEncoding)
            throws IOException {
        return writeGraph(request, params, contentType, contentEncoding, false);
    }

    @PutMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> put(final HttpServletRequest request,
            @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.CONTENT_TYPE, required = false) final String contentType,
            @RequestHeader(value = HttpHeaders.CONTENT_ENCODING, required = false) final String contentEncoding)
            throws IOException {
        return writeGraph(request, params, contentType, contentEncoding, true);
    }

    @DeleteMapping
    public ResponseEntity<Void> delete(@RequestParam final MultiValueMap<String, String> params) {
        if (settings.readOnly()) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN,
                    "This endpoint is configured as read-only (tripatha.sparql.read-only=true)");
        }
        final IRI graph = targetGraph(params);
        final SparqlRequest req = SparqlRequest.parse(params, settings, true);
        String status = "error";
        try {
            if (!operations.dropGraph(graph, req)) {
                status = "not_found";
                return ResponseEntity.notFound().build();
            }
            status = "ok";
            return ResponseEntity.noContent().build();
        } finally {
            metrics.updateFinished(status);
        }
    }

    private ResponseEntity<String> writeGraph(final HttpServletRequest request,
            final MultiValueMap<String, String> params, final String contentType, final String contentEncoding,
            final boolean replace) throws IOException {
        if (settings.readOnly()) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN,
                    "This endpoint is configured as read-only (tripatha.sparql.read-only=true)");
        }
        final IRI graph = targetGraph(params);
        final RDFFormat format = DataIngestController.resolveFormat(contentType);
        if (format == null) {
            return ResponseEntity.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE)
                    .header(HttpHeaders.ACCEPT, DataIngestController.ACCEPTED)
                    .contentType(MediaType.TEXT_PLAIN)
                    .body("Unsupported Content-Type. Supported RDF formats: " + DataIngestController.ACCEPTED);
        }
        final boolean gzip = DataIngestController.isGzip(contentEncoding);
        final String visibility = DataIngestController.parseVisibility(SparqlRequest.optional(params, "visibility"), settings);
        final String base = DataIngestController.parseBase(SparqlRequest.optional(params, "base"));
        final SparqlRequest req = SparqlRequest.parse(params, settings, true);

        final long t0 = System.nanoTime();
        String status = "error";
        try (InputStream raw = request.getInputStream();
                InputStream in = gzip ? new GZIPInputStream(raw, 1 << 16) : raw) {
            final long statements = replace
                    ? operations.replaceGraph(graph, in, format, base, visibility, req)
                    : operations.ingest(in, format, base, graph, true, visibility);
            status = "ok";
            final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            return ResponseEntity.ok()
                    .contentType(MediaType.APPLICATION_JSON)
                    .body("{\"statements\":" + statements + ",\"elapsedMs\":" + elapsedMs + "}\n");
        } finally {
            metrics.updateFinished(status);
        }
    }

    /** Parses W3C GSP target graph: {@code ?default} returns {@code null}, {@code ?graph=<iri>} returns that IRI. */
    private static IRI targetGraph(final MultiValueMap<String, String> params) {
        final boolean hasDefault = params.containsKey("default");
        final boolean hasGraph = params.containsKey("graph");
        if (hasDefault == hasGraph) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST,
                    "Specify exactly one of 'default' or 'graph=<iri>'");
        }
        if (hasDefault) {
            return null;
        }
        return DataIngestController.parseGraph(SparqlRequest.single(params, "graph"));
    }
}
