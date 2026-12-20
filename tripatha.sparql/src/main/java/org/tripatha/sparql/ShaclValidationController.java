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
import org.eclipse.rdf4j.rio.Rio;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * SHACL validation endpoint ({@code POST /sparql/validate}).
 *
 * <p>Accepts a SHACL shapes graph in the request body (Turtle, N-Triples, N-Quads, TriG, RDF/XML,
 * or JSON-LD; plain or {@code Content-Encoding: gzip}) and validates visible store statements
 * (all graphs by default, or scoped with {@code ?default} or {@code ?graph=<iri>}). Returns the
 * W3C {@code sh:ValidationReport} in the negotiated RDF format with response header
 * {@code X-SHACL-Conforms: true|false}.
 */
@RestController
public class ShaclValidationController {
    private static final ContentNegotiation<RDFFormat> REPORT_FORMATS = new ContentNegotiation<>(List.of(
            RDFFormat.TURTLE, RDFFormat.NTRIPLES, RDFFormat.JSONLD, RDFFormat.RDFXML, RDFFormat.NQUADS, RDFFormat.TRIG));

    private final SparqlOperations operations;
    private final RyaProperties.Sparql settings;
    private final MetricsCollector metrics;
    private final AuditLogger audit;

    public ShaclValidationController(final SparqlOperations operations, final RyaProperties props,
            final MetricsCollector metrics, final AuditLogger audit) {
        this.operations = operations;
        this.settings = props.sparql();
        this.metrics = metrics;
        this.audit = audit;
    }

    @PostMapping("/sparql/validate")
    public void validate(final HttpServletRequest request,
            @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.CONTENT_TYPE, required = false) final String contentType,
            @RequestHeader(value = HttpHeaders.CONTENT_ENCODING, required = false) final String contentEncoding,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept,
            final HttpServletResponse response) throws IOException {
        final RDFFormat shapesFormat = DataIngestController.resolveFormat(contentType);
        if (shapesFormat == null) {
            response.setStatus(HttpStatus.UNSUPPORTED_MEDIA_TYPE.value());
            response.setHeader(HttpHeaders.ACCEPT, DataIngestController.ACCEPTED);
            response.setContentType(MediaType.TEXT_PLAIN_VALUE);
            response.getWriter().write("Unsupported Content-Type. Supported RDF formats: " + DataIngestController.ACCEPTED);
            return;
        }
        final boolean gzip = DataIngestController.isGzip(contentEncoding);
        final boolean hasDefault = params.containsKey("default");
        final boolean hasGraph = params.containsKey("graph");
        if (hasDefault && hasGraph) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Specify at most one of 'default' or 'graph=<iri>'");
        }
        final RyaProperties.Sparql eff = ApiKeyPrincipal.effectiveSettings(request, settings);
        final IRI graph = hasGraph ? DataIngestController.parseGraph(SparqlRequest.single(params, "graph")) : null;
        final String base = DataIngestController.parseBase(SparqlRequest.optional(params, "base"));
        final var selected = REPORT_FORMATS.choose(accept);
        final SparqlRequest req = SparqlRequest.parse(params, eff, false);

        final long t0 = System.nanoTime();
        metrics.queryStarted();
        String status = "error";
        Boolean conforms = null;
        try (InputStream raw = request.getInputStream();
                InputStream in = gzip ? new GZIPInputStream(raw, 1 << 16) : raw) {
            final SparqlOperations.ShaclReport report = operations.validateShacl(in, shapesFormat, base, graph, hasDefault, req);
            status = "ok";
            conforms = report.conforms();
            response.setHeader("X-SHACL-Conforms", Boolean.toString(report.conforms()));
            response.setContentType(selected.type().toString());
            Rio.write(report.reportModel(), response.getOutputStream(), selected.format());
            response.flushBuffer();
        } finally {
            final long elapsedNanos = System.nanoTime() - t0;
            metrics.queryFinished(status, elapsedNanos);
            audit.record(request, "validate", req.authorizations(), status, null, elapsedNanos / 1_000_000L,
                    "conforms=" + conforms + (graph != null ? " graph=" + graph : (hasDefault ? " graph=default" : "")));
        }
    }
}
