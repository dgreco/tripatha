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
import java.util.List;
import java.util.Set;

import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.LinkedHashModel;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.springframework.http.HttpHeaders;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * W3C SPARQL 1.1 Service Description endpoint ({@code GET /sparql/service-description} and
 * content-negotiated {@code GET /sparql} without {@code query} when an RDF media type is requested).
 */
@RestController
public class ServiceDescriptionController {
    private static final String SD = "http://www.w3.org/ns/sparql-service-description#";
    private static final String FMT = "http://www.w3.org/ns/formats/";
    private static final String TRIPATHA = "urn:tripatha:feature#";
    private static final int MAX_LISTED_GRAPHS = 100;

    private static final ContentNegotiation<RDFFormat> RDF_FORMATS = new ContentNegotiation<>(List.of(
            RDFFormat.TURTLE, RDFFormat.JSONLD, RDFFormat.RDFXML, RDFFormat.NTRIPLES, RDFFormat.TRIG, RDFFormat.NQUADS));
    private static final Set<String> EXPLICIT_RDF_MIMES = Set.of(
            "text/turtle", "application/rdf+xml", "application/ld+json",
            "application/n-triples", "application/trig", "application/n-quads");

    private final SparqlOperations operations;
    private final RyaProperties props;

    public ServiceDescriptionController(final SparqlOperations operations, final RyaProperties props) {
        this.operations = operations;
        this.props = props;
    }

    /** Returns true when {@code Accept} explicitly asks for an RDF serialization (not {@code * / *} or empty). */
    static boolean wantsRdf(final String accept) {
        if (accept == null || accept.isBlank()) {
            return false;
        }
        final String lower = accept.toLowerCase();
        for (final String mime : EXPLICIT_RDF_MIMES) {
            if (lower.contains(mime)) {
                return true;
            }
        }
        return false;
    }

    @GetMapping("/sparql/service-description")
    public void describe(final HttpServletRequest request,
            @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept,
            final HttpServletResponse response) throws IOException {
        write(request, params, accept, response);
    }

    void write(final HttpServletRequest request, final MultiValueMap<String, String> params, final String accept,
            final HttpServletResponse response) throws IOException {
        final var selected = RDF_FORMATS.choose(accept);
        final RyaProperties.Sparql eff = ApiKeyPrincipal.effectiveSettings(request, props.sparql());
        final SparqlRequest req = SparqlRequest.parse(params, eff, false);
        final List<IRI> graphs = operations.namedGraphs(req, MAX_LISTED_GRAPHS);

        final ValueFactory vf = SimpleValueFactory.getInstance();
        final Model m = new LinkedHashModel();
        m.setNamespace("sd", SD);
        m.setNamespace("formats", FMT);
        m.setNamespace("tripatha", TRIPATHA);

        final String endpointUrl = endpointUrl(request);
        final BNode service = vf.createBNode();
        m.add(service, RDF.TYPE, vf.createIRI(SD, "Service"));
        m.add(service, vf.createIRI(SD, "endpoint"), vf.createIRI(endpointUrl));
        m.add(service, vf.createIRI(SD, "supportedLanguage"), vf.createIRI(SD, "SPARQL11Query"));
        if (!eff.readOnly()) {
            m.add(service, vf.createIRI(SD, "supportedLanguage"), vf.createIRI(SD, "SPARQL11Update"));
        }

        // Standard and Tripatha capabilities
        m.add(service, vf.createIRI(SD, "feature"), vf.createIRI(SD, "UnionDefaultGraph"));
        m.add(service, vf.createIRI(SD, "feature"), vf.createIRI(SD, "EmptyGraphs"));
        if (props.sparql().allowFederation()) {
            m.add(service, vf.createIRI(SD, "feature"), vf.createIRI(SD, "BasicFederatedQuery"));
        }
        m.add(service, vf.createIRI(SD, "feature"), vf.createIRI(TRIPATHA, "SPARQL12"));
        m.add(service, vf.createIRI(SD, "feature"), vf.createIRI(TRIPATHA, "GraphStoreProtocol"));
        m.add(service, vf.createIRI(SD, "feature"), vf.createIRI(TRIPATHA, "ShaclValidation"));
        if (props.inference()) {
            m.add(service, vf.createIRI(SD, "feature"), vf.createIRI(TRIPATHA, "Inference"));
        }
        if (props.entityIndex()) {
            m.add(service, vf.createIRI(SD, "feature"), vf.createIRI(TRIPATHA, "EntityIndex"));
        }
        if (props.textIndex()) {
            m.add(service, vf.createIRI(SD, "feature"), vf.createIRI(TRIPATHA, "TextIndex"));
        }
        if (props.geoIndex()) {
            m.add(service, vf.createIRI(SD, "feature"), vf.createIRI(TRIPATHA, "GeoIndex"));
        }

        for (final String fmt : List.of("SPARQL_Results_JSON", "SPARQL_Results_XML", "SPARQL_Results_CSV",
                "SPARQL_Results_TSV", "Turtle", "N-Triples", "N-Quads", "TriG", "RDF_XML", "JSON-LD")) {
            m.add(service, vf.createIRI(SD, "resultFormat"), vf.createIRI(FMT, fmt));
        }

        final BNode dataset = vf.createBNode();
        final BNode defaultGraph = vf.createBNode();
        m.add(service, vf.createIRI(SD, "defaultDataset"), dataset);
        m.add(dataset, RDF.TYPE, vf.createIRI(SD, "Dataset"));
        m.add(dataset, vf.createIRI(SD, "defaultGraph"), defaultGraph);
        m.add(defaultGraph, RDF.TYPE, vf.createIRI(SD, "Graph"));
        for (final IRI g : graphs) {
            final BNode ng = vf.createBNode();
            m.add(dataset, vf.createIRI(SD, "namedGraph"), ng);
            m.add(ng, RDF.TYPE, vf.createIRI(SD, "NamedGraph"));
            m.add(ng, vf.createIRI(SD, "name"), g);
        }

        response.setContentType(selected.type().toString());
        Rio.write(m, response.getOutputStream(), selected.format());
        response.flushBuffer();
    }

    private static String endpointUrl(final HttpServletRequest request) {
        final String scheme = request.getScheme();
        final String host = request.getServerName();
        final int port = request.getServerPort();
        final boolean defaultPort = ("http".equals(scheme) && port == 80) || ("https".equals(scheme) && port == 443);
        return scheme + "://" + host + (defaultPort ? "" : ":" + port) + "/sparql";
    }
}
