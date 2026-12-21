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
package org.example;

import java.util.LinkedHashMap;
import java.util.Map;

import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.BooleanQuery;
import org.eclipse.rdf4j.query.GraphQuery;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.QueryResults;
import org.eclipse.rdf4j.query.TupleQuery;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.query.Update;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sparql.SPARQLRepository;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;

/**
 * Remote RDF4J 6.1 client connecting over HTTP to a standalone Tripatha instance using standard
 * {@link SPARQLRepository} (no Tripatha dependencies required on the client).
 *
 * <p>Demonstrates:
 * <ol>
 *   <li>Connecting with optional Bearer API-key / OIDC JWT authentication.</li>
 *   <li>SPARQL 1.2 {@code INSERT DATA} with named graphs, GeoSPARQL WKT, directional language
 *       strings, and RDF 1.2 reified/annotated provenance statements ({@code <<( s p o )>>}).</li>
 *   <li>Parameterized {@code SELECT} ({@link TupleQuery}), {@code ASK} ({@link BooleanQuery}),
 *       and {@code CONSTRUCT} ({@link GraphQuery}).</li>
 *   <li>Tripatha extensions: full-text {@code text:matches}, GeoSPARQL {@code geof:distance},
 *       and instant {@code stats:approxInstances} cardinality counts.</li>
 *   <li>Clean named-graph cleanup ({@code DROP SILENT GRAPH}) unless {@code --keep} is passed.</li>
 * </ol>
 *
 * <p>Run against a local standalone Tripatha server:
 * <pre>{@code
 * mvn -f examples/rdf4j-remote/pom.xml compile exec:java
 * # Or customize endpoint / auth / keep data:
 * TRIPATHA_URL=http://localhost:8080/sparql TRIPATHA_API_KEY=my-secret \
 *   mvn -f examples/rdf4j-remote/pom.xml exec:java -Dexec.args="--keep"
 * }</pre>
 */
public final class TripathaRemoteRdf4jExample {
    private static final String GRAPH = "urn:example:rdf4j-remote";

    public static void main(final String[] args) {
        String endpointUrl = envOr("TRIPATHA_URL", "http://localhost:8080/sparql");
        final String apiKey = System.getenv("TRIPATHA_API_KEY");
        final String auths = System.getenv("TRIPATHA_AUTHS");
        boolean keepData = false;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--url" -> endpointUrl = args[++i];
                case "--keep" -> keepData = true;
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i] + " (use --url URL [--keep])");
            }
        }

        // Optional per-request narrowing of visibility authorizations via query parameter.
        final String queryEndpoint = (auths != null && !auths.isBlank())
                ? endpointUrl + (endpointUrl.contains("?") ? "&" : "?") + "auths=" + auths
                : endpointUrl;

        final SPARQLRepository repo = new SPARQLRepository(queryEndpoint, endpointUrl);
        if (apiKey != null && !apiKey.isBlank()) {
            final Map<String, String> headers = new LinkedHashMap<>();
            headers.put("Authorization", "Bearer " + apiKey.trim());
            repo.setAdditionalHttpHeaders(headers);
        }
        repo.init();

        System.out.println("Connected via RDF4J SPARQLRepository to " + endpointUrl);
        final ValueFactory vf = SimpleValueFactory.getInstance();

        try (RepositoryConnection conn = repo.getConnection()) {
            // 1. Insert RDF 1.1 + RDF 1.2 data into an isolated named graph
            System.out.println("\n1. Inserting entities, WKT geometry, and RDF 1.2 provenance...");
            final String insertSparql = """
                    PREFIX ex:   <http://example.org/>
                    PREFIX rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
                    PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
                    PREFIX geo:  <http://www.opengis.net/ont/geosparql#>
                    PREFIX xsd:  <http://www.w3.org/2001/XMLSchema#>

                    INSERT DATA {
                      GRAPH <%s> {
                        ex:trieste a ex:Port ;
                          rdfs:label "Trieste"@it , "ترييستي"@ar--rtl ;
                          ex:description "Deep-water maritime port on the northern Adriatic Sea" ;
                          ex:capacityTEU 850000 ;
                          geo:asWKT "POINT(13.7768 45.6495)"^^geo:wktLiteral .

                        ex:venice a ex:Port ;
                          rdfs:label "Venice"@en ;
                          ex:description "Historic lagoon port on the Adriatic coast" ;
                          ex:capacityTEU 540000 ;
                          geo:asWKT "POINT(12.3155 45.4408)"^^geo:wktLiteral .

                        # RDF 1.2 reified claims with provenance annotations
                        ex:claim1 rdf:reifies <<( ex:trieste ex:railCorridor ex:balticAdriatic )>> ;
                          ex:source "EU TEN-T Corridor Report 2026" ;
                          ex:confidence "0.97"^^xsd:decimal .

                        ex:claim2 rdf:reifies <<( ex:venice ex:railCorridor ex:mediterranean )>> ;
                          ex:source "Port Authority Yearbook 2026" ;
                          ex:confidence "0.91"^^xsd:decimal .
                      }
                    }
                    """.formatted(GRAPH);
            final Update insert = conn.prepareUpdate(QueryLanguage.SPARQL, insertSparql);
            insert.execute();
            System.out.println("   Inserted into graph <" + GRAPH + ">.");

            // 2. Parameterized SPARQL 1.2 SELECT over RDF 1.2 triple terms
            System.out.println("\n2. Querying RDF 1.2 provenance (confidence >= 0.90)...");
            final String provSparql = """
                    PREFIX ex:  <http://example.org/>
                    PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
                    SELECT ?port ?corridor ?source ?confidence WHERE {
                      GRAPH <%s> {
                        ?reifier rdf:reifies ?triple ;
                                 ex:source ?source ;
                                 ex:confidence ?confidence .
                        FILTER(isTRIPLE(?triple) && ?confidence >= ?minConf)
                        BIND(SUBJECT(?triple) AS ?port)
                        BIND(OBJECT(?triple)  AS ?corridor)
                      }
                    }
                    ORDER BY DESC(?confidence)
                    """.formatted(GRAPH);
            final TupleQuery provQuery = conn.prepareTupleQuery(QueryLanguage.SPARQL, provSparql);
            provQuery.setBinding("minConf", vf.createLiteral("0.90", org.eclipse.rdf4j.model.vocabulary.XSD.DECIMAL));
            try (TupleQueryResult res = provQuery.evaluate()) {
                while (res.hasNext()) {
                    final BindingSet bs = res.next();
                    System.out.printf("   %s -> %s  (source=%s, conf=%s)%n",
                            bs.getValue("port"), bs.getValue("corridor"),
                            bs.getValue("source").stringValue(), bs.getValue("confidence").stringValue());
                }
            }

            // 3. Full-text (text:matches) + GeoSPARQL (geof:distance) hybrid query
            System.out.println("\n3. Hybrid full-text + GeoSPARQL radius search (within 150 km of Trieste)...");
            final String searchSparql = """
                    PREFIX ex:   <http://example.org/>
                    PREFIX text: <urn:tripatha:text#>
                    PREFIX geo:  <http://www.opengis.net/ont/geosparql#>
                    PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
                    PREFIX uom:  <http://www.opengis.net/def/uom/OGC/1.0/>
                    SELECT ?port ?desc WHERE {
                      GRAPH <%s> {
                        ?port a ex:Port ;
                              ex:description ?desc ;
                              geo:asWKT ?wkt .
                        FILTER(text:matches(?desc, "Adriatic"))
                        FILTER(geof:distance(?wkt, "POINT(13.7768 45.6495)"^^geo:wktLiteral, uom:metre) <= 150000)
                      }
                    }
                    ORDER BY ?port
                    """.formatted(GRAPH);
            try (TupleQueryResult res = conn.prepareTupleQuery(QueryLanguage.SPARQL, searchSparql).evaluate()) {
                while (res.hasNext()) {
                    final BindingSet bs = res.next();
                    System.out.printf("   %s: %s%n", bs.getValue("port"), bs.getValue("desc").stringValue());
                }
            }

            // 4. Boolean ASK + Graph CONSTRUCT (serialized to Turtle)
            final BooleanQuery ask = conn.prepareBooleanQuery(QueryLanguage.SPARQL,
                    "PREFIX ex: <http://example.org/> ASK { GRAPH <" + GRAPH + "> { ex:trieste a ex:Port } }");
            System.out.println("\n4. ASK ex:trieste a ex:Port -> " + ask.evaluate());

            System.out.println("\n5. CONSTRUCT summary graph (Turtle):");
            final GraphQuery construct = conn.prepareGraphQuery(QueryLanguage.SPARQL, """
                    PREFIX ex:   <http://example.org/>
                    PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
                    CONSTRUCT { ?port a ex:Port ; rdfs:label ?label ; ex:capacityTEU ?cap }
                    WHERE {
                      GRAPH <%s> {
                        ?port a ex:Port ; rdfs:label ?label ; ex:capacityTEU ?cap .
                      }
                    }
                    """.formatted(GRAPH));
            final Model constructed = QueryResults.asModel(construct.evaluate());
            Rio.write(constructed, System.out, RDFFormat.TURTLE);

            // 6. Instant approximate class counts (Tripatha stats:approxInstances)
            System.out.println("\n6. Instant approximate class counts (stats:approxInstances):");
            final String statsSparql = """
                    PREFIX stats: <urn:tripatha:stats#>
                    SELECT ?cls ?count WHERE { ?cls stats:approxInstances ?count }
                    ORDER BY DESC(?count) LIMIT 5
                    """;
            try (TupleQueryResult res = conn.prepareTupleQuery(QueryLanguage.SPARQL, statsSparql).evaluate()) {
                while (res.hasNext()) {
                    final BindingSet bs = res.next();
                    System.out.printf("   %s -> ~%s instances%n", bs.getValue("cls"), bs.getValue("count").stringValue());
                }
            }

            if (!keepData) {
                System.out.println("\n7. Cleaning up example graph <" + GRAPH + ">...");
                conn.prepareUpdate(QueryLanguage.SPARQL, "DROP SILENT GRAPH <" + GRAPH + ">").execute();
                System.out.println("   Done.");
            }
        } finally {
            repo.shutDown();
        }
    }

    private static String envOr(final String key, final String fallback) {
        final String v = System.getenv(key);
        return (v == null || v.isBlank()) ? fallback : v.trim();
    }
}
