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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.tripatha.test.TestBackends;

/** The query page and every file it loads are served by the endpoint itself. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class SparqlUiIT {
    private static final String PREFIX = "sparqlui" + UUID.randomUUID().toString().substring(0, 8) + "_";

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void store(final DynamicPropertyRegistry registry) {
        // The backend of -Dtripatha.test.backend, reached as the test account.
        TestBackends.current().endpointProperties().forEach((key, value) -> registry.add(key, () -> value));
        registry.add("tripatha.table-prefix", () -> PREFIX);
    }

    private HttpResponse<String> get(final String path, final String accept) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).header("Accept", accept)
                .GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void theQueryPageIsTheHomePage() throws Exception {
        final HttpResponse<String> page = get("/", "text/html");
        assertEquals(200, page.statusCode());
        assertTrue(page.body().contains("<title>Tripatha SPARQL</title>"), page.body());
        assertTrue(page.body().contains("vendor/yasgui/yasgui.min.js"));
        assertFalse(page.body().contains("tripatha-examples"), page.body());

        final HttpResponse<String> cfg = get("/ui/config", "application/json");
        assertEquals(200, cfg.statusCode());
        assertFalse(cfg.body().contains("examples"), cfg.body());
    }

    @Test
    void everyAssetIsServed() throws Exception {
        final Map<String, String> assets = Map.ofEntries(
                Map.entry("/vendor/yasgui/yasgui.min.js", "javascript"),
                Map.entry("/vendor/yasgui/yasgui.min.css", "text/css"),
                Map.entry("/vendor/leaflet/leaflet.js", "javascript"),
                Map.entry("/vendor/leaflet/leaflet.css", "text/css"),
                Map.entry("/vendor/leaflet/images/marker-icon.png", "image/png"),
                Map.entry("/vendor/yasgui-chart-plugin/yasgui-chart-plugin.min.js", "javascript"),
                Map.entry("/vendor/yasgui-chart-plugin/yasgui-chart-plugin.min.css", "text/css"),
                Map.entry("/ui/tripatha-sparql12.js", "javascript"),
                Map.entry("/ui/wkt.js", "javascript"),
                Map.entry("/ui/tripatha-map.js", "javascript"),
                Map.entry("/ui/tripatha-graph.js", "javascript"),
                Map.entry("/ui/tripatha-trace.js", "javascript"),
                Map.entry("/ui/tripatha-ui.js", "javascript"),
                Map.entry("/ui/tripatha-ui.css", "text/css"),
                Map.entry("/ui/favicon.svg", "image/svg+xml"),
                Map.entry("/ui/tripatha-mark.svg", "image/svg+xml"),
                Map.entry("/docs", "text/html"),
                Map.entry("/docs.html", "text/html"),
                Map.entry("/vendor/THIRD-PARTY-NOTICES.txt", "text/plain"));
        for (final Map.Entry<String, String> asset : assets.entrySet()) {
            final HttpResponse<String> r = get(asset.getKey(), "*/*");
            assertEquals(200, r.statusCode(), asset.getKey());
            assertTrue(r.headers().firstValue("Content-Type").orElse("").contains(asset.getValue()),
                    asset.getKey() + ": " + r.headers().firstValue("Content-Type"));
            assertTrue(!r.body().isEmpty(), asset.getKey());
        }
    }

    @Test
    void theEndpointStillAnswersQueries() throws Exception {
        final HttpResponse<String> r = get("/sparql?query=ASK%7B%7D", "application/sparql-results+json");
        assertEquals(200, r.statusCode());
    }

    private HttpResponse<String> postSparql(final String body, final String contentType, final String accept)
            throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/sparql"))
                .header("Content-Type", contentType)
                .header("Accept", accept)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void graphExplorerRdf12NavigationQueriesWork() throws Exception {
        final String load = """
                PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
                PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
                INSERT DATA {
                  <urn:ex:colosseum> <urn:ex:builtBy> <urn:ex:vespasian> ~ <urn:ex:claim1>
                    {| <urn:ex:source> <urn:ex:suetonius> ; <urn:ex:certainty> 0.9 |} .
                  <urn:ex:pantheon> <urn:ex:builtBy> <urn:ex:agrippa>
                    {| <urn:ex:certainty> 0.4 |} .
                  <urn:ex:claim2> rdf:reifies <<( <urn:ex:tacitus> <urn:ex:reported> <<( <urn:ex:colosseum> <urn:ex:builtBy> <urn:ex:vespasian> )>> )>> ;
                    <urn:ex:certainty> 0.95 .
                  <urn:ex:colosseum> rdfs:label "الكولوسيوم"@ar--rtl .
                }
                """;
        assertEquals(204, postSparql(load, "application/sparql-update", "*/*").statusCode());

        // 1. Predicate summary (right-click "Expand by predicate..." submenu)
        final HttpResponse<String> predSum = postSparql("""
                SELECT ?dir ?p (COUNT(*) AS ?count) WHERE {
                  { <urn:ex:colosseum> ?p ?o . BIND("out" AS ?dir) }
                  UNION
                  { ?s ?p <urn:ex:colosseum> . BIND("in" AS ?dir) }
                } GROUP BY ?dir ?p ORDER BY DESC(?count) LIMIT 30
                """, "application/sparql-query", "application/sparql-results+json");
        assertEquals(200, predSum.statusCode(), predSum.body());
        assertTrue(predSum.body().contains("urn:ex:builtBy"), predSum.body());

        // 2. Node RDF 1.2 annotations expansion (indexed triple-term lookup + reifier annotations)
        final HttpResponse<String> nodeAnn = postSparql("""
                SELECT ?r ?t ?ap ?ao WHERE {
                  {
                    ?r <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( <urn:ex:colosseum> ?p1 ?o1 )>> .
                    BIND(TRIPLE(<urn:ex:colosseum>, ?p1, ?o1) AS ?t)
                  } UNION {
                    ?r <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( ?s2 ?p2 <urn:ex:colosseum> )>> .
                    BIND(TRIPLE(?s2, ?p2, <urn:ex:colosseum>) AS ?t)
                  } UNION {
                    <urn:ex:colosseum> <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> ?t .
                    BIND(<urn:ex:colosseum> AS ?r)
                  }
                  OPTIONAL { ?r ?ap ?ao . FILTER(?ap != <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies>) }
                } LIMIT 50
                """, "application/sparql-query", "application/sparql-results+json");
        assertEquals(200, nodeAnn.statusCode(), nodeAnn.body());
        assertTrue(nodeAnn.body().contains("urn:ex:claim1"), nodeAnn.body());
        assertTrue(nodeAnn.body().contains("urn:ex:suetonius"), nodeAnn.body());
        assertTrue(nodeAnn.body().contains("\"triple\""), nodeAnn.body());

        // 3. Edge RDF 1.2 annotations expansion
        final HttpResponse<String> edgeAnn = postSparql("""
                SELECT ?r ?ap ?ao WHERE {
                  ?r <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( <urn:ex:pantheon> <urn:ex:builtBy> <urn:ex:agrippa> )>> .
                  OPTIONAL { ?r ?ap ?ao . FILTER(?ap != <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies>) }
                } LIMIT 50
                """, "application/sparql-query", "application/sparql-results+json");
        assertEquals(200, edgeAnn.statusCode(), edgeAnn.body());
        assertTrue(edgeAnn.body().contains("\"bnode\""), edgeAnn.body());
        assertTrue(edgeAnn.body().contains("0.4"), edgeAnn.body());

        // 4. ASK asserted check on asserted vs unasserted nested triple term
        final HttpResponse<String> askYes = postSparql(
                "ASK { <urn:ex:colosseum> <urn:ex:builtBy> <urn:ex:vespasian> }",
                "application/sparql-query", "application/sparql-results+json");
        assertEquals(200, askYes.statusCode());
        assertTrue(askYes.body().contains("true"), askYes.body());

        final HttpResponse<String> askNo = postSparql(
                "ASK { <urn:ex:tacitus> <urn:ex:reported> <<( <urn:ex:colosseum> <urn:ex:builtBy> <urn:ex:vespasian> )>> }",
                "application/sparql-query", "application/sparql-results+json");
        assertEquals(200, askNo.statusCode());
        assertTrue(askNo.body().contains("false"), askNo.body());

        // 5. Directional language-tag literal reverse lookup (?s ?p "الكولوسيوم"@ar--rtl)
        final HttpResponse<String> dirIn = postSparql(
                "SELECT ?s ?p WHERE { ?s ?p \"الكولوسيوم\"@ar--rtl } LIMIT 50",
                "application/sparql-query", "application/sparql-results+json");
        assertEquals(200, dirIn.statusCode(), dirIn.body());
        assertTrue(dirIn.body().contains("urn:ex:colosseum"), dirIn.body());

        // 6. Blank-node reifier expansion via Tripatha's skolemized bnode IRI
        final java.util.regex.Matcher bnodeMatcher = java.util.regex.Pattern
                .compile("\"type\"\\s*:\\s*\"bnode\"\\s*,\\s*\"value\"\\s*:\\s*\"([^\"]+)\"")
                .matcher(edgeAnn.body());
        assertTrue(bnodeMatcher.find(), "Expected blank-node reifier in: " + edgeAnn.body());
        final String bnodeId = bnodeMatcher.group(1);
        final HttpResponse<String> bnodeOut = postSparql(
                "SELECT ?p ?o WHERE { <urn:tripatha/bnode/2012/07#" + bnodeId + "> ?p ?o } LIMIT 50",
                "application/sparql-query", "application/sparql-results+json");
        assertEquals(200, bnodeOut.statusCode(), bnodeOut.body());
        assertTrue(bnodeOut.body().contains("urn:ex:certainty"), bnodeOut.body());
        assertTrue(bnodeOut.body().contains("\"triple\""), bnodeOut.body());
    }
}
