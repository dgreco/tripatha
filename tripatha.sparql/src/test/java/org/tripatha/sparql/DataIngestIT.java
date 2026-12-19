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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.zip.GZIPOutputStream;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.tripatha.test.TestBackends;

/**
 * Integration tests for streaming bulk RDF ingest ({@code POST /sparql/data}): plain and gzipped
 * N-Triples, Turtle with {@code base=}, named {@code graph=}, visibility labels, RDF 1.2 triple
 * terms, and error responses.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DataIngestIT {
    private static final String PREFIX = "ingit" + UUID.randomUUID().toString().substring(0, 8) + "_";

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void store(final DynamicPropertyRegistry registry) {
        TestBackends.current().grantLabels("SECRET");
        TestBackends.current().endpointProperties().forEach((key, value) -> registry.add(key, () -> value));
        registry.add("tripatha.table-prefix", () -> PREFIX);
        registry.add("tripatha.sparql.authorizations", () -> "SECRET");
        registry.add("tripatha.sparql.allow-request-visibility", () -> "true");
    }

    @Test
    void streamsPlainAndGzippedNTriplesTurtleAndRdf12() throws Exception {
        final String baseUrl = "http://localhost:" + port;

        // 1. Plain N-Triples + RDF 1.2 triple term
        final String nt = """
                <urn:s1> <urn:p> "hello" .
                <urn:s2> <urn:p> "world" .
                <urn:c1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( <urn:s1> <urn:knows> <urn:s2> )>> .
                """;
        final HttpResponse<String> r1 = http.send(HttpRequest.newBuilder(URI.create(baseUrl + "/sparql/data"))
                .header("Content-Type", "application/n-triples")
                .POST(HttpRequest.BodyPublishers.ofString(nt))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, r1.statusCode(), r1.body());
        assertTrue(r1.body().contains("\"statements\":3"), r1.body());

        // 2. Gzipped N-Triples into a named graph with visibility label
        final StringBuilder gzPayload = new StringBuilder();
        for (int i = 0; i < 200; i++) {
            gzPayload.append("<urn:g").append(i).append("> <urn:idx> \"").append(i).append("\" .\n");
        }
        final ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(baos)) {
            gz.write(gzPayload.toString().getBytes(StandardCharsets.UTF_8));
        }
        final HttpResponse<String> r2 = http.send(HttpRequest.newBuilder(
                        URI.create(baseUrl + "/sparql/data?graph=urn:named&visibility=SECRET"))
                .header("Content-Type", "application/n-triples")
                .header("Content-Encoding", "gzip")
                .POST(HttpRequest.BodyPublishers.ofByteArray(baos.toByteArray()))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, r2.statusCode(), r2.body());
        assertTrue(r2.body().contains("\"statements\":200"), r2.body());

        // 3. Turtle with relative IRIs + base=
        final String ttl = "@prefix ex: <urn:ex:> .\n<item1> ex:label \"one\" .\n";
        final HttpResponse<String> r3 = http.send(HttpRequest.newBuilder(
                        URI.create(baseUrl + "/sparql/data?base=http://example.org/base/"))
                .header("Content-Type", "text/turtle")
                .POST(HttpRequest.BodyPublishers.ofString(ttl))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, r3.statusCode(), r3.body());
        assertTrue(r3.body().contains("\"statements\":1"), r3.body());

        // Verify queries see the ingested triples and enforce visibility
        assertEquals("200", count(baseUrl, "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <urn:named> { ?s <urn:idx> ?o } }", "SECRET"));
        assertEquals("0", count(baseUrl, "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <urn:named> { ?s <urn:idx> ?o } }", ""));
        assertEquals("1", count(baseUrl, "SELECT (COUNT(?o) AS ?n) WHERE { <http://example.org/base/item1> <urn:ex:label> ?o FILTER(?o = \"one\") }", ""));
        assertEquals("1", count(baseUrl,
                "SELECT (COUNT(*) AS ?n) WHERE { ?c <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( <urn:s1> <urn:knows> <urn:s2> )>> }", ""));
    }

    @Test
    void rejectsUnsupportedContentTypeAndMalformedRdf() throws Exception {
        final String baseUrl = "http://localhost:" + port;
        final HttpResponse<String> badType = http.send(HttpRequest.newBuilder(URI.create(baseUrl + "/sparql/data"))
                .header("Content-Type", "text/plain")
                .POST(HttpRequest.BodyPublishers.ofString("not rdf"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(415, badType.statusCode());

        final HttpResponse<String> badSyntax = http.send(HttpRequest.newBuilder(URI.create(baseUrl + "/sparql/data"))
                .header("Content-Type", "application/n-triples")
                .POST(HttpRequest.BodyPublishers.ofString("<urn:s> not-a-predicate .\n"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(400, badSyntax.statusCode());
    }

    private String queryRaw(final String baseUrl, final String query, final String auths) throws Exception {
        final String url = baseUrl + "/sparql" + (auths.isEmpty() ? "?auths=" : "?auths=" + auths);
        final HttpResponse<String> resp = http.send(HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/sparql-query")
                .header("Accept", "text/tab-separated-values")
                .POST(HttpRequest.BodyPublishers.ofString(query))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, resp.statusCode(), resp.body());
        return resp.body();
    }

    private String count(final String baseUrl, final String query, final String auths) throws Exception {
        final String body = queryRaw(baseUrl, query, auths);
        final String[] lines = body.trim().split("\n");
        final String val = lines[1].trim();
        final int quote = val.indexOf('\"');
        if (quote >= 0) {
            return val.substring(quote + 1, val.indexOf('\"', quote + 1));
        }
        return val;
    }
}
