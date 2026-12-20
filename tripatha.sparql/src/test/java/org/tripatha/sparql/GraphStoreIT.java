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

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.URLEncoder;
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
 * Integration tests for the W3C SPARQL 1.1 Graph Store HTTP Protocol ({@code /sparql/graph-store}).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GraphStoreIT {
    private static final String PREFIX = "gspit" + UUID.randomUUID().toString().substring(0, 8) + "_";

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
    void fullNamedGraphLifecyclePutGetPostHeadDeleteAndVisibility() throws Exception {
        final String base = "http://localhost:" + port + "/sparql/graph-store";
        final String g = "http://example.org/g/" + UUID.randomUUID();
        final String gParam = "?graph=" + URLEncoder.encode(g, StandardCharsets.UTF_8);

        // Missing named graph -> 404 on GET, HEAD, DELETE
        assertEquals(404, http.send(HttpRequest.newBuilder(URI.create(base + gParam)).GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(404, http.send(HttpRequest.newBuilder(URI.create(base + gParam))
                .method("HEAD", HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.discarding()).statusCode());
        assertEquals(404, http.send(HttpRequest.newBuilder(URI.create(base + gParam)).DELETE().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());

        // PUT Turtle into named graph
        final String ttl1 = "@prefix ex: <http://example.org/> .\nex:s1 ex:p \"v1\" .\n";
        final HttpResponse<String> put1 = http.send(HttpRequest.newBuilder(URI.create(base + gParam))
                .header("Content-Type", "text/turtle")
                .PUT(HttpRequest.BodyPublishers.ofString(ttl1))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, put1.statusCode(), put1.body());
        assertTrue(put1.body().contains("\"statements\":1"), put1.body());

        // HEAD now returns 200
        assertEquals(200, http.send(HttpRequest.newBuilder(URI.create(base + gParam))
                .method("HEAD", HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.discarding()).statusCode());

        // POST gzipped N-Triples appends to named graph with SECRET visibility
        final ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(baos)) {
            gz.write("<http://example.org/s2> <http://example.org/p> \"secret\" .\n".getBytes(StandardCharsets.UTF_8));
        }
        final HttpResponse<String> post = http.send(HttpRequest.newBuilder(URI.create(base + gParam + "&visibility=SECRET"))
                .header("Content-Type", "application/n-triples")
                .header("Content-Encoding", "gzip")
                .POST(HttpRequest.BodyPublishers.ofByteArray(baos.toByteArray()))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, post.statusCode(), post.body());
        assertTrue(post.body().contains("\"statements\":1"), post.body());

        // GET with Accept: application/n-triples and auths=SECRET sees both triples
        final HttpResponse<String> getAll = http.send(HttpRequest.newBuilder(URI.create(base + gParam + "&auths=SECRET"))
                .header("Accept", "application/n-triples")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, getAll.statusCode(), getAll.body());
        assertTrue(getAll.body().contains("\"v1\""), getAll.body());
        assertTrue(getAll.body().contains("\"secret\""), getAll.body());

        // GET with empty auths hides SECRET triple
        final HttpResponse<String> getPublic = http.send(HttpRequest.newBuilder(URI.create(base + gParam + "&auths="))
                .header("Accept", "application/n-triples")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, getPublic.statusCode(), getPublic.body());
        assertTrue(getPublic.body().contains("\"v1\""), getPublic.body());
        assertFalse(getPublic.body().contains("\"secret\""), getPublic.body());

        // PUT replaces entire graph (removes v1 and secret, writes v2)
        final HttpResponse<String> put2 = http.send(HttpRequest.newBuilder(URI.create(base + gParam))
                .header("Content-Type", "application/n-triples")
                .PUT(HttpRequest.BodyPublishers.ofString("<http://example.org/s3> <http://example.org/p> \"v2\" .\n"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, put2.statusCode(), put2.body());
        final HttpResponse<String> getAfterPut = http.send(HttpRequest.newBuilder(URI.create(base + gParam))
                .header("Accept", "text/turtle")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, getAfterPut.statusCode(), getAfterPut.body());
        assertTrue(getAfterPut.body().contains("\"v2\""), getAfterPut.body());
        assertFalse(getAfterPut.body().contains("\"v1\""), getAfterPut.body());

        // DELETE clears the graph -> 204, subsequent GET -> 404
        assertEquals(204, http.send(HttpRequest.newBuilder(URI.create(base + gParam)).DELETE().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(404, http.send(HttpRequest.newBuilder(URI.create(base + gParam)).GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
    }

    @Test
    void defaultGraphAndErrorResponses() throws Exception {
        final String base = "http://localhost:" + port + "/sparql/graph-store";

        // Default graph GET returns 200 even when empty
        assertEquals(200, http.send(HttpRequest.newBuilder(URI.create(base + "?default"))
                .header("Accept", "text/turtle").GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());

        // PUT + GET + DELETE on ?default
        final HttpResponse<String> put = http.send(HttpRequest.newBuilder(URI.create(base + "?default"))
                .header("Content-Type", "application/n-triples")
                .PUT(HttpRequest.BodyPublishers.ofString("<http://example.org/d1> <http://example.org/p> \"def\" .\n"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, put.statusCode(), put.body());
        final HttpResponse<String> get = http.send(HttpRequest.newBuilder(URI.create(base + "?default"))
                .header("Accept", "application/n-triples").GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, get.statusCode(), get.body());
        assertTrue(get.body().contains("\"def\""), get.body());
        assertEquals(204, http.send(HttpRequest.newBuilder(URI.create(base + "?default")).DELETE().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());

        // Missing both ?default and ?graph -> 400
        assertEquals(400, http.send(HttpRequest.newBuilder(URI.create(base)).GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        // Both ?default and ?graph -> 400
        assertEquals(400, http.send(HttpRequest.newBuilder(URI.create(base + "?default&graph=urn:g")).GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        // Unsupported Accept -> 406
        assertEquals(406, http.send(HttpRequest.newBuilder(URI.create(base + "?default"))
                .header("Accept", "image/png").GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        // Unsupported Content-Type -> 415
        assertEquals(415, http.send(HttpRequest.newBuilder(URI.create(base + "?default"))
                .header("Content-Type", "text/plain")
                .POST(HttpRequest.BodyPublishers.ofString("nope")).build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
    }
}
