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

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.tripatha.test.TestBackends;

/**
 * Integration tests for production endpoint hardening: API-key auth ({@code tripatha.sparql.api-key}),
 * read-only mode ({@code tripatha.sparql.read-only}), and CORS ({@code tripatha.sparql.cors-allowed-origins}).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class EndpointHardeningIT {
    private static final String PREFIX = "hrdit" + UUID.randomUUID().toString().substring(0, 8) + "_";
    private static final String KEY = "tripatha-secret-key-42";

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void store(final DynamicPropertyRegistry registry) {
        TestBackends.current().endpointProperties().forEach((key, value) -> registry.add(key, () -> value));
        registry.add("tripatha.table-prefix", () -> PREFIX);
        registry.add("tripatha.sparql.read-only", () -> "true");
        registry.add("tripatha.sparql.api-key", () -> KEY);
        registry.add("tripatha.sparql.cors-allowed-origins", () -> "https://app.example.org");
    }

    @Test
    void enforcesApiKeyReadOnlyModeAndCors() throws Exception {
        final String base = "http://localhost:" + port;

        // /metrics remains scrapable without API key
        assertEquals(200, http.send(HttpRequest.newBuilder(URI.create(base + "/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());

        // Missing or wrong API key -> 401
        assertEquals(401, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql?query=ASK%20%7B%7D")).GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(401, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql?query=ASK%20%7B%7D"))
                .header("Authorization", "Bearer wrong").GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());

        // Valid Bearer token -> 200 on read query + CORS origin echoed
        final HttpResponse<String> okBearer = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql?query=ASK%20%7B%7D"))
                .header("Authorization", "Bearer " + KEY)
                .header("Origin", "https://app.example.org")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, okBearer.statusCode(), okBearer.body());
        assertEquals("https://app.example.org", okBearer.headers().firstValue("Access-Control-Allow-Origin").orElse(""));

        // Valid X-API-Key header -> 200 on read query
        assertEquals(200, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql?query=ASK%20%7B%7D"))
                .header("X-API-Key", KEY).GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());

        // Read-only rejects SPARQL UPDATE, /sparql/data, and /sparql/graph-store writes with 403
        assertEquals(403, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("Authorization", "Bearer " + KEY)
                .header("Content-Type", "application/sparql-update")
                .POST(HttpRequest.BodyPublishers.ofString("INSERT DATA { <urn:s> <urn:p> \"o\" }"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(403, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/data"))
                .header("X-API-Key", KEY)
                .header("Content-Type", "application/n-triples")
                .POST(HttpRequest.BodyPublishers.ofString("<urn:s> <urn:p> \"o\" .\n"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(403, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/graph-store?default"))
                .header("X-API-Key", KEY)
                .header("Content-Type", "application/n-triples")
                .PUT(HttpRequest.BodyPublishers.ofString("<urn:s> <urn:p> \"o\" .\n"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(403, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/graph-store?default"))
                .header("X-API-Key", KEY).DELETE().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        // Disabled backup-dir -> 403
        assertEquals(403, http.send(HttpRequest.newBuilder(URI.create(base + "/admin/backup"))
                .header("X-API-Key", KEY).POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
    }

    /** The query UI's trace panel reads the stream and cancels with the key in X-API-Key (tripatha-trace.js). */
    @Test
    void traceStreamAndCancelNeedTheApiKey() throws Exception {
        final String base = "http://localhost:" + port;
        final String id = "0123456789abcdef0123456789abcdef";

        assertEquals(401, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/trace/" + id))
                .header("Accept", "text/event-stream").GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(401, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/cancel/" + id))
                .POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());

        // With the key the stream is served: the events of a traced request wait for it
        assertEquals(200, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql?query=ASK%20%7B%7D&trace=" + id))
                .header("X-API-Key", KEY).GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        final HttpResponse<String> stream = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/trace/" + id))
                .header("X-API-Key", KEY).header("Accept", "text/event-stream").GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, stream.statusCode());
        assertTrue(stream.body().contains("event:end"), stream.body());
        // and the cancel is let through: the query with this id is over
        assertEquals(404, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/cancel/" + id))
                .header("X-API-Key", KEY).POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
    }

    /** EventSource cannot send request headers, so the trace panel must not use it. */
    @Test
    void theTracePanelSendsTheApiKey() throws Exception {
        final String js = http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/ui/tripatha-trace.js")).GET().build(),
                HttpResponse.BodyHandlers.ofString()).body();
        assertTrue(!js.contains("new EventSource("), "the trace stream must be read with fetch");
        assertTrue(js.contains("\"X-API-Key\""), "the trace stream and the cancel must send X-API-Key");
    }
}
