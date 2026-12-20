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
 * Integration tests for W3C SPARQL 1.1 Service Description ({@code GET /sparql} with RDF Accept
 * and {@code GET /sparql/service-description}), OpenAPI 3.1 ({@code GET /openapi.yaml}), and
 * query guardrails ({@code max-concurrent-queries}, {@code slow-query-threshold}).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ServiceDescriptionAndGuardrailsIT {
    private static final String PREFIX = "sdit" + UUID.randomUUID().toString().substring(0, 8) + "_";

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void store(final DynamicPropertyRegistry registry) {
        TestBackends.current().endpointProperties().forEach((key, value) -> registry.add(key, () -> value));
        registry.add("tripatha.table-prefix", () -> PREFIX);
        registry.add("tripatha.sparql.max-concurrent-queries", () -> "4");
        registry.add("tripatha.sparql.slow-query-threshold", () -> "1ms");
    }

    @Test
    void servesW3cServiceDescriptionAndOpenApiSpec() throws Exception {
        final String base = "http://localhost:" + port;

        // Content-negotiated Service Description at /sparql when Accept explicitly requests Turtle
        final HttpResponse<String> sdRoot = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("Accept", "text/turtle").GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, sdRoot.statusCode(), sdRoot.body());
        assertTrue(sdRoot.body().contains("sd:Service"), sdRoot.body());
        assertTrue(sdRoot.body().contains("SPARQL11Query"), sdRoot.body());
        assertTrue(sdRoot.body().contains("SPARQL12"), sdRoot.body());

        // Dedicated endpoint defaults to Turtle and negotiates JSON-LD
        final HttpResponse<String> sdJsonLd = http.send(
                HttpRequest.newBuilder(URI.create(base + "/sparql/service-description"))
                        .header("Accept", "application/ld+json").GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, sdJsonLd.statusCode(), sdJsonLd.body());
        assertTrue(sdJsonLd.body().contains("http://www.w3.org/ns/sparql-service-description#Service"), sdJsonLd.body());

        // OpenAPI 3.1 spec is served statically
        final HttpResponse<String> openapi = http.send(HttpRequest.newBuilder(URI.create(base + "/openapi.yaml"))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, openapi.statusCode());
        assertTrue(openapi.body().contains("openapi: 3.1.0"));
        assertTrue(openapi.body().contains("/sparql/validate:"));

        // Normal query succeeds under max-concurrent-queries + slow-query-threshold
        final HttpResponse<String> ask = http.send(
                HttpRequest.newBuilder(URI.create(base + "/sparql?query=ASK%20%7B%7D")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, ask.statusCode(), ask.body());

        // Explain endpoint (POST text/plain & GET application/json) returns optimized plan without scans
        final HttpResponse<String> explainText = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/explain"))
                .header("Content-Type", "application/sparql-query")
                .header("Accept", "text/plain")
                .POST(HttpRequest.BodyPublishers.ofString("SELECT ?s ?o WHERE { ?s <http://example.org/p> ?o }"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, explainText.statusCode(), explainText.body());
        assertTrue(explainText.body().contains("StatementPattern"), explainText.body());

        final HttpResponse<String> explainJson = http.send(
                HttpRequest.newBuilder(URI.create(base + "/sparql/explain?query=SELECT%20*%20WHERE%20%7B%20%3Fs%20%3Fp%20%3Fo%20%7D"))
                        .header("Accept", "application/json").GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, explainJson.statusCode(), explainJson.body());
        assertTrue(explainJson.body().contains("\"plan\":"), explainJson.body());

        // Health & readiness probes
        final HttpResponse<String> health = http.send(HttpRequest.newBuilder(URI.create(base + "/health"))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, health.statusCode(), health.body());
        assertTrue(health.body().contains("\"status\":\"UP\""), health.body());
        final HttpResponse<String> ready = http.send(HttpRequest.newBuilder(URI.create(base + "/ready"))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, ready.statusCode(), ready.body());
    }
}
