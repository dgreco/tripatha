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
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.tripatha.test.TestBackends;

/** Verifies Prometheus /metrics exposition and /sparql/cancel/{id} endpoint responses over HTTP. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public class MetricsAndCancelIT {
    private static final String PREFIX = "metrit" + UUID.randomUUID().toString().substring(0, 8) + "_";

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void store(final DynamicPropertyRegistry registry) {
        TestBackends.current().endpointProperties().forEach((key, value) -> registry.add(key, () -> value));
        registry.add("tripatha.table-prefix", () -> PREFIX);
    }

    @Test
    void metricsEndpointExposesPrometheusFormatAndCountsQueries() throws Exception {
        final String q = URLEncoder.encode("ASK {}", StandardCharsets.UTF_8);
        final HttpResponse<String> ask = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/sparql?query=" + q)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, ask.statusCode());

        final HttpResponse<String> metrics = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, metrics.statusCode());
        assertTrue(metrics.headers().firstValue("Content-Type").orElse("").contains("text/plain"));
        assertTrue(metrics.body().contains("# TYPE tripatha_queries_total counter"));
        assertTrue(metrics.body().contains("tripatha_queries_total{status=\"ok\"} "));
        assertTrue(metrics.body().contains("# TYPE tripatha_query_duration_seconds histogram"));
        assertTrue(metrics.body().contains("tripatha_active_queries 0"));
    }

    @Test
    void cancelEndpointValidatesIdAndReturnsNotFoundForUnknownTrace() throws Exception {
        final HttpResponse<String> bad = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/sparql/cancel/short"))
                        .POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(400, bad.statusCode());

        final String unknownId = "0123456789abcdef0123456789abcdef";
        final HttpResponse<String> missing = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/sparql/cancel/" + unknownId))
                        .POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(404, missing.statusCode());
    }
}
