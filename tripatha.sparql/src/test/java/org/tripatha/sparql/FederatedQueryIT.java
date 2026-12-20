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

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import com.sun.net.httpserver.HttpServer;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.TupleQuery;
import org.eclipse.rdf4j.query.resultio.sparqljson.SPARQLResultsJSONWriter;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.tripatha.test.TestBackends;

/**
 * End-to-end SPARQL 1.1 Federated Query ({@code SERVICE} and {@code SERVICE SILENT}) integration
 * tests against a live remote SPARQL HTTP server, plus host allowlist enforcement.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class FederatedQueryIT {
    private static final String PREFIX = "fedit" + UUID.randomUUID().toString().substring(0, 8) + "_";

    private static HttpServer remoteServer;
    private static Repository remoteRepo;
    private static int remotePort;

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @BeforeAll
    static void startRemoteEndpoint() throws Exception {
        remoteRepo = new SailRepository(new MemoryStore());
        remoteRepo.init();
        final ValueFactory vf = SimpleValueFactory.getInstance();
        try (RepositoryConnection conn = remoteRepo.getConnection()) {
            conn.add(vf.createIRI("urn:fed:alice"), vf.createIRI("urn:fed:city"), vf.createLiteral("Rome"));
            conn.add(vf.createIRI("urn:fed:bob"), vf.createIRI("urn:fed:city"), vf.createLiteral("Milan"));
        }
        remoteServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        remotePort = remoteServer.getAddress().getPort();
        remoteServer.createContext("/sparql", exchange -> {
            final String query = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            try (RepositoryConnection conn = remoteRepo.getConnection()) {
                final TupleQuery tq = conn.prepareTupleQuery(QueryLanguage.SPARQL, query);
                final var baos = new java.io.ByteArrayOutputStream();
                tq.evaluate(new SPARQLResultsJSONWriter(baos));
                final byte[] out = baos.toByteArray();
                exchange.getResponseHeaders().set("Content-Type", "application/sparql-results+json");
                exchange.sendResponseHeaders(200, out.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(out);
                }
            } catch (final Exception e) {
                final byte[] err = e.getMessage() == null ? new byte[0] : e.getMessage().getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(400, err.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(err);
                }
            }
        });
        remoteServer.start();
    }

    @AfterAll
    static void stopRemoteEndpoint() {
        if (remoteServer != null) {
            remoteServer.stop(0);
        }
        if (remoteRepo != null) {
            remoteRepo.shutDown();
        }
    }

    @DynamicPropertySource
    static void store(final DynamicPropertyRegistry registry) {
        TestBackends.current().endpointProperties().forEach((key, value) -> registry.add(key, () -> value));
        registry.add("tripatha.table-prefix", () -> PREFIX);
        registry.add("tripatha.sparql.allow-federation", () -> "true");
        registry.add("tripatha.sparql.federation-allowed-hosts", () -> "127.0.0.1");
        registry.add("tripatha.sparql.result-cache-mb", () -> "4");
    }

    @Test
    void joinsLocalTriplesWithRemoteServiceAndEnforcesAllowlist() throws Exception {
        final String base = "http://localhost:" + port;

        // Seed local store
        final HttpResponse<String> ins = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("Content-Type", "application/sparql-update")
                .POST(HttpRequest.BodyPublishers.ofString(
                        "INSERT DATA { <urn:fed:alice> <urn:fed:name> \"Alice\" . <urn:fed:carol> <urn:fed:name> \"Carol\" }"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(204, ins.statusCode(), ins.body());

        // Service Description advertises sd:BasicFederatedQuery when federation is enabled
        final HttpResponse<String> sd = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/service-description"))
                .header("Accept", "text/turtle").GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, sd.statusCode());
        assertTrue(sd.body().contains("BasicFederatedQuery"), sd.body());

        // Correlated SERVICE bound-join between local and remote endpoint (also verifies cache bypass)
        final String fedQuery = """
                SELECT ?name ?city WHERE {
                  ?person <urn:fed:name> ?name .
                  SERVICE <http://127.0.0.1:%d/sparql> {
                    ?person <urn:fed:city> ?city .
                  }
                }
                """.formatted(remotePort);
        final HttpResponse<String> fedResp = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("Content-Type", "application/sparql-query")
                .header("Accept", "text/tab-separated-values")
                .POST(HttpRequest.BodyPublishers.ofString(fedQuery))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, fedResp.statusCode(), fedResp.body());
        assertTrue(fedResp.body().contains("Alice") && fedResp.body().contains("Rome"), fedResp.body());
        assertFalse(fedResp.body().contains("Carol"), fedResp.body());
        assertTrue(fedResp.headers().firstValue("X-Tripatha-Cache").isEmpty(),
                "SERVICE queries must bypass the result cache");

        // Non-allowlisted host is rejected for non-SILENT SERVICE
        final String blockedQuery = """
                SELECT ?x WHERE {
                  SERVICE <http://169.254.169.254/sparql> { ?x ?p ?o }
                }
                """;
        final HttpResponse<String> blockedResp = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("Content-Type", "application/sparql-query")
                .POST(HttpRequest.BodyPublishers.ofString(blockedQuery))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertTrue(blockedResp.statusCode() >= 400, "Expected error for blocked host, got " + blockedResp.statusCode());

        // SERVICE SILENT swallows remote/blocked failure cleanly and preserves outer rows
        final String silentQuery = """
                SELECT ?name ?city WHERE {
                  ?person <urn:fed:name> ?name .
                  SERVICE SILENT <http://169.254.169.254/sparql> {
                    ?person <urn:fed:city> ?city .
                  }
                }
                ORDER BY ?name
                """;
        final HttpResponse<String> silentResp = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("Content-Type", "application/sparql-query")
                .header("Accept", "text/tab-separated-values")
                .POST(HttpRequest.BodyPublishers.ofString(silentQuery))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, silentResp.statusCode(), silentResp.body());
        assertTrue(silentResp.body().contains("Alice") && silentResp.body().contains("Carol"), silentResp.body());
    }
}
