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
import java.util.List;
import java.util.UUID;

import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.rdftriplestore.RdfCloudTripleStore;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.tx.TxBatch;
import org.tripatha.store.tx.TxLockManager;
import org.tripatha.test.TestBackends;

/**
 * End-to-end HTTP tests for transactional SPARQL Endpoint operations: atomic GSP {@code PUT},
 * HTTP {@code 409 Conflict} on OCC lock contention, and {@code /admin/tx/status} +
 * {@code /admin/tx/recover}.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TransactionEndpointIT {
    private static final String PREFIX = "txep" + UUID.randomUUID().toString().substring(0, 8) + "_";

    @LocalServerPort
    private int port;

    @Autowired
    private SailRepository repository;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void store(final DynamicPropertyRegistry registry) {
        TestBackends.current().endpointProperties().forEach((key, value) -> registry.add(key, () -> value));
        registry.add("tripatha.table-prefix", () -> PREFIX);
        registry.add("tripatha.tx.enabled", () -> "true");
        registry.add("tripatha.tx.journal", () -> "true");
        registry.add("tripatha.tx.locking", () -> "graph");
        registry.add("tripatha.tx.conflict-retries", () -> "1");
        registry.add("tripatha.tx.recovery-interval", () -> "0s");
    }

    @Test
    void atomicGspPutPreservesGraphOnMalformedPayloadAndReturns409OnLockConflict() throws Exception {
        final String gspBase = "http://localhost:" + port + "/sparql/graph-store";
        final String graph = "http://example.org/tx-graph/" + UUID.randomUUID();
        final String param = "?graph=" + URLEncoder.encode(graph, StandardCharsets.UTF_8);

        // Initial valid PUT.
        final HttpResponse<String> put1 = http.send(HttpRequest.newBuilder(URI.create(gspBase + param))
                .header("Content-Type", "text/turtle")
                .PUT(HttpRequest.BodyPublishers.ofString("<urn:s1> <urn:p> \"safe\" .\n"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, put1.statusCode(), put1.body());

        // Malformed PUT must fail with 400 WITHOUT clearing existing graph data.
        final HttpResponse<String> badPut = http.send(HttpRequest.newBuilder(URI.create(gspBase + param))
                .header("Content-Type", "text/turtle")
                .PUT(HttpRequest.BodyPublishers.ofString("<urn:s2> <urn:p> \"unterminated\n"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(400, badPut.statusCode(), badPut.body());

        final HttpResponse<String> getAfterBad = http.send(HttpRequest.newBuilder(URI.create(gspBase + param))
                .header("Accept", "application/n-triples")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, getAfterBad.statusCode(), getAfterBad.body());
        assertTrue(getAfterBad.body().contains("\"safe\""), getAfterBad.body());

        // Simulate a live concurrent commit holding the lock on this graph -> PUT returns 409 Conflict.
        final RyaStoreDAO dao = (RyaStoreDAO) ((RdfCloudTripleStore<?>) repository.getSail()).getRyaDAO();
        final String scope = TxLockManager.graphScope(new RyaIRI(graph), "");
        try (TxLockManager.HeldLeases held = dao.txCoordinator().locks()
                .acquireLeases("blocking-tx", List.of(scope), 30_000L)) {
            final HttpResponse<String> conflictPut = http.send(HttpRequest.newBuilder(URI.create(gspBase + param))
                    .header("Content-Type", "text/turtle")
                    .PUT(HttpRequest.BodyPublishers.ofString("<urn:s3> <urn:p> \"blocked\" .\n"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(409, conflictPut.statusCode(), conflictPut.body());
        }

        // Once the lock is released, PUT succeeds atomically.
        final HttpResponse<String> put2 = http.send(HttpRequest.newBuilder(URI.create(gspBase + param))
                .header("Content-Type", "text/turtle")
                .PUT(HttpRequest.BodyPublishers.ofString("<urn:s3> <urn:p> \"replaced\" .\n"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, put2.statusCode(), put2.body());
        final HttpResponse<String> getAfterReplace = http.send(HttpRequest.newBuilder(URI.create(gspBase + param))
                .header("Accept", "application/n-triples")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertTrue(getAfterReplace.body().contains("\"replaced\""), getAfterReplace.body());
        assertTrue(!getAfterReplace.body().contains("\"safe\""), getAfterReplace.body());
    }

    @Test
    void adminTxStatusAndRecoverEndpointsRepairExpiredJournal() throws Exception {
        final String base = "http://localhost:" + port;
        final RyaStoreDAO dao = (RyaStoreDAO) ((RdfCloudTripleStore<?>) repository.getSail()).getRyaDAO();
        final long now = System.currentTimeMillis();
        final String subject = "urn:admin-rec-" + UUID.randomUUID();
        final RyaStatement st = new RyaStatement(new RyaIRI(subject), new RyaIRI("urn:status"),
                new RyaType("healed"), null, null, null, null, now);
        dao.txCoordinator().journal().writeCommittedAt(
                new TxBatch("admin-tx-1", "", List.of(new TxBatch.Add(st))), now - 60_000L, now - 1_000L);

        final HttpResponse<String> statusBefore = http.send(
                HttpRequest.newBuilder(URI.create(base + "/admin/tx/status")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, statusBefore.statusCode(), statusBefore.body());
        assertTrue(statusBefore.body().contains("\"enabled\":true"), statusBefore.body());
        assertTrue(statusBefore.body().contains("\"pending\":1"), statusBefore.body());
        assertTrue(statusBefore.body().contains("\"expired\":1"), statusBefore.body());

        final HttpResponse<String> recover = http.send(
                HttpRequest.newBuilder(URI.create(base + "/admin/tx/recover?expiredOnly=true"))
                        .POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, recover.statusCode(), recover.body());
        assertTrue(recover.body().contains("\"recovered\":1"), recover.body());

        final HttpResponse<String> statusAfter = http.send(
                HttpRequest.newBuilder(URI.create(base + "/admin/tx/status")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertTrue(statusAfter.body().contains("\"pending\":0"), statusAfter.body());

        final String ask = "ASK { <" + subject + "> <urn:status> \"healed\" }";
        final HttpResponse<String> askRes = http.send(
                HttpRequest.newBuilder(URI.create(base + "/sparql?query=" + URLEncoder.encode(ask, StandardCharsets.UTF_8)))
                        .header("Accept", "application/sparql-results+json")
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, askRes.statusCode(), askRes.body());
        assertTrue(askRes.body().contains("true"), askRes.body());
    }

    @Test
    void outcomeUnknownAfterJournalCommitIsNeverClassifiedAsRetryableConflict() {
        final var unknown = new org.tripatha.store.tx.TxOutcomeUnknownException("tx-99",
                "commit was durably journaled before lease loss");
        final var wrapped = new org.eclipse.rdf4j.repository.RepositoryException(
                new org.eclipse.rdf4j.sail.SailException(unknown));

        // Must never trigger automatic conflict retries in SparqlOperations.
        assertEquals(false, SparqlOperations.isConflict(unknown));
        assertEquals(false, SparqlOperations.isConflict(wrapped));

        // HTTP classification must be 503 Service Unavailable, NOT 409 Conflict.
        final SparqlFailure failure = SparqlFailure.classify(wrapped);
        assertEquals(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, failure.status());
        assertTrue(failure.message().contains("journaled"), failure.message());
    }

    @Test
    void invalidGraphIriUpdateReturns400AndDoesNotPoisonTxLog() throws Exception {
        final String base = "http://localhost:" + port;
        final String badUpdate = "INSERT { GRAPH ?g { <urn:a> <urn:p> \"x\" } } "
                + "WHERE { BIND(IRI(CONCAT(\"urn:bad\", \"\\u0000\", \"g\")) AS ?g) }";

        final HttpResponse<String> badResp = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("Content-Type", "application/sparql-update")
                .POST(HttpRequest.BodyPublishers.ofString(badUpdate))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(400, badResp.statusCode(), badResp.body());

        final HttpResponse<String> status = http.send(
                HttpRequest.newBuilder(URI.create(base + "/admin/tx/status")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, status.statusCode(), status.body());
        assertTrue(status.body().contains("\"pending\":0"), status.body());

        // Subsequent updates to both default graph and unrelated named graph must succeed.
        final String goodUpdate = "INSERT DATA { <urn:ok> <urn:p> \"default\" . GRAPH <urn:good> { <urn:ok> <urn:p> \"named\" } }";
        final HttpResponse<String> okResp = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("Content-Type", "application/sparql-update")
                .POST(HttpRequest.BodyPublishers.ofString(goodUpdate))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(204, okResp.statusCode(), okResp.body());
    }
}
