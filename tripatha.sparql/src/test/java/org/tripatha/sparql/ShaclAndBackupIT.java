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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.tripatha.test.TestBackends;

/**
 * Integration tests for SHACL validation ({@code POST /sparql/validate}) and online hot-backup
 * checkpoints ({@code POST /admin/backup}).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ShaclAndBackupIT {
    private static final String PREFIX = "shclit" + UUID.randomUUID().toString().substring(0, 8) + "_";

    @TempDir
    static Path backupBase;

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void store(final DynamicPropertyRegistry registry) {
        TestBackends.current().endpointProperties().forEach((key, value) -> registry.add(key, () -> value));
        registry.add("tripatha.table-prefix", () -> PREFIX);
        registry.add("tripatha.sparql.backup-dir", () -> backupBase.toAbsolutePath().toString());
        registry.add("tripatha.sparql.backup-retain", () -> "2");
    }

    @Test
    void validatesConformingAndViolatingGraphsAgainstShaclShapes() throws Exception {
        final String base = "http://localhost:" + port;
        final String gValid = "http://example.org/valid";
        final String gInvalid = "http://example.org/invalid";

        final String shapes = """
                @prefix sh: <http://www.w3.org/ns/shacl#> .
                @prefix ex: <http://example.org/> .
                @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

                ex:PersonShape a sh:NodeShape ;
                    sh:targetClass ex:Person ;
                    sh:property [
                        sh:path ex:age ;
                        sh:datatype xsd:integer ;
                        sh:minCount 1 ;
                    ] .
                """;

        // Load one valid graph and one violating graph (missing ex:age)
        assertEquals(200, http.send(HttpRequest.newBuilder(
                        URI.create(base + "/sparql/graph-store?graph=" + URLEncoder.encode(gValid, StandardCharsets.UTF_8)))
                .header("Content-Type", "text/turtle")
                .PUT(HttpRequest.BodyPublishers.ofString("@prefix ex: <http://example.org/> .\nex:alice a ex:Person ; ex:age 30 .\n"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());

        assertEquals(200, http.send(HttpRequest.newBuilder(
                        URI.create(base + "/sparql/graph-store?graph=" + URLEncoder.encode(gInvalid, StandardCharsets.UTF_8)))
                .header("Content-Type", "text/turtle")
                .PUT(HttpRequest.BodyPublishers.ofString("@prefix ex: <http://example.org/> .\nex:bob a ex:Person .\n"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());

        // Valid graph -> conforms = true
        final HttpResponse<String> ok = http.send(HttpRequest.newBuilder(
                        URI.create(base + "/sparql/validate?graph=" + URLEncoder.encode(gValid, StandardCharsets.UTF_8)))
                .header("Content-Type", "text/turtle")
                .header("Accept", "text/turtle")
                .POST(HttpRequest.BodyPublishers.ofString(shapes))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, ok.statusCode(), ok.body());
        assertEquals("true", ok.headers().firstValue("X-SHACL-Conforms").orElse(""));
        assertTrue(ok.body().contains("conforms true"), ok.body());

        // Invalid graph -> conforms = false with sh:ValidationResult
        final HttpResponse<String> fail = http.send(HttpRequest.newBuilder(
                        URI.create(base + "/sparql/validate?graph=" + URLEncoder.encode(gInvalid, StandardCharsets.UTF_8)))
                .header("Content-Type", "text/turtle")
                .header("Accept", "text/turtle")
                .POST(HttpRequest.BodyPublishers.ofString(shapes))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, fail.statusCode(), fail.body());
        assertEquals("false", fail.headers().firstValue("X-SHACL-Conforms").orElse(""));
        assertTrue(fail.body().contains("conforms false"), fail.body());
        assertTrue(fail.body().contains("ValidationResult"), fail.body());

        // Unsupported media type -> 415
        assertEquals(415, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/validate"))
                .header("Content-Type", "text/plain")
                .POST(HttpRequest.BodyPublishers.ofString("nope"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());
    }

    @Test
    void onlineBackupCheckpointAndValidation() throws Exception {
        final String base = "http://localhost:" + port;

        // Path traversal rejected -> 400
        assertEquals(400, http.send(HttpRequest.newBuilder(URI.create(base + "/admin/backup?name=.."))
                .POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());

        final HttpResponse<String> res = http.send(HttpRequest.newBuilder(URI.create(base + "/admin/backup?name=snap1"))
                .POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
        if ("rocksdb".equals(TestBackends.current().id())) {
            assertEquals(200, res.statusCode(), res.body());
            assertTrue(res.body().contains("snap1"), res.body());
            assertTrue(Files.exists(backupBase.resolve("snap1").resolve("CURRENT")));
            // Duplicate name -> 409 Conflict
            assertEquals(409, http.send(HttpRequest.newBuilder(URI.create(base + "/admin/backup?name=snap1"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            // Backup list & retention pruning (backup-retain=2 -> snap1 pruned after snap2 & snap3)
            assertEquals(200, http.send(HttpRequest.newBuilder(URI.create(base + "/admin/backup?name=snap2"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            final HttpResponse<String> third = http.send(HttpRequest.newBuilder(URI.create(base + "/admin/backup?name=snap3"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, third.statusCode(), third.body());
            assertTrue(third.body().contains("\"pruned\":1"), third.body());
            final HttpResponse<String> list = http.send(HttpRequest.newBuilder(URI.create(base + "/admin/backups"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, list.statusCode(), list.body());
            assertTrue(list.body().contains("snap2") && list.body().contains("snap3"), list.body());
            assertTrue(!list.body().contains("snap1"), list.body());
        } else {
            assertEquals(501, res.statusCode(), res.body());
        }
    }
}
