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

/**
 * End-to-end integration test for multi-tenant API keys ({@code tripatha.sparql.api-keys.*}),
 * per-tenant visibility isolation &amp; cache separation, {@code /admin/compact}, and audit logging.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MultiTenantAndAdminIT {
    private static final String PREFIX = "mtit" + UUID.randomUUID().toString().substring(0, 8) + "_";
    private static final String KEY_A = "tenant-a-secret-key";
    private static final String KEY_B = "tenant-b-secret-key";
    private static final String KEY_READER = "reader-secret-key";
    private static final String KEY_OPS = "ops-admin-secret-key";

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void store(final DynamicPropertyRegistry registry) {
        TestBackends.current().grantLabels("PUBLIC", "TENANT_A", "TENANT_B");
        TestBackends.current().endpointProperties().forEach((key, value) -> registry.add(key, () -> value));
        registry.add("tripatha.table-prefix", () -> PREFIX);
        registry.add("tripatha.sparql.authorizations", () -> "PUBLIC,TENANT_A,TENANT_B");
        registry.add("tripatha.sparql.result-cache-mb", () -> "8");
        registry.add("tripatha.sparql.audit-log", () -> "true");

        registry.add("tripatha.sparql.api-keys.tenant-a.secret", () -> KEY_A);
        registry.add("tripatha.sparql.api-keys.tenant-a.authorizations", () -> "PUBLIC,TENANT_A");
        registry.add("tripatha.sparql.api-keys.tenant-a.default-visibility", () -> "TENANT_A");

        registry.add("tripatha.sparql.api-keys.tenant-b.secret", () -> KEY_B);
        registry.add("tripatha.sparql.api-keys.tenant-b.authorizations", () -> "PUBLIC,TENANT_B");
        registry.add("tripatha.sparql.api-keys.tenant-b.default-visibility", () -> "TENANT_B");

        registry.add("tripatha.sparql.api-keys.reader.secret", () -> KEY_READER);
        registry.add("tripatha.sparql.api-keys.reader.authorizations", () -> "PUBLIC");
        registry.add("tripatha.sparql.api-keys.reader.read-only", () -> "true");

        registry.add("tripatha.sparql.api-keys.ops.secret", () -> KEY_OPS);
        registry.add("tripatha.sparql.api-keys.ops.authorizations", () -> "PUBLIC,TENANT_A,TENANT_B");
        registry.add("tripatha.sparql.api-keys.ops.default-visibility", () -> "PUBLIC");
        registry.add("tripatha.sparql.api-keys.ops.allow-request-visibility", () -> "true");
        registry.add("tripatha.sparql.api-keys.ops.allow-admin", () -> "true");
    }

    @Test
    void enforcesPerTenantVisibilityCacheIsolationRolesAndAdminCompact() throws Exception {
        final String base = "http://localhost:" + port;

        // 1. Missing / unknown keys rejected with 401
        assertEquals(401, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql?query=ASK%20%7B%7D"))
                .GET().build(), HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(401, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql?query=ASK%20%7B%7D"))
                .header("X-API-Key", "wrong-key").GET().build(), HttpResponse.BodyHandlers.ofString()).statusCode());

        // 2. ops inserts a PUBLIC triple; tenant-a inserts via SPARQL Update + /sparql/data (auto-stamped TENANT_A);
        //    tenant-b inserts via /sparql/graph-store (auto-stamped TENANT_B)
        assertEquals(204, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("Authorization", "Bearer " + KEY_OPS)
                .header("Content-Type", "application/sparql-update")
                .POST(HttpRequest.BodyPublishers.ofString("INSERT DATA { <urn:shared> <urn:tag> \"public-doc\" }"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());

        assertEquals(204, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("X-API-Key", KEY_A)
                .header("Content-Type", "application/sparql-update")
                .POST(HttpRequest.BodyPublishers.ofString("INSERT DATA { <urn:a1> <urn:tag> \"alpha-update\" }"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());

        assertEquals(200, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/data"))
                .header("X-API-Key", KEY_A)
                .header("Content-Type", "application/n-triples")
                .POST(HttpRequest.BodyPublishers.ofString("<urn:a2> <urn:tag> \"alpha-ingest\" .\n"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());

        assertEquals(200, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/graph-store?default"))
                .header("X-API-Key", KEY_B)
                .header("Content-Type", "application/n-triples")
                .POST(HttpRequest.BodyPublishers.ofString("<urn:b1> <urn:tag> \"beta-gsp\" .\n"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());

        // 3. Same SPARQL query string across tenants: strict visibility isolation AND isolated result cache!
        final String query = "SELECT ?v WHERE { ?s <urn:tag> ?v } ORDER BY ?v";
        final String queryUrl = base + "/sparql?query=" + URLEncoder.encode(query, StandardCharsets.UTF_8);

        final HttpResponse<String> a1 = http.send(HttpRequest.newBuilder(URI.create(queryUrl))
                .header("X-API-Key", KEY_A).header("Accept", "application/sparql-results+json")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, a1.statusCode(), a1.body());
        assertEquals("MISS", a1.headers().firstValue("X-Tripatha-Cache").orElse(""));
        assertTrue(a1.body().contains("alpha-update"));
        assertTrue(a1.body().contains("alpha-ingest"));
        assertTrue(a1.body().contains("public-doc"));
        assertFalse(a1.body().contains("beta-gsp"), "tenant-a must never see tenant-b data");

        // Second request for tenant-a hits cache
        final HttpResponse<String> a2 = http.send(HttpRequest.newBuilder(URI.create(queryUrl))
                .header("X-API-Key", KEY_A).header("Accept", "application/sparql-results+json")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, a2.statusCode());
        assertEquals("HIT", a2.headers().firstValue("X-Tripatha-Cache").orElse(""));

        // Same query for tenant-b MUST miss tenant-a's cached entry and return only tenant-b + public
        final HttpResponse<String> b1 = http.send(HttpRequest.newBuilder(URI.create(queryUrl))
                .header("X-API-Key", KEY_B).header("Accept", "application/sparql-results+json")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, b1.statusCode(), b1.body());
        assertEquals("MISS", b1.headers().firstValue("X-Tripatha-Cache").orElse(""));
        assertTrue(b1.body().contains("beta-gsp"));
        assertTrue(b1.body().contains("public-doc"));
        assertFalse(b1.body().contains("alpha-update"), "tenant-b must never see tenant-a data");
        assertFalse(b1.body().contains("alpha-ingest"), "tenant-b must never see tenant-a data");

        // 4. Tenant-a can narrow ?auths=PUBLIC (200) but cannot widen ?auths=TENANT_B (403)
        final HttpResponse<String> aNarrow = http.send(HttpRequest.newBuilder(URI.create(queryUrl + "&auths=PUBLIC"))
                .header("X-API-Key", KEY_A).header("Accept", "application/sparql-results+json")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, aNarrow.statusCode());
        assertTrue(aNarrow.body().contains("public-doc"));
        assertFalse(aNarrow.body().contains("alpha-update"));

        assertEquals(403, http.send(HttpRequest.newBuilder(URI.create(queryUrl + "&auths=TENANT_B"))
                .header("X-API-Key", KEY_A).GET().build(), HttpResponse.BodyHandlers.ofString()).statusCode());

        // 5. Read-only tenant can query & read service description (without SPARQL11Update) but cannot mutate
        final HttpResponse<String> readerQuery = http.send(HttpRequest.newBuilder(URI.create(queryUrl))
                .header("X-API-Key", KEY_READER).header("Accept", "application/sparql-results+json")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, readerQuery.statusCode());
        assertTrue(readerQuery.body().contains("public-doc"));
        assertFalse(readerQuery.body().contains("alpha-update"));
        assertFalse(readerQuery.body().contains("beta-gsp"));

        final HttpResponse<String> sd = http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/service-description"))
                .header("X-API-Key", KEY_READER).header("Accept", "text/turtle")
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, sd.statusCode());
        assertFalse(sd.body().contains("SPARQL11Update"), "read-only key should not see SPARQL11Update");

        assertEquals(403, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql"))
                .header("X-API-Key", KEY_READER)
                .header("Content-Type", "application/sparql-update")
                .POST(HttpRequest.BodyPublishers.ofString("INSERT DATA { <urn:r> <urn:tag> \"nope\" }"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(403, http.send(HttpRequest.newBuilder(URI.create(base + "/sparql/data"))
                .header("X-API-Key", KEY_READER)
                .header("Content-Type", "application/n-triples")
                .POST(HttpRequest.BodyPublishers.ofString("<urn:r> <urn:tag> \"nope\" .\n"))
                .build(), HttpResponse.BodyHandlers.ofString()).statusCode());

        // 6. Non-admin tenant keys cannot access /admin/** (403); ops admin key can compact (200)
        assertEquals(403, http.send(HttpRequest.newBuilder(URI.create(base + "/admin/compact?wait=true"))
                .header("X-API-Key", KEY_A).POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(403, http.send(HttpRequest.newBuilder(URI.create(base + "/admin/compact?wait=true"))
                .header("X-API-Key", KEY_READER).POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());

        final HttpResponse<String> compact = http.send(HttpRequest.newBuilder(URI.create(base + "/admin/compact?wait=true"))
                .header("Authorization", "Bearer " + KEY_OPS)
                .POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, compact.statusCode(), compact.body());
        assertTrue(compact.body().contains("\"tables\":[") && compact.body().contains(PREFIX + "spo"), compact.body());
        assertTrue(compact.body().contains("\"wait\":true"), compact.body());
    }
}
