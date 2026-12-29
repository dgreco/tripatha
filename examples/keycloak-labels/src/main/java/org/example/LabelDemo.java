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
package org.example;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import com.google.gson.JsonParser;

/** Four service accounts, one subject and one query. Only Tripatha filters the results. */
public final class LabelDemo {
    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5)).build();
    private static final String QUERY = """
            SELECT ?field ?value WHERE {
              <urn:project:orion> ?field ?value .
            } ORDER BY ?field
            """;

    private final String client;
    private final String token;

    private LabelDemo(String client) throws IOException, InterruptedException {
        this.client = client;
        String secret = env(client.toUpperCase(Locale.ROOT) + "_SECRET");
        var request = HttpRequest.newBuilder(URI.create(env("TOKEN_URL")))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString("grant_type=client_credentials"
                        + "&client_id=" + encode(client) + "&client_secret=" + encode(secret)));
        String body = send(request, 200, client + " token");
        token = JsonParser.parseString(body).getAsJsonObject().get("access_token").getAsString();
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 0) {
            if (args.length != 1 || !List.of("publisher", "engineering", "finance", "controller").contains(args[0])) {
                throw new IllegalArgumentException("Expected one of publisher, engineering, finance, controller");
            }
            new LabelDemo(args[0]).select(null);
            return;
        }

        // Seeding is the only step that needs the publisher's choice of visibility.
        var publisher = new LabelDemo("publisher");
        var engineering = new LabelDemo("engineering");
        var finance = new LabelDemo("finance");
        var controller = new LabelDemo("controller");

        publisher.insert("name", "Orion", "PUBLIC");
        publisher.insert("status", "Approved", "ENGINEERING|FINANCE");
        publisher.insert("budget", "50000 EUR", "FINANCE");
        publisher.insert("reserve", "8000 EUR", "FINANCE&RESTRICTED");
        // No visibility parameter. Tripatha takes ENGINEERING from the signed token.
        engineering.insert("prototype", "Revision B", null);

        System.out.println("Same SELECT for every account:");
        publisher.check(null, "budget=50000 EUR", "name=Orion", "prototype=Revision B",
                "reserve=8000 EUR", "status=Approved");
        engineering.check(null, "name=Orion", "prototype=Revision B", "status=Approved");
        finance.check(null, "budget=50000 EUR", "name=Orion", "status=Approved");
        controller.check(null, "budget=50000 EUR", "name=Orion", "reserve=8000 EUR", "status=Approved");
        controller.check("PUBLIC", "name=Orion");

        System.out.println("Access checks:");
        send(queryRequest(""), 401, "anonymous query");
        finance.post(queryRequest("?auths=RESTRICTED"), 403, "request an extra label");
        finance.post(updateRequest("note", "Draft", null), 403, "write as a viewer");
        engineering.post(updateRequest("note", "Draft", "PUBLIC"), 403, "override write visibility");
        System.out.println("All label authorization checks passed.");
    }

    private void insert(String field, String value, String visibility) throws IOException, InterruptedException {
        post(updateRequest(field, value, visibility), 204, "insert " + field);
    }

    // Only the fixed literals above are interpolated. Use RDF term escaping for external data.
    private static HttpRequest.Builder updateRequest(String field, String value, String visibility) {
        String update = "INSERT DATA { <urn:project:orion> <urn:field:%s> \"%s\" . }".formatted(field, value);
        String suffix = visibility == null ? "" : "?visibility=" + encode(visibility);
        return HttpRequest.newBuilder(URI.create(env("SPARQL_URL") + suffix))
                .header("Content-Type", "application/sparql-update")
                .POST(HttpRequest.BodyPublishers.ofString(update));
    }

    private static HttpRequest.Builder queryRequest(String suffix) {
        return HttpRequest.newBuilder(URI.create(env("SPARQL_URL") + suffix))
                .header("Content-Type", "application/sparql-query")
                .header("Accept", "application/sparql-results+json")
                .POST(HttpRequest.BodyPublishers.ofString(QUERY));
    }

    private void check(String auths, String... expected) throws IOException, InterruptedException {
        List<String> facts = select(auths);
        if (!facts.equals(List.of(expected))) {
            throw new AssertionError(client + " expected " + List.of(expected) + ", got " + facts);
        }
    }

    private List<String> select(String auths) throws IOException, InterruptedException {
        String suffix = auths == null ? "" : "?auths=" + encode(auths);
        String body = post(queryRequest(suffix), 200, "select");
        var rows = JsonParser.parseString(body).getAsJsonObject()
                .getAsJsonObject("results").getAsJsonArray("bindings");
        List<String> facts = new ArrayList<>();
        for (var row : rows) {
            var binding = row.getAsJsonObject();
            String field = binding.getAsJsonObject("field").get("value").getAsString();
            String value = binding.getAsJsonObject("value").get("value").getAsString();
            facts.add(field.replaceFirst("^urn:field:", "") + "=" + value);
        }
        System.out.printf("  %-24s %s%n", client + suffix, facts);
        return facts;
    }

    private String post(HttpRequest.Builder request, int status, String operation)
            throws IOException, InterruptedException {
        return send(request.header("Authorization", "Bearer " + token), status, client + " " + operation);
    }

    private static String send(HttpRequest.Builder request, int expected, String operation)
            throws IOException, InterruptedException {
        var response = HTTP.send(request.timeout(Duration.ofSeconds(20)).build(),
                HttpResponse.BodyHandlers.ofString(UTF_8));
        if (response.statusCode() != expected) {
            throw new AssertionError(operation + " expected HTTP " + expected + ", got " + response.statusCode());
        }
        if (expected >= 400) {
            System.out.printf("  HTTP %d  %s%n", expected, operation);
        }
        return response.body();
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, UTF_8);
    }

    private static String env(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing environment variable " + name);
        }
        return value;
    }
}
