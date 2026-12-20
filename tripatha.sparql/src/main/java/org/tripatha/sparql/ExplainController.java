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

import java.nio.charset.StandardCharsets;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.MultiValueMap;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Read-only query plan explain endpoint ({@code GET} / {@code POST /sparql/explain}).
 *
 * <p>Runs Tripatha's full optimizer pipeline and precompiler (annotating cardinality estimates and
 * chosen join algorithms such as {@code RyaBatchedJoin}, {@code RyaEntityPrefetch},
 * {@code SubjectMergeJoin}, or {@code CountedPattern}) without executing any statement scans.
 * Returns {@code text/plain} by default or {@code application/json} when requested via {@code Accept}.
 */
@RestController
public class ExplainController {
    private static final MediaType TEXT_PLAIN_UTF8 = new MediaType("text", "plain", StandardCharsets.UTF_8);

    private final SparqlOperations operations;
    private final RyaProperties.Sparql settings;

    public ExplainController(final SparqlOperations operations, final RyaProperties props) {
        this.operations = operations;
        this.settings = props.sparql();
    }

    @GetMapping("/sparql/explain")
    public ResponseEntity<String> explainGet(final HttpServletRequest request,
            @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept) {
        final String query = params.getFirst("query");
        if (!StringUtils.hasText(query)) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Missing required 'query' parameter");
        }
        return respond(request, query, params, accept);
    }

    @PostMapping("/sparql/explain")
    public ResponseEntity<String> explainPost(final HttpServletRequest request,
            @RequestParam final MultiValueMap<String, String> params,
            @RequestHeader(value = HttpHeaders.CONTENT_TYPE, required = false) final String contentType,
            @RequestHeader(value = HttpHeaders.ACCEPT, required = false) final String accept,
            @RequestBody(required = false) final String body) {
        String query = params.getFirst("query");
        if (!StringUtils.hasText(query) && StringUtils.hasText(body)) {
            if (contentType == null || contentType.toLowerCase().contains("sparql-query")
                    || contentType.toLowerCase().startsWith("text/plain")) {
                query = body;
            }
        }
        if (!StringUtils.hasText(query)) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Missing SPARQL query body or 'query' parameter");
        }
        return respond(request, query, params, accept);
    }

    private ResponseEntity<String> respond(final HttpServletRequest request, final String query,
            final MultiValueMap<String, String> params, final String accept) {
        final RyaProperties.Sparql eff = ApiKeyPrincipal.effectiveSettings(request, settings);
        final SparqlRequest req = SparqlRequest.parse(params, eff, false);
        final long t0 = System.nanoTime();
        final String plan = operations.explain(query, req);
        final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
        if (prefersJson(accept)) {
            return ResponseEntity.ok()
                    .contentType(MediaType.APPLICATION_JSON)
                    .body("{\"elapsedMs\":" + elapsedMs + ",\"plan\":\"" + jsonEscape(plan) + "\"}\n");
        }
        return ResponseEntity.ok()
                .contentType(TEXT_PLAIN_UTF8)
                .body(plan);
    }

    private static boolean prefersJson(final String accept) {
        if (!StringUtils.hasText(accept)) {
            return false;
        }
        final String lower = accept.toLowerCase();
        return lower.contains("application/json") && !lower.contains("text/plain");
    }

    private static String jsonEscape(final String s) {
        final StringBuilder out = new StringBuilder(s.length() + 16);
        for (int i = 0; i < s.length(); i++) {
            final char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.toString();
    }
}
