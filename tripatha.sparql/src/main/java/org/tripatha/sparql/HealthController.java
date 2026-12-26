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

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Lightweight Kubernetes liveness &amp; readiness endpoints ({@code GET /health}, {@code GET /ready})
 * and browser UI feature flags ({@code GET /ui/config}).
 *
 * <p>Left open without API-key authentication (like {@code /metrics}) so orchestration probes and
 * the query page work reliably when {@code tripatha.sparql.api-key} is enabled, without executing
 * any store scans.
 */
@RestController
public class HealthController {
    private static final String VERSION = loadVersion();

    private final RyaProperties props;
    private final SparqlOperations operations;

    public HealthController(final RyaProperties props, final SparqlOperations operations) {
        this.props = props;
        this.operations = operations;
    }

    private static String loadVersion() {
        try (InputStream in = HealthController.class.getResourceAsStream("/tripatha-version.properties")) {
            if (in != null) {
                final Properties p = new Properties();
                p.load(in);
                final String v = p.getProperty("version", "").trim();
                if (!v.isEmpty() && !v.contains("${")) {
                    return v;
                }
            }
        } catch (final IOException ignored) {
            // fall through
        }
        final Package pkg = HealthController.class.getPackage();
        final String impl = pkg == null ? null : pkg.getImplementationVersion();
        return impl == null || impl.isBlank() ? "dev" : impl;
    }

    @GetMapping(path = {"/health", "/ready"}, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> health() {
        final String body = "{\"status\":\"UP\""
                + ",\"version\":\"" + jsonEscape(VERSION) + "\""
                + ",\"backend\":\"" + jsonEscape(props.backend()) + "\""
                + ",\"tablePrefix\":\"" + jsonEscape(props.tablePrefix()) + "\""
                + ",\"activeQueries\":" + operations.activeQueries()
                + ",\"readOnly\":" + props.sparql().readOnly()
                + ",\"indexes\":{\"text\":" + props.textIndex()
                + ",\"geo\":" + props.geoIndex()
                + ",\"entity\":" + props.entityIndex()
                + "}}\n";
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(body);
    }

    @GetMapping(path = "/ui/config", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> uiConfig() {
        final RyaProperties.Sparql sparql = props.sparql();
        final String body = "{\"version\":\"" + jsonEscape(VERSION) + "\""
                + ",\"allowTrace\":" + sparql.allowTrace()
                + ",\"readOnly\":" + sparql.readOnly()
                + "}\n";
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .contentType(MediaType.APPLICATION_JSON)
                .body(body);
    }

    private static String jsonEscape(final String s) {
        return s == null ? "" : s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
