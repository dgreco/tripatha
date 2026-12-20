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

import java.time.Instant;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Optional structured single-line JSON audit logger ({@code tripatha.sparql.audit-log=true})
 * emitting one record per completed SPARQL query, update, ingest, Graph Store operation, SHACL
 * validation, backup, or compaction under logger {@code org.tripatha.sparql.audit}.
 *
 * <p>Never logs API key secrets.
 */
@Component
public final class AuditLogger {
    static final Logger AUDIT = LoggerFactory.getLogger("org.tripatha.sparql.audit");
    private static final int MAX_SNIPPET = 200;

    private final boolean enabled;

    public AuditLogger(final RyaProperties props) {
        this.enabled = props.sparql().auditLog();
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void record(final HttpServletRequest request, final String op, final List<String> auths,
            final String status, final String cache, final long elapsedMs, final String detail) {
        if (!enabled || !AUDIT.isInfoEnabled()) {
            return;
        }
        AUDIT.info(format(request, op, auths, status, cache, elapsedMs, detail));
    }

    static String format(final HttpServletRequest request, final String op, final List<String> auths,
            final String status, final String cache, final long elapsedMs, final String detail) {
        final StringBuilder sb = new StringBuilder(256);
        sb.append("{\"ts\":\"").append(Instant.now()).append('"');
        sb.append(",\"principal\":\"").append(escape(ApiKeyPrincipal.principalName(request))).append('"');
        sb.append(",\"op\":\"").append(escape(op)).append('"');
        if (request != null) {
            sb.append(",\"method\":\"").append(escape(request.getMethod())).append('"');
            sb.append(",\"path\":\"").append(escape(request.getRequestURI())).append('"');
            if (request.getRemoteAddr() != null) {
                sb.append(",\"remote\":\"").append(escape(request.getRemoteAddr())).append('"');
            }
        }
        sb.append(",\"auths\":[");
        if (auths != null) {
            for (int i = 0; i < auths.size(); i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append('"').append(escape(auths.get(i))).append('"');
            }
        }
        sb.append(']');
        sb.append(",\"status\":\"").append(escape(status)).append('"');
        if (cache != null) {
            sb.append(",\"cache\":\"").append(escape(cache)).append('"');
        }
        sb.append(",\"elapsedMs\":").append(elapsedMs);
        if (detail != null && !detail.isBlank()) {
            final String compact = detail.replaceAll("\\s+", " ").trim();
            final String snippet = compact.length() > MAX_SNIPPET
                    ? compact.substring(0, MAX_SNIPPET) + "..." : compact;
            sb.append(",\"detail\":\"").append(escape(snippet)).append('"');
        }
        sb.append('}');
        return sb.toString();
    }

    private static String escape(final String s) {
        if (s == null) {
            return "";
        }
        final StringBuilder out = new StringBuilder(s.length() + 8);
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
