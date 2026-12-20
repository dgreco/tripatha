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

import java.util.Arrays;
import java.util.List;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.springframework.http.HttpStatus;
import org.springframework.util.MultiValueMap;
import org.tripatha.store.visibility.VisibilityExpression;

/** Immutable request options. Validate all parameters before acquiring a repository connection. */
record SparqlRequest(int timeoutSeconds, List<String> authorizations, String visibility,
        List<IRI> defaultGraphs, List<IRI> namedGraphs) {
    SparqlRequest {
        authorizations = List.copyOf(authorizations);
        defaultGraphs = List.copyOf(defaultGraphs);
        namedGraphs = List.copyOf(namedGraphs);
    }

    static SparqlRequest parse(final MultiValueMap<String, String> params, final RyaProperties.Sparql settings,
            final boolean write) {
        final String auths = optional(params, "auths");
        final List<String> requested = auths == null ? settings.authorizations()
                : Arrays.stream(auths.split(",")).map(String::trim).filter(a -> !a.isBlank()).toList();
        if (auths != null && !settings.authorizations().containsAll(requested)) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN,
                    "'auths' may only narrow the endpoint's configured authorizations");
        }
        String visibility = optional(params, "visibility");
        if (visibility != null) {
            if (!write) {
                throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "'visibility' only applies to updates");
            }
            if (!settings.allowRequestVisibility()) {
                throw new SparqlRequestException(HttpStatus.FORBIDDEN, "Per-request 'visibility' is disabled");
            }
            try {
                VisibilityExpression.parse(visibility);
            } catch (final IllegalArgumentException e) {
                throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Invalid visibility expression: " + visibility);
            }
        } else if (write && settings.defaultVisibility() != null && !settings.defaultVisibility().isBlank()) {
            visibility = settings.defaultVisibility();
        }
        return new SparqlRequest(timeout(params, settings), requested, visibility,
                graphs(params, write ? "using-graph-uri" : "default-graph-uri"),
                graphs(params, write ? "using-named-graph-uri" : "named-graph-uri"));
    }

    private static int timeout(final MultiValueMap<String, String> params, final RyaProperties.Sparql settings) {
        long seconds = settings.queryTimeout().toSeconds();
        final String requested = optional(params, "timeout");
        if (requested != null && !requested.isBlank()) {
            try {
                seconds = Long.parseLong(requested.trim());
            } catch (final NumberFormatException e) {
                seconds = 0;
            }
            if (seconds < 1) {
                throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "'timeout' must be a whole number of seconds, at least 1");
            }
            final long max = settings.maxQueryTimeout().toSeconds();
            if (max > 0 && seconds > max) {
                throw new SparqlRequestException(HttpStatus.FORBIDDEN, "'timeout' may be at most " + max + " seconds");
            }
        }
        if (seconds > Integer.MAX_VALUE) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "'timeout' exceeds the supported number of seconds");
        }
        return (int) seconds;
    }

    private static List<IRI> graphs(final MultiValueMap<String, String> params, final String name) {
        return params.getOrDefault(name, List.of()).stream().map(value -> iri(value, name)).toList();
    }

    private static IRI iri(final String value, final String param) {
        try {
            return SimpleValueFactory.getInstance().createIRI(value);
        } catch (final IllegalArgumentException e) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "'" + param + "' is not an absolute IRI: " + value);
        }
    }

    static String optional(final MultiValueMap<String, String> params, final String name) {
        return params.containsKey(name) ? single(params, name) : null;
    }

    static String single(final MultiValueMap<String, String> params, final String name) {
        final List<String> values = params.get(name);
        if (values == null || values.isEmpty()) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Missing '" + name + "' parameter");
        }
        if (values.size() > 1) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Only one '" + name + "' parameter is allowed");
        }
        return values.get(0);
    }
}
