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
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.CloseableIteratorIteration;
import org.eclipse.rdf4j.common.iteration.EmptyIteration;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.AbstractTupleQueryResultHandler;
import org.eclipse.rdf4j.query.Binding;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.algebra.Service;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryBindingSet;
import org.eclipse.rdf4j.query.algebra.evaluation.federation.FederatedService;
import org.eclipse.rdf4j.query.algebra.evaluation.federation.FederatedServiceResolver;
import org.eclipse.rdf4j.query.impl.EmptyBindingSet;
import org.eclipse.rdf4j.query.resultio.BooleanQueryResultFormat;
import org.eclipse.rdf4j.query.resultio.QueryResultIO;
import org.eclipse.rdf4j.query.resultio.sparqljson.SPARQLResultsJSONParser;

/**
 * SSRF-hardened SPARQL 1.1 Federated Query ({@code SERVICE} / {@code SERVICE SILENT}) resolver
 * built on JDK {@link HttpClient} and RDF4J's JSON result parsers (zero extra runtime dependencies,
 * GraalVM native-image friendly).
 *
 * <p>Disabled by default until {@code tripatha.sparql.allow-federation=true}. When enabled:
 * <ul>
 *   <li>Only {@code http} and {@code https} endpoints are permitted.</li>
 *   <li>HTTP redirects are disabled ({@link HttpClient.Redirect#NEVER}) to prevent redirect-based
 *       SSRF bypasses.</li>
 *   <li>If {@code tripatha.sparql.federation-allowed-hosts} is configured, only matching hosts
 *       (exact or {@code *.suffix}) are permitted.</li>
 *   <li>Otherwise, loopback, link-local (including cloud metadata {@code 169.254.169.254}),
 *       private/RFC-1918, CGNAT, ULA, any-local, and multicast addresses are blocked.</li>
 * </ul>
 */
public final class SafeFederatedServiceResolver implements FederatedServiceResolver {
    private static final int VALUES_BATCH_SIZE = 50;

    private final boolean enabled;
    private final List<String> allowedHosts;
    private final Duration requestTimeout;
    private final HttpClient http;

    public SafeFederatedServiceResolver(final RyaProperties.Sparql settings) {
        this.enabled = settings.allowFederation();
        this.allowedHosts = normalizeHosts(settings.federationAllowedHosts());
        final long timeoutSecs = settings.queryTimeout().isPositive()
                ? settings.queryTimeout().toSeconds() : 30L;
        this.requestTimeout = Duration.ofSeconds(Math.max(1L, Math.min(timeoutSecs, 300L)));
        final Duration connectTimeout = Duration.ofSeconds(Math.max(1L, Math.min(timeoutSecs, 10L)));
        this.http = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(connectTimeout)
                .build();
    }

    private static List<String> normalizeHosts(final List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        final List<String> out = new ArrayList<>(raw.size());
        for (final String h : raw) {
            if (h != null && !h.isBlank()) {
                out.add(stripHostDecorations(h.trim().toLowerCase(Locale.ROOT)));
            }
        }
        return List.copyOf(out);
    }

    private static String stripHostDecorations(String host) {
        if (host.startsWith("[") && host.endsWith("]") && host.length() > 2) {
            host = host.substring(1, host.length() - 1);
        }
        while (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        return host;
    }

    @Override
    public FederatedService getService(final String serviceUrl) throws QueryEvaluationException {
        if (!enabled) {
            return new RejectingFederatedService(
                    "SPARQL SERVICE federation is disabled (configure tripatha.sparql.allow-federation=true)");
        }
        try {
            final URI uri = validateEndpoint(serviceUrl);
            return new HttpFederatedService(uri);
        } catch (final QueryEvaluationException blocked) {
            // Defer throwing until ask/select/evaluate so RDF4J's SERVICE SILENT handling can
            // preserve outer bindings while non-SILENT SERVICE queries still fail cleanly.
            return new RejectingFederatedService(blocked.getMessage());
        }
    }

    URI validateEndpoint(final String serviceUrl) throws QueryEvaluationException {
        if (serviceUrl == null || serviceUrl.isBlank()) {
            throw new QueryEvaluationException("Empty federated SERVICE URL");
        }
        final URI uri;
        try {
            uri = URI.create(serviceUrl.trim());
        } catch (final IllegalArgumentException e) {
            throw new QueryEvaluationException("Invalid federated SERVICE URL: " + serviceUrl, e);
        }
        final String scheme = uri.getScheme();
        if (scheme == null || (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme))) {
            throw new QueryEvaluationException("Federated SERVICE scheme must be http or https: " + serviceUrl);
        }
        final String rawHost = uri.getHost();
        if (rawHost == null || rawHost.isBlank()) {
            throw new QueryEvaluationException("Federated SERVICE URL has no host: " + serviceUrl);
        }
        final String host = stripHostDecorations(rawHost.toLowerCase(Locale.ROOT));
        if (!allowedHosts.isEmpty()) {
            if (!matchesAllowlist(host, allowedHosts)) {
                throw new QueryEvaluationException(
                        "Federated SERVICE host '" + host + "' is not in tripatha.sparql.federation-allowed-hosts");
            }
            return uri;
        }
        final InetAddress[] addrs;
        try {
            addrs = InetAddress.getAllByName(host);
        } catch (final UnknownHostException e) {
            throw new QueryEvaluationException("Cannot resolve federated SERVICE host: " + host, e);
        }
        for (final InetAddress addr : addrs) {
            if (isBlockedAddress(addr)) {
                throw new QueryEvaluationException(
                        "Federated SERVICE host '" + host + "' resolves to a blocked local/private address");
            }
        }
        return uri;
    }

    static boolean matchesAllowlist(final String host, final List<String> patterns) {
        for (final String pattern : patterns) {
            if (pattern.startsWith("*.")) {
                final String suffix = pattern.substring(2);
                if (host.equals(suffix) || host.endsWith("." + suffix)) {
                    return true;
                }
            } else if (host.equals(pattern)) {
                return true;
            }
        }
        return false;
    }

    static boolean isBlockedAddress(final InetAddress addr) {
        if (addr.isAnyLocalAddress()
                || addr.isLoopbackAddress()
                || addr.isLinkLocalAddress()
                || addr.isSiteLocalAddress()
                || addr.isMulticastAddress()) {
            return true;
        }
        final byte[] b = addr.getAddress();
        if (b.length == 4) {
            final int b0 = b[0] & 0xFF;
            final int b1 = b[1] & 0xFF;
            // 0.0.0.0/8 ("this network") or 100.64.0.0/10 (RFC 6598 CGNAT)
            if (b0 == 0 || (b0 == 100 && (b1 & 0xC0) == 64)) {
                return true;
            }
        } else if (b.length == 16) {
            // IPv6 ULA fc00::/7
            if ((b[0] & 0xFE) == 0xFC) {
                return true;
            }
        }
        return false;
    }

    private static final class RejectingFederatedService implements FederatedService {
        private final String message;

        RejectingFederatedService(final String message) {
            this.message = message;
        }

        @Override
        public boolean ask(final Service service, final BindingSet bindings, final String baseUri) {
            if (service.isSilent()) {
                return true;
            }
            throw new QueryEvaluationException(message);
        }

        @Override
        public CloseableIteration<BindingSet> select(final Service service, final Set<String> projectionVars,
                final BindingSet bindings, final String baseUri) {
            if (service.isSilent()) {
                return new CloseableIteratorIteration<>(Collections.singletonList(
                        bindings == null ? (BindingSet) EmptyBindingSet.getInstance() : bindings).iterator());
            }
            throw new QueryEvaluationException(message);
        }

        @Override
        public CloseableIteration<BindingSet> evaluate(final Service service,
                final CloseableIteration<BindingSet> bindings, final String baseUri) {
            if (service.isSilent()) {
                return bindings;
            }
            bindings.close();
            throw new QueryEvaluationException(message);
        }

        @Override
        public boolean isInitialized() {
            return true;
        }

        @Override
        public void initialize() {
        }

        @Override
        public void shutdown() {
        }
    }

    private final class HttpFederatedService implements FederatedService {
        private final URI endpoint;
        private volatile boolean initialized = true;

        HttpFederatedService(final URI endpoint) {
            this.endpoint = endpoint;
        }

        @Override
        public boolean ask(final Service service, final BindingSet bindings, final String baseUri)
                throws QueryEvaluationException {
            final String query = withValues(service.getAskQueryString(),
                    bindings == null || bindings.isEmpty() ? List.of() : List.of(bindings),
                    service.getServiceVars());
            try (InputStream body = postQuery(query)) {
                return QueryResultIO.parseBoolean(body, BooleanQueryResultFormat.JSON);
            } catch (final QueryEvaluationException e) {
                throw e;
            } catch (final Exception e) {
                throw new QueryEvaluationException("Federated ASK to " + endpoint + " failed: " + e.getMessage(), e);
            }
        }

        @Override
        public CloseableIteration<BindingSet> select(final Service service, final Set<String> projectionVars,
                final BindingSet bindings, final String baseUri) throws QueryEvaluationException {
            final List<BindingSet> inputList = bindings == null || bindings.isEmpty()
                    ? List.of() : List.of(bindings);
            final String query = withValues(service.getSelectQueryString(projectionVars), inputList,
                    service.getServiceVars());
            final List<BindingSet> remote = executeSelect(query);
            if (bindings == null || bindings.isEmpty()) {
                return new CloseableIteratorIteration<>(remote.iterator());
            }
            final List<BindingSet> merged = new ArrayList<>(remote.size());
            for (final BindingSet r : remote) {
                final BindingSet combined = mergeIfCompatible(bindings, r);
                if (combined != null) {
                    merged.add(combined);
                }
            }
            return new CloseableIteratorIteration<>(merged.iterator());
        }

        @Override
        public CloseableIteration<BindingSet> evaluate(final Service service,
                final CloseableIteration<BindingSet> bindings, final String baseUri)
                throws QueryEvaluationException {
            final List<BindingSet> inputs = new ArrayList<>();
            try {
                while (bindings.hasNext()) {
                    inputs.add(bindings.next());
                }
            } finally {
                bindings.close();
            }
            if (inputs.isEmpty()) {
                return new EmptyIteration<>();
            }
            if (inputs.size() == 1 && inputs.get(0).isEmpty()) {
                return select(service, service.getServiceVars(), EmptyBindingSet.getInstance(), baseUri);
            }
            final Set<String> serviceVars = service.getServiceVars();
            final List<BindingSet> out = new ArrayList<>();
            for (int start = 0; start < inputs.size(); start += VALUES_BATCH_SIZE) {
                final List<BindingSet> batch = inputs.subList(start, Math.min(start + VALUES_BATCH_SIZE, inputs.size()));
                final Set<String> proj = new LinkedHashSet<>(serviceVars);
                for (final BindingSet bs : batch) {
                    for (final String name : bs.getBindingNames()) {
                        if (serviceVars.contains(name)) {
                            proj.add(name);
                        }
                    }
                }
                final String query = withValues(service.getSelectQueryString(proj), batch, serviceVars);
                final List<BindingSet> remote = executeSelect(query);
                for (final BindingSet inRow : batch) {
                    for (final BindingSet remoteRow : remote) {
                        final BindingSet combined = mergeIfCompatible(inRow, remoteRow);
                        if (combined != null) {
                            out.add(combined);
                        }
                    }
                }
            }
            return new CloseableIteratorIteration<>(out.iterator());
        }

        private List<BindingSet> executeSelect(final String query) throws QueryEvaluationException {
            final List<BindingSet> rows = new ArrayList<>();
            try (InputStream body = postQuery(query)) {
                final SPARQLResultsJSONParser parser = new SPARQLResultsJSONParser(SimpleValueFactory.getInstance());
                parser.setTupleQueryResultHandler(new AbstractTupleQueryResultHandler() {
                    @Override
                    public void handleSolution(final BindingSet bindingSet) {
                        rows.add(bindingSet);
                    }
                });
                parser.parseQueryResult(body);
                return rows;
            } catch (final QueryEvaluationException e) {
                throw e;
            } catch (final Exception e) {
                throw new QueryEvaluationException("Federated SELECT to " + endpoint + " failed: " + e.getMessage(), e);
            }
        }

        private InputStream postQuery(final String query) throws IOException, InterruptedException {
            final HttpRequest req = HttpRequest.newBuilder(endpoint)
                    .timeout(requestTimeout)
                    .header("Content-Type", "application/sparql-query; charset=utf-8")
                    .header("Accept", "application/sparql-results+json")
                    .POST(HttpRequest.BodyPublishers.ofString(query, StandardCharsets.UTF_8))
                    .build();
            final HttpResponse<InputStream> resp = http.send(req, HttpResponse.BodyHandlers.ofInputStream());
            if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                try (InputStream err = resp.body()) {
                    final String msg = new String(err.readNBytes(512), StandardCharsets.UTF_8).trim();
                    throw new QueryEvaluationException(
                            "Federated endpoint " + endpoint + " returned HTTP " + resp.statusCode()
                                    + (msg.isEmpty() ? "" : ": " + msg));
                }
            }
            return resp.body();
        }

        @Override
        public boolean isInitialized() {
            return initialized;
        }

        @Override
        public void initialize() {
            initialized = true;
        }

        @Override
        public void shutdown() {
            initialized = false;
        }
    }

    private static BindingSet mergeIfCompatible(final BindingSet left, final BindingSet right) {
        for (final Binding b : right) {
            final Value existing = left.getValue(b.getName());
            if (existing != null && !existing.equals(b.getValue())) {
                return null;
            }
        }
        final QueryBindingSet merged = new QueryBindingSet(left);
        for (final Binding b : right) {
            if (!merged.hasBinding(b.getName())) {
                merged.addBinding(b);
            }
        }
        return merged;
    }

    static String withValues(final String query, final List<BindingSet> rows, final Set<String> serviceVars) {
        if (rows.isEmpty() || serviceVars.isEmpty()) {
            return query;
        }
        final List<String> boundVars = new ArrayList<>();
        for (final String var : serviceVars) {
            for (final BindingSet row : rows) {
                final Value v = row.getValue(var);
                if (v != null && !(v instanceof BNode)) {
                    boundVars.add(var);
                    break;
                }
            }
        }
        if (boundVars.isEmpty()) {
            return query;
        }
        final Set<String> tuples = new LinkedHashSet<>();
        final StringBuilder tuple = new StringBuilder();
        for (final BindingSet row : rows) {
            tuple.setLength(0);
            tuple.append('(');
            for (int i = 0; i < boundVars.size(); i++) {
                if (i > 0) {
                    tuple.append(' ');
                }
                final Value v = row.getValue(boundVars.get(i));
                tuple.append(toSparqlTerm(v));
            }
            tuple.append(')');
            tuples.add(tuple.toString());
        }
        final StringBuilder values = new StringBuilder("\nVALUES (");
        for (int i = 0; i < boundVars.size(); i++) {
            if (i > 0) {
                values.append(' ');
            }
            values.append('?').append(boundVars.get(i));
        }
        values.append(") { ");
        for (final String t : tuples) {
            values.append(t).append(' ');
        }
        values.append("}\n");
        final int closeIdx = query.lastIndexOf('}');
        if (closeIdx < 0) {
            return query + values;
        }
        return query.substring(0, closeIdx) + values + query.substring(closeIdx);
    }

    private static String toSparqlTerm(final Value v) {
        if (v == null || v instanceof BNode) {
            return "UNDEF";
        }
        if (v instanceof IRI iri) {
            return "<" + iri.stringValue().replace(">", "%3E").replace(" ", "%20") + ">";
        }
        if (v instanceof Literal lit) {
            final StringBuilder sb = new StringBuilder();
            sb.append('"');
            final String label = lit.getLabel();
            for (int i = 0; i < label.length(); i++) {
                final char c = label.charAt(i);
                switch (c) {
                    case '\\' -> sb.append("\\\\");
                    case '"' -> sb.append("\\\"");
                    case '\n' -> sb.append("\\n");
                    case '\r' -> sb.append("\\r");
                    case '\t' -> sb.append("\\t");
                    default -> sb.append(c);
                }
            }
            sb.append('"');
            if (lit.getLanguage().isPresent()) {
                sb.append('@').append(lit.getLanguage().get());
                final Literal.BaseDirection dir = lit.getBaseDirection();
                if (dir != null) {
                    sb.append("--").append(dir.name().toLowerCase(Locale.ROOT));
                }
            } else {
                final IRI dt = lit.getDatatype();
                if (dt != null && !XSD.STRING.equals(dt) && !RDF.LANGSTRING.equals(dt)) {
                    sb.append("^^<").append(dt.stringValue()).append('>');
                }
            }
            return sb.toString();
        }
        return "UNDEF";
    }
}
