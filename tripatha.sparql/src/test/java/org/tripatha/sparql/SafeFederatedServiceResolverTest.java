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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.util.List;
import java.util.Map;

import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link SafeFederatedServiceResolver} SSRF guardrails and allowlist matching. */
class SafeFederatedServiceResolverTest {

    @Test
    void disabledByDefaultRejectsAnyServiceUrl() {
        final RyaProperties props = RyaPropertiesTest.bind(Map.of(
                "tripatha.backend", "rocksdb",
                "tripatha.rocksdb.path", "example"));
        assertFalse(props.sparql().allowFederation());
        final SafeFederatedServiceResolver resolver = new SafeFederatedServiceResolver(props.sparql());
        final var svc = resolver.getService("https://example.org/sparql");
        final var nonSilent = new org.eclipse.rdf4j.query.algebra.Service(
                org.eclipse.rdf4j.query.algebra.Var.of("s",
                        org.eclipse.rdf4j.model.impl.SimpleValueFactory.getInstance().createIRI("https://example.org/sparql")),
                new org.eclipse.rdf4j.query.algebra.SingletonSet(), "{}", Map.of(), "", false);
        final QueryEvaluationException ex = assertThrows(QueryEvaluationException.class,
                () -> svc.select(nonSilent, java.util.Set.of(), org.eclipse.rdf4j.query.impl.EmptyBindingSet.getInstance(), ""));
        assertTrue(ex.getMessage().contains("disabled"), ex.getMessage());
    }

    @Test
    void blocksSchemesLocalhostPrivateAndMetadataIpsWhenNoAllowlist() throws Exception {
        final RyaProperties props = RyaPropertiesTest.bind(Map.of(
                "tripatha.backend", "rocksdb",
                "tripatha.rocksdb.path", "example",
                "tripatha.sparql.allow-federation", "true"));
        final SafeFederatedServiceResolver resolver = new SafeFederatedServiceResolver(props.sparql());

        assertThrows(QueryEvaluationException.class, () -> resolver.validateEndpoint("file:///etc/passwd"));
        assertThrows(QueryEvaluationException.class, () -> resolver.validateEndpoint("ftp://example.org/sparql"));
        assertThrows(QueryEvaluationException.class, () -> resolver.validateEndpoint("http://127.0.0.1:8080/sparql"));
        assertThrows(QueryEvaluationException.class, () -> resolver.validateEndpoint("http://localhost:8080/sparql"));
        assertThrows(QueryEvaluationException.class, () -> resolver.validateEndpoint("http://169.254.169.254/latest/meta-data/"));
        assertThrows(QueryEvaluationException.class, () -> resolver.validateEndpoint("http://10.0.0.1/sparql"));
        assertThrows(QueryEvaluationException.class, () -> resolver.validateEndpoint("http://192.168.1.5/sparql"));
        assertThrows(QueryEvaluationException.class, () -> resolver.validateEndpoint("http://[::1]:8080/sparql"));

        assertTrue(SafeFederatedServiceResolver.isBlockedAddress(InetAddress.getByName("100.64.0.1")));
        assertTrue(SafeFederatedServiceResolver.isBlockedAddress(InetAddress.getByName("fc00::1")));
        assertFalse(SafeFederatedServiceResolver.isBlockedAddress(InetAddress.getByName("93.184.216.34")));
    }

    @Test
    void allowlistMatchesExactAndWildcardSuffixesOnly() {
        final RyaProperties props = RyaPropertiesTest.bind(Map.of(
                "tripatha.backend", "rocksdb",
                "tripatha.rocksdb.path", "example",
                "tripatha.sparql.allow-federation", "true",
                "tripatha.sparql.federation-allowed-hosts", "localhost, *.example.org"));
        final SafeFederatedServiceResolver resolver = new SafeFederatedServiceResolver(props.sparql());

        assertEquals("http://localhost:8080/sparql",
                resolver.validateEndpoint("http://localhost:8080/sparql").toString());
        assertEquals("https://sparql.example.org/query",
                resolver.validateEndpoint("https://sparql.example.org/query").toString());
        assertEquals("https://example.org/sparql",
                resolver.validateEndpoint("https://example.org/sparql").toString());
        assertThrows(QueryEvaluationException.class,
                () -> resolver.validateEndpoint("https://evil-example.org/sparql"));
        assertThrows(QueryEvaluationException.class,
                () -> resolver.validateEndpoint("http://169.254.169.254/latest/meta-data/"));
        assertTrue(SafeFederatedServiceResolver.matchesAllowlist("a.b.example.org", List.of("*.example.org")));
        assertFalse(SafeFederatedServiceResolver.matchesAllowlist("badexample.org", List.of("*.example.org")));
    }
}
