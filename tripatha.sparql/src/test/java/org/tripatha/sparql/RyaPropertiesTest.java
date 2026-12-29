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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.context.properties.bind.BindException;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

class RyaPropertiesTest {
    static RyaProperties bind(final Map<String, String> properties) {
        return new Binder(new MapConfigurationPropertySource(properties)).bind("tripatha", RyaProperties.class).get();
    }

    @ParameterizedTest
    @CsvSource({
        "join-batch-size,0", "join-lookup-threads,-1", "join-merge-slices,0", "join-merge-single,-1",
        "join-merge-ratio,NaN", "join-merge-ratio,Infinity", "join-merge-ratio,-1", "entity-index-shards,0",
        "inference-refresh,0s", "inference-refresh,PT0.0001S", "inference-refresh,-1s",
        "sparql.query-timeout,50ms", "sparql.query-timeout,-1s", "sparql.query-timeout,2147483648s",
        "sparql.max-query-timeout,1500ms", "sparql.max-query-timeout,-1s",
        "rocksdb.block-cache-mb,0", "rocksdb.block-cache-mb,-16"
    })
    void invalidSettingsFailBeforeOpeningAStore(final String key, final String value) {
        final BindException error = assertThrows(BindException.class, () -> bind(Map.of(
                "tripatha.backend", "rocksdb", "tripatha.rocksdb.path", "example", "tripatha." + key, value)));
        Throwable cause = error;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        assertTrue(cause.getMessage().contains("tripatha." + key), cause::toString);
    }

    @Test
    void defaultVisibilityUsesTheSameGrammarAsPerRequestVisibility() {
        final String key = "tripatha.sparql.default-visibility";
        assertEquals("A&(B|C)", bind(Map.of("tripatha.backend", "hbase", key, "A&(B|C)")).sparql().defaultVisibility());
        final BindException error = assertThrows(BindException.class,
                () -> bind(Map.of("tripatha.backend", "hbase", key, "A&B|C")));
        assertThat(error).hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasStackTraceContaining("Invalid " + key + " expression");
    }

    @Test
    void zeroAndUnsetHaveSeparateMeanings() {
        final RyaProperties props = bind(Map.of("tripatha.backend", "rocksdb", "tripatha.rocksdb.path", "example",
                "tripatha.join-merge-single", "0", "tripatha.join-merge-ratio", "0",
                "tripatha.sparql.query-timeout", "0s", "tripatha.sparql.max-query-timeout", "0s"));
        assertEquals(0, props.joinMergeSingle());
        assertEquals(0.0, props.joinMergeRatio());
        assertNull(props.joinLookupThreads());
        assertTrue(props.adaptiveLookups());
        assertFalse(props.costBasedPrefetch());
        assertTrue(props.entityIndexServers());
        assertNull(props.joinMergeSlices());
        assertEquals(Duration.ZERO, props.sparql().queryTimeout());
        assertEquals(Duration.ZERO, props.sparql().maxQueryTimeout());
    }

    @Test
    void accumuloScannerThreadsAreOptionalAndIndependentOfJoinChunks() {
        final String client = "tripatha.accumulo.client-properties";
        final String key = "tripatha.accumulo.scanner-threads";
        final var wiring = new RyaStoreConfiguration();
        final var defaults = wiring.ryaConfiguration(bind(Map.of(client, "client.properties")));
        assertNull(defaults.get("query.numthreads"));
        final var fixed = wiring.ryaConfiguration(bind(Map.of(client, "client.properties", key, "2",
                "tripatha.join-lookup-threads", "7")));
        assertEquals("2", fixed.get("query.numthreads"));
        assertEquals(7, fixed.getJoinLookupThreads());
        assertThrows(BindException.class, () -> bind(Map.of(client, "client.properties", key, "0")));
        final var hbase = wiring.ryaConfiguration(bind(Map.of("tripatha.backend", "hbase", key, "8")));
        assertNull(hbase.get("query.numthreads"));
    }

    @Test
    void rocksdbBlockCacheMbBindsAndForwardsToStoreSettings() {
        final RyaProperties defaults = bind(Map.of("tripatha.backend", "rocksdb", "tripatha.rocksdb.path", "example"));
        assertNull(defaults.rocksdb().blockCacheMb());
        assertNull(RyaStoreConfiguration.rocksdbSettings(defaults).getProperty("rocksdb.block-cache-mb"));

        final RyaProperties tuned = bind(Map.of(
                "tripatha.backend", "rocksdb",
                "tripatha.rocksdb.path", "example",
                "tripatha.rocksdb.block-cache-mb", "4096"));
        assertEquals(4096, tuned.rocksdb().blockCacheMb());
        assertEquals("4096", RyaStoreConfiguration.rocksdbSettings(tuned).getProperty("rocksdb.block-cache-mb"));
    }

    @Test
    void entityIndexServersCanBeDisabled() {
        assertFalse(bind(Map.of("tripatha.backend", "hbase", "tripatha.entity-index-servers", "false")).entityIndexServers());
    }

    @Test
    void costBasedPrefetchIsOptIn() {
        assertTrue(bind(Map.of("tripatha.backend", "hbase", "tripatha.cost-based-prefetch", "true")).costBasedPrefetch());
    }

    @Test
    void lookupParallelismCanBeDisabledAndIsCappedByTheConfiguredMaximum() {
        assertFalse(bind(Map.of("tripatha.backend", "hbase", "tripatha.adaptive-lookups", "false")).adaptiveLookups());
        assertEquals(4, SparqlOperations.lookupThreads(4, 12, 1));
        assertEquals(3, SparqlOperations.lookupThreads(4, 12, 4));
        assertEquals(1, SparqlOperations.lookupThreads(4, 12, 64));
        assertEquals(1, SparqlOperations.lookupThreads(1, 12, 1));
    }

    @Test
    void transactionPropertiesBindAndConflictMapsToHttp409() {
        final RyaProperties defaults = bind(Map.of("tripatha.backend", "rocksdb", "tripatha.rocksdb.path", "example"));
        assertFalse(defaults.tx().enabled());
        assertTrue(defaults.tx().journal());
        assertEquals("graph", defaults.tx().locking());
        assertEquals(100_000, defaults.tx().maxBuffer());
        assertEquals(Duration.ofSeconds(30), defaults.tx().lockLease());
        assertEquals(1_000, defaults.tx().maxSubjectLocks());
        assertEquals(3, defaults.tx().conflictRetries());
        assertEquals(Duration.ofSeconds(60), defaults.tx().recoveryInterval());
        assertTrue(defaults.tx().consistentReads());
        assertEquals(5, defaults.tx().consistentReadRetries());
        assertEquals(Duration.ofSeconds(5), defaults.tx().consistentReadWait());
        assertEquals(100_000, defaults.tx().consistentReadMaxRows());

        final RyaProperties enabled = bind(Map.ofEntries(
                Map.entry("tripatha.backend", "rocksdb"),
                Map.entry("tripatha.rocksdb.path", "example"),
                Map.entry("tripatha.tx.enabled", "true"),
                Map.entry("tripatha.tx.journal", "true"),
                Map.entry("tripatha.tx.locking", "subject"),
                Map.entry("tripatha.tx.max-buffer", "5000"),
                Map.entry("tripatha.tx.lock-lease", "10s"),
                Map.entry("tripatha.tx.max-subject-locks", "250"),
                Map.entry("tripatha.tx.conflict-retries", "5"),
                Map.entry("tripatha.tx.recovery-interval", "15s"),
                Map.entry("tripatha.tx.consistent-reads", "false"),
                Map.entry("tripatha.tx.consistent-read-retries", "9"),
                Map.entry("tripatha.tx.consistent-read-wait", "20s"),
                Map.entry("tripatha.tx.consistent-read-max-rows", "50000")));
        assertTrue(enabled.tx().enabled());
        assertEquals("subject", enabled.tx().locking());
        assertEquals(5_000, enabled.tx().maxBuffer());
        assertEquals(Duration.ofSeconds(10), enabled.tx().lockLease());
        assertEquals(250, enabled.tx().maxSubjectLocks());
        assertEquals(5, enabled.tx().conflictRetries());
        assertEquals(Duration.ofSeconds(15), enabled.tx().recoveryInterval());
        assertFalse(enabled.tx().consistentReads());
        assertEquals(9, enabled.tx().consistentReadRetries());
        assertEquals(Duration.ofSeconds(20), enabled.tx().consistentReadWait());
        assertEquals(50_000, enabled.tx().consistentReadMaxRows());

        assertEquals(409, SparqlFailure.classify(new org.eclipse.rdf4j.sail.SailConflictException("graph changed")).status().value());
        assertEquals(409, SparqlFailure.classify(new org.tripatha.store.tx.TxConflictException("locked")).status().value());
        final SparqlFailure busy = SparqlFailure.classify(new org.eclipse.rdf4j.sail.SailConflictException(
                "busy", new org.tripatha.store.tx.TxReadBusyException("commit in progress", 2)));
        assertEquals(503, busy.status().value());
        assertEquals("2", busy.headers().getFirst(org.springframework.http.HttpHeaders.RETRY_AFTER));
        final SparqlFailure limit = SparqlFailure.classify(new org.eclipse.rdf4j.sail.SailException(
                "too many rows", new org.tripatha.store.tx.TxConsistentReadLimitException("row limit exceeded")));
        assertEquals(413, limit.status().value());
        assertEquals("row limit exceeded", limit.message());
    }

    @Test
    void onlyTheSelectedBackendRequiresItsOwnSettings() {
        for (final String backend : new String[] {"other", "rocksdb", "accumulo"}) {
            assertThrows(BindException.class, () -> bind(Map.of("tripatha.backend", backend)));
        }
        assertThrows(BindException.class, () -> bind(Map.of("tripatha.backend", "hbase", "tripatha.hbase.counters", "bad")));
        assertThrows(BindException.class, () -> bind(Map.of("tripatha.accumulo.client-properties", "client.properties",
                "tripatha.accumulo.scan-consistency", "bad")));
        assertEquals("hbase", bind(Map.of("tripatha.backend", " HBase ")).backend());
        final RyaProperties accDefault = bind(Map.of("tripatha.accumulo.client-properties", "client.properties"));
        assertEquals("accumulo", accDefault.backend());
        assertEquals("immediate", accDefault.accumulo().scanConsistency());
        assertEquals("immediate", RyaStoreConfiguration.accumuloSettings(accDefault).getProperty("accumulo.scan-consistency"));
        final RyaProperties accEventual = bind(Map.of("tripatha.accumulo.client-properties", "client.properties",
                "tripatha.accumulo.scan-consistency", "eventual"));
        assertEquals("eventual", RyaStoreConfiguration.accumuloSettings(accEventual).getProperty("accumulo.scan-consistency"));
        assertThrows(BindException.class, () -> bind(Map.of(
                "tripatha.accumulo.client-properties", "client.properties",
                "tripatha.accumulo.scan-consistency", "eventual",
                "tripatha.tx.enabled", "true")));
    }

    @Test
    void multiTenantApiKeysValidateSubsetAndVisibilityGrammar() {
        final RyaProperties valid = bind(Map.of(
                "tripatha.backend", "rocksdb",
                "tripatha.rocksdb.path", "example",
                "tripatha.sparql.authorizations", "PUBLIC,TENANT_A,TENANT_B",
                "tripatha.sparql.audit-log", "true",
                "tripatha.sparql.api-keys.alpha.secret", "secret-alpha",
                "tripatha.sparql.api-keys.alpha.authorizations", "PUBLIC,TENANT_A",
                "tripatha.sparql.api-keys.alpha.default-visibility", "TENANT_A",
                "tripatha.sparql.api-keys.alpha.read-only", "false",
                "tripatha.sparql.api-keys.alpha.allow-admin", "false"));
        assertTrue(valid.sparql().auditLog());
        assertEquals("secret-alpha", valid.sparql().apiKeys().get("alpha").secret());
        assertEquals(java.util.List.of("PUBLIC", "TENANT_A"), valid.sparql().apiKeys().get("alpha").authorizations());
        assertEquals("TENANT_A", valid.sparql().apiKeys().get("alpha").defaultVisibility());

        // Blank secret fails
        assertThrows(BindException.class, () -> bind(Map.of(
                "tripatha.backend", "rocksdb",
                "tripatha.rocksdb.path", "example",
                "tripatha.sparql.api-keys.alpha.secret", "   ")));

        // Tenant authorization outside base endpoint authorizations fails
        assertThrows(BindException.class, () -> bind(Map.of(
                "tripatha.backend", "rocksdb",
                "tripatha.rocksdb.path", "example",
                "tripatha.sparql.authorizations", "PUBLIC,TENANT_A",
                "tripatha.sparql.api-keys.alpha.secret", "secret-alpha",
                "tripatha.sparql.api-keys.alpha.authorizations", "PUBLIC,TENANT_B")));

        // Invalid visibility expression fails
        assertThrows(BindException.class, () -> bind(Map.of(
                "tripatha.backend", "rocksdb",
                "tripatha.rocksdb.path", "example",
                "tripatha.sparql.api-keys.alpha.secret", "secret-alpha",
                "tripatha.sparql.api-keys.alpha.default-visibility", "A&B|C")));
    }

    @Test
    void auditLoggerFormatsSingleLineJsonWithPrincipalAndEscapesControlChars() {
        final org.springframework.mock.web.MockHttpServletRequest req =
                new org.springframework.mock.web.MockHttpServletRequest("POST", "/sparql");
        req.setRemoteAddr("127.0.0.1");
        req.setAttribute(ApiKeyPrincipal.REQUEST_ATTR, new ApiKeyPrincipal(
                "tenant-a", java.util.List.of("PUBLIC", "TENANT_A"), "TENANT_A", false, false, false, false));
        final String line = AuditLogger.format(req, "query", java.util.List.of("PUBLIC", "TENANT_A"),
                "ok", "MISS", 12L, "SELECT ?s\nWHERE { ?s ?p \"quoted\" }");
        assertFalse(line.contains("\n"));
        assertTrue(line.contains("\"principal\":\"tenant-a\""));
        assertTrue(line.contains("\"op\":\"query\""));
        assertTrue(line.contains("\"auths\":[\"PUBLIC\",\"TENANT_A\"]"));
        assertTrue(line.contains("\"cache\":\"MISS\""));
        assertTrue(line.contains("\"elapsedMs\":12"));
        assertTrue(line.contains("\\\"quoted\\\""));
    }
}
