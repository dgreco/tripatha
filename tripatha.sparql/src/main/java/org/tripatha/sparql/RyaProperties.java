package org.tripatha.sparql;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * 
 *   http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;
import org.tripatha.store.visibility.VisibilityExpression;

/**
 * Settings under {@code tripatha.*}.
 *
 * @param backend the storage backend: {@code accumulo}, {@code hbase} or {@code rocksdb}.
 * @param accumulo how to reach Accumulo, when the backend is Accumulo.
 * @param hbase how to reach HBase, when the backend is HBase.
 * @param rocksdb where the store is, when the backend is RocksDB.
 * @param tablePrefix prefix of the Tripatha tables, e.g. {@code tripatha_}.
 * @param inference whether queries use OWL/RDFS inference.
 * @param inferenceRefresh how often the ontology is reloaded; changes to subClassOf,
 *        sameAs and so on take effect after the next reload.
 * @param stats whether writes keep cardinality statistics and queries use them for join ordering.
 * @param joinBatchSize how many left-hand rows of a join are looked up together in one batch
 *        scan; 1 turns batching off.
 * @param entityPrefetch whether the attributes a query reads for a batch of entities (its joins
 *        and OPTIONALs on them) are fetched together in one batch scan.
 * @param costBasedPrefetch whether to check a selective required pattern before prefetching a star's other attributes
 * @param joinMergeRatio how much longer than a star's shortest constant pattern another may be
 *        and still be merged with it (read in subject order and intersected) instead of looked
 *        up per row; 0 turns merge joins off, unset takes the backend's own figure.
 * @param joinMergeSlices into how many slices of the subject space a merge join may cut its
 *        lists, each intersected on a thread of its own; 1 reads them whole, unset takes the
 *        default.
 * @param joinMergeSingle how long a star pattern on its own ({@code ?x a :C}) must be to be read
 *        as a merge of one list, its subjects in slices; 0 never, unset takes the default (10,000).
 * @param joinLookupThreads how many threads a batch of lookups whose ranges can't overlap (an
 *        entity chain's links) is read on; unset takes the store's default (4 on RocksDB and HBase,
 *        16 on Accumulo), 1 reads every batch on the request's thread.
 * @param adaptiveLookups whether concurrent endpoint queries share a CPU budget for lookup
 *        threads. The configured thread count remains the upper bound.
 * @param joinPrefetchAhead whether an entity prefetch fetches its next window while the current
 *        one is joined; unset takes the store's default (on for RocksDB, Accumulo and HBase).
 * @param joinCountUnused whether a pattern whose object no other part of the query uses
 *        ({@code ?p :knows ?f} with {@code ?f} nowhere else) has its lookups counted by the store
 *        instead of read (ARCH.md 20.2.7, O26).
 * @param textIndex whether to keep the full-text index that speeds up {@code text:matches}.
 * @param textIndexPredicates the predicates whose text literals are indexed; empty for all.
 * @param geoIndex whether to keep the geospatial index that speeds up GeoSPARQL filters
 * @param entityIndex whether to keep the entity index, in which stars of constant patterns are
 *        intersected shard by shard (ARCH.md 20.4.4, O23).
 * @param entityIndexShards its shard count; unset takes the count it was built with.
 * @param entityIndexServers whether to run entity-index intersection on the storage servers when
 *        the backend supports it.
 * @param rebuildIndexes whether to build, at startup, indexes that don't cover the stored
 *        statements yet (turned on over existing data, or redefined).
 * @param sparql endpoint behavior.
 */
@ConfigurationProperties("tripatha")
public record RyaProperties(
        @DefaultValue("accumulo") String backend,
        Accumulo accumulo,
        @DefaultValue HBase hbase,
        @DefaultValue RocksDB rocksdb,
        @DefaultValue("tripatha_") String tablePrefix,
        @DefaultValue("false") boolean inference,
        @DefaultValue("5m") Duration inferenceRefresh,
        @DefaultValue("true") boolean stats,
        @DefaultValue("1000") int joinBatchSize,
        @DefaultValue("true") boolean entityPrefetch,
        @DefaultValue("false") boolean costBasedPrefetch,
        Double joinMergeRatio,
        Integer joinMergeSlices,
        Long joinMergeSingle,
        Integer joinLookupThreads,
        @DefaultValue("true") boolean adaptiveLookups,
        Boolean joinPrefetchAhead,
        @DefaultValue("true") boolean joinCountUnused,
        @DefaultValue("false") boolean textIndex,
        @DefaultValue List<String> textIndexPredicates,
        @DefaultValue("false") boolean geoIndex,
        @DefaultValue("false") boolean entityIndex,
        Integer entityIndexShards,
        @DefaultValue("true") boolean entityIndexServers,
        @DefaultValue("false") boolean rebuildIndexes,
        @DefaultValue Tx tx,
        @DefaultValue Sparql sparql) {

    public RyaProperties {
        backend = backend.trim().toLowerCase(Locale.ROOT);
        switch (backend) {
            case "accumulo" -> {
                Assert.notNull(accumulo, "Set tripatha.accumulo.client-properties or the individual Accumulo settings");
                if (!StringUtils.hasText(accumulo.clientProperties())) {
                    Assert.hasText(accumulo.instance(), "tripatha.accumulo.instance must be set");
                    Assert.hasText(accumulo.zookeepers(), "tripatha.accumulo.zookeepers must be set");
                    Assert.hasText(accumulo.user(), "tripatha.accumulo.user must be set");
                    Assert.hasText(accumulo.password(), "tripatha.accumulo.password must be set");
                }
                Assert.isTrue(accumulo.scannerThreads() == null || accumulo.scannerThreads() > 0,
                        "tripatha.accumulo.scanner-threads must be positive");
                final String consistency = accumulo.scanConsistency() == null ? "immediate" : accumulo.scanConsistency().trim();
                Assert.isTrue("immediate".equalsIgnoreCase(consistency) || "eventual".equalsIgnoreCase(consistency),
                        "tripatha.accumulo.scan-consistency must be immediate or eventual");
                Assert.isTrue(tx == null || !tx.enabled() || !"eventual".equalsIgnoreCase(consistency),
                        "tripatha.tx.enabled=true cannot be combined with tripatha.accumulo.scan-consistency=eventual; "
                                + "use tripatha.accumulo.scan-consistency=immediate for transactional stores");
            }
            case "hbase" -> {
                Assert.hasText(hbase.labelsTable(), "tripatha.hbase.labels-table must be set");
                final String mode = hbase.counters().trim();
                Assert.isTrue("coprocessor".equalsIgnoreCase(mode) || "increment".equalsIgnoreCase(mode),
                        "tripatha.hbase.counters must be coprocessor or increment");
            }
            case "rocksdb" -> {
                Assert.hasText(rocksdb.path(), "tripatha.rocksdb.path must be set");
                Assert.isTrue(rocksdb.blockCacheMb() == null || rocksdb.blockCacheMb() > 0,
                        "tripatha.rocksdb.block-cache-mb must be positive");
            }
            default -> throw new IllegalArgumentException("tripatha.backend must be accumulo, hbase or rocksdb");
        }
        Assert.isTrue(inferenceRefresh.isPositive() && inferenceRefresh.getNano() % 1_000_000 == 0
                && inferenceRefresh.compareTo(Duration.ofMillis(Long.MAX_VALUE)) <= 0,
                "tripatha.inference-refresh must be a positive whole number of milliseconds");
        Assert.isTrue(joinBatchSize > 0, "tripatha.join-batch-size must be positive");
        Assert.isTrue(joinMergeRatio == null || (Double.isFinite(joinMergeRatio) && joinMergeRatio >= 0),
                "tripatha.join-merge-ratio must be finite and nonnegative");
        Assert.isTrue(joinMergeSlices == null || joinMergeSlices > 0, "tripatha.join-merge-slices must be positive");
        Assert.isTrue(joinMergeSingle == null || joinMergeSingle >= 0, "tripatha.join-merge-single must be nonnegative");
        Assert.isTrue(joinLookupThreads == null || joinLookupThreads > 0, "tripatha.join-lookup-threads must be positive");
        Assert.isTrue(entityIndexShards == null || entityIndexShards > 0, "tripatha.entity-index-shards must be positive");
        textIndexPredicates = List.copyOf(textIndexPredicates);
    }

    /**
     * Either {@code clientProperties} (path to an {@code accumulo-client.properties} file) or
     * instance, ZooKeepers, user and password, plus optional {@code scanConsistency} ({@code immediate}
     * by default, or {@code eventual} to route reads to Accumulo 2.1 ScanServers).
     * Set {@code scannerThreads} to pin query.numthreads instead of adapting lookup batches.
     */
    public record Accumulo(
            String clientProperties,
            String instance,
            String zookeepers,
            String user,
            String password,
            @DefaultValue("immediate") String scanConsistency,
            Integer scannerThreads) {
    }

    /**
     * A RocksDB store: a local directory, opened by this process alone.
     *
     * @param path the directory of the database, created if it doesn't exist
     * @param blockCacheMb optional shared off-heap LRU block cache size in MiB (unset uses 32–256 MiB auto-sizing)
     */
    public record RocksDB(String path, Integer blockCacheMb) {
    }

    /**
     * How to reach HBase.
     *
     * @param site {@code hbase-site.xml} files (and {@code core-site.xml} for Kerberos); empty to use
     *        the ones on the classpath
     * @param conf HBase client settings, such as {@code tripatha.hbase.conf[hbase.zookeeper.quorum]}
     * @param labelsTable the table of label canaries (see the {@code labels} command of the loader)
     * @param counters {@code coprocessor} (Tripatha's coprocessor, installed on the region servers) or
     *        {@code increment}: how new counter tables store their deltas
     * @param countersJar the hdfs path the region servers load the coprocessor from, when it isn't on
     *        their classpath
     * @param user with simple authentication only, the account to connect as; with Kerberos, the
     *        logged-in principal is used
     */
    public record HBase(
            @DefaultValue List<String> site,
            @DefaultValue Map<String, String> conf,
            @DefaultValue("tripatha_labels") String labelsTable,
            @DefaultValue("coprocessor") String counters,
            String countersJar,
            String user) {
        public HBase {
            site = List.copyOf(site);
            conf = Map.copyOf(conf);
        }
    }

    /**
     * @param authorizations the most a request may read with; requests may narrow this with
     *        the {@code auths} parameter. The storage account must hold all of them; on HBase the
     *        endpoint checks this at startup.
     * @param defaultVisibility visibility label for written statements; empty for none.
     * @param allowRequestVisibility whether an update may set its own label with the
     *        {@code visibility} parameter.
     * @param queryTimeout maximum query or update time, unless the request sets its own with the
     *        {@code timeout} parameter.
     * @param maxQueryTimeout the longest a request may ask for with {@code timeout}; zero for no limit.
     * @param allowTrace whether a request may be traced ({@code trace} parameter and the
     *        {@code /sparql/trace} stream), showing the storage operations it causes.
     * @param readOnly when {@code true}, rejects SPARQL updates, bulk ingest, and Graph Store writes with HTTP 403.
     * @param apiKey optional single shared secret required via {@code Authorization: Bearer <key>} or {@code X-API-Key: <key>} on {@code /sparql/**} and {@code /admin/**}.
     * @param apiKeys optional map of named multi-tenant API keys ({@code tripatha.sparql.api-keys.<name>.*}) mapping each caller to cell-level visibility authorizations, default write visibility, read-only mode, and admin permissions.
     * @param corsAllowedOrigins optional CORS allowed origins for {@code /sparql/**} and {@code /metrics}.
     * @param backupDir optional directory under which {@code POST /admin/backup} creates online checkpoints (empty disables online backup).
     * @param backupRetain maximum number of checkpoint subdirectories to retain under {@code backup-dir} ({@code 0} = keep all).
     * @param maxConcurrentQueries optional cap on concurrently executing SPARQL queries ({@code 0} = unlimited; excess requests receive HTTP 503).
     * @param slowQueryThreshold optional duration threshold above which completed queries are logged as warnings ({@code 0s} = disabled).
     * @param resultCacheMb optional bounded write-invalidating SPARQL query result cache size in MiB ({@code 0} = disabled).
     * @param allowFederation whether SPARQL 1.1 {@code SERVICE} federated queries to remote HTTP endpoints are enabled (default {@code false}).
     * @param federationAllowedHosts optional allowlist of remote hostnames or {@code *.suffix} patterns permitted for {@code SERVICE} calls (when empty, private/local/metadata IPs are blocked).
     * @param auditLog when {@code true}, emits structured single-line JSON audit records under logger {@code org.tripatha.sparql.audit}.
     */
    public record Sparql(
            @DefaultValue List<String> authorizations,
            @DefaultValue("") String defaultVisibility,
            @DefaultValue("false") boolean allowRequestVisibility,
            @DefaultValue("120s") Duration queryTimeout,
            @DefaultValue("30m") Duration maxQueryTimeout,
            @DefaultValue("true") boolean allowTrace,
            @DefaultValue("false") boolean readOnly,
            @DefaultValue("") String apiKey,
            @DefaultValue Map<String, ApiKey> apiKeys,
            @DefaultValue List<String> corsAllowedOrigins,
            @DefaultValue("") String backupDir,
            @DefaultValue("0") int backupRetain,
            @DefaultValue("0") int maxConcurrentQueries,
            @DefaultValue("0s") Duration slowQueryThreshold,
            @DefaultValue("0") int resultCacheMb,
            @DefaultValue("false") boolean allowFederation,
            @DefaultValue List<String> federationAllowedHosts,
            @DefaultValue("false") boolean auditLog,
            @DefaultValue Jwt jwt) {
        public Sparql {
            authorizations = List.copyOf(authorizations);
            apiKeys = apiKeys == null ? Map.of() : Map.copyOf(apiKeys);
            corsAllowedOrigins = corsAllowedOrigins == null ? List.of() : List.copyOf(corsAllowedOrigins);
            federationAllowedHosts = federationAllowedHosts == null ? List.of() : List.copyOf(federationAllowedHosts);
            jwt = jwt == null ? Jwt.disabled() : jwt;
            if (StringUtils.hasText(defaultVisibility)) {
                try {
                    VisibilityExpression.parse(defaultVisibility);
                } catch (final IllegalArgumentException e) {
                    throw new IllegalArgumentException("Invalid tripatha.sparql.default-visibility expression", e);
                }
            }
            for (final Map.Entry<String, ApiKey> entry : apiKeys.entrySet()) {
                final String name = entry.getKey();
                final ApiKey keySpec = entry.getValue();
                Assert.hasText(name, "tripatha.sparql.api-keys key name must not be blank");
                Assert.notNull(keySpec, "tripatha.sparql.api-keys." + name + " must not be null");
                Assert.isTrue(authorizations.containsAll(keySpec.authorizations()),
                        "tripatha.sparql.api-keys." + name + ".authorizations must be a subset of tripatha.sparql.authorizations");
            }
            checkTimeout("query-timeout", queryTimeout);
            checkTimeout("max-query-timeout", maxQueryTimeout);
            Assert.isTrue(backupRetain >= 0, "tripatha.sparql.backup-retain must be nonnegative");
            Assert.isTrue(maxConcurrentQueries >= 0, "tripatha.sparql.max-concurrent-queries must be nonnegative");
            Assert.isTrue(slowQueryThreshold != null && !slowQueryThreshold.isNegative(),
                    "tripatha.sparql.slow-query-threshold must be nonnegative");
            Assert.isTrue(resultCacheMb >= 0, "tripatha.sparql.result-cache-mb must be nonnegative");
        }

        private static void checkTimeout(final String name, final Duration duration) {
            Assert.isTrue(!duration.isNegative() && duration.getNano() == 0 && duration.toSeconds() <= Integer.MAX_VALUE,
                    "tripatha.sparql." + name + " must be a whole number of seconds between 0 and " + Integer.MAX_VALUE);
        }
    }

    /**
     * Named multi-tenant API key specification ({@code tripatha.sparql.api-keys.<name>.*}).
     *
     * @param secret shared secret presented in {@code Authorization: Bearer <secret>} or {@code X-API-Key: <secret>}.
     * @param authorizations cell-level visibility labels this tenant may read (subset of {@code tripatha.sparql.authorizations}; empty = unlabeled cells only).
     * @param defaultVisibility visibility expression stamped onto every statement written by this tenant (empty inherits endpoint default).
     * @param readOnly when {@code true}, rejects all write operations from this tenant with HTTP 403.
     * @param allowRequestVisibility whether this tenant may override write visibility via {@code visibility=}.
     * @param allowAdmin whether this tenant may invoke {@code /admin/**} endpoints (backup, compact); default {@code false}.
     */
    public record ApiKey(
            String secret,
            @DefaultValue List<String> authorizations,
            @DefaultValue("") String defaultVisibility,
            @DefaultValue("false") boolean readOnly,
            @DefaultValue("false") boolean allowRequestVisibility,
            @DefaultValue("false") boolean allowAdmin) {
        public ApiKey {
            Assert.hasText(secret, "tripatha.sparql.api-keys.*.secret must not be blank");
            authorizations = authorizations == null ? List.of() : List.copyOf(authorizations);
            defaultVisibility = defaultVisibility == null ? "" : defaultVisibility.trim();
            if (StringUtils.hasText(defaultVisibility)) {
                try {
                    VisibilityExpression.parse(defaultVisibility);
                } catch (final IllegalArgumentException e) {
                    throw new IllegalArgumentException("Invalid tripatha.sparql.api-keys.*.default-visibility expression", e);
                }
            }
        }
    }

    /**
     * OIDC / JWT Bearer authentication configuration ({@code tripatha.sparql.jwt.*}).
     *
     * <p>Verifies RS256/RS384/RS512 and ES256/ES384/ES512 JWTs against a remote HTTPS or local
     * {@code file://} JWKS endpoint using pure JDK cryptography (GraalVM Native Image ready) and
     * maps JWT claims directly into cell-level visibility authorizations and RBAC roles.
     *
     * @param enabled enable OIDC/JWT Bearer verification (coexists with {@code api-key} and {@code api-keys.*}).
     * @param issuer expected {@code iss} claim (required when enabled unless empty to skip issuer check).
     * @param jwksUri HTTP/HTTPS or {@code file://} URI serving the JSON Web Key Set.
     * @param audience expected {@code aud} claim (empty disables audience check).
     * @param principalClaim claim providing the caller identity for audit logs (default {@code sub}).
     * @param authorizationsClaim claim holding visibility labels (JSON string array or comma/space-delimited string; always clamped to {@code tripatha.sparql.authorizations}).
     * @param defaultVisibilityClaim optional claim holding a write visibility expression for statements written by the caller.
     * @param rolesClaim claim holding caller roles (JSON string array or comma/space-delimited string; default {@code roles}).
     * @param readOnlyRoles roles that force read-only mode (HTTP 403 on updates/writes).
     * @param adminRoles roles permitted to invoke {@code /admin/**} endpoints (default {@code tripatha-admin}).
     * @param allowRequestVisibilityRoles roles permitted to override write visibility via {@code visibility=}.
     * @param defaultReadOnly when {@code true}, JWT callers without an admin role are read-only unless overridden.
     * @param jwksCacheTtl how long fetched JWKS keys are cached before refresh (default {@code 10m}).
     * @param clockSkew allowed clock skew for {@code exp}/{@code nbf} validation (default {@code 30s}).
     */
    public record Jwt(
            @DefaultValue("false") boolean enabled,
            @DefaultValue("") String issuer,
            @DefaultValue("") String jwksUri,
            @DefaultValue("") String audience,
            @DefaultValue("sub") String principalClaim,
            @DefaultValue("tripatha_auths") String authorizationsClaim,
            @DefaultValue("tripatha_visibility") String defaultVisibilityClaim,
            @DefaultValue("roles") String rolesClaim,
            @DefaultValue List<String> readOnlyRoles,
            @DefaultValue("tripatha-admin") List<String> adminRoles,
            @DefaultValue List<String> allowRequestVisibilityRoles,
            @DefaultValue("false") boolean defaultReadOnly,
            @DefaultValue("10m") Duration jwksCacheTtl,
            @DefaultValue("30s") Duration clockSkew) {

        public Jwt {
            issuer = issuer == null ? "" : issuer.trim();
            jwksUri = jwksUri == null ? "" : jwksUri.trim();
            audience = audience == null ? "" : audience.trim();
            principalClaim = StringUtils.hasText(principalClaim) ? principalClaim.trim() : "sub";
            authorizationsClaim = StringUtils.hasText(authorizationsClaim) ? authorizationsClaim.trim() : "tripatha_auths";
            defaultVisibilityClaim = defaultVisibilityClaim == null ? "" : defaultVisibilityClaim.trim();
            rolesClaim = StringUtils.hasText(rolesClaim) ? rolesClaim.trim() : "roles";
            readOnlyRoles = readOnlyRoles == null ? List.of() : List.copyOf(readOnlyRoles);
            adminRoles = adminRoles == null ? List.of() : List.copyOf(adminRoles);
            allowRequestVisibilityRoles = allowRequestVisibilityRoles == null ? List.of() : List.copyOf(allowRequestVisibilityRoles);
            jwksCacheTtl = jwksCacheTtl == null ? Duration.ofMinutes(10) : jwksCacheTtl;
            clockSkew = clockSkew == null ? Duration.ofSeconds(30) : clockSkew;
            Assert.isTrue(!jwksCacheTtl.isNegative(), "tripatha.sparql.jwt.jwks-cache-ttl must be nonnegative");
            Assert.isTrue(!clockSkew.isNegative(), "tripatha.sparql.jwt.clock-skew must be nonnegative");
            if (enabled) {
                Assert.hasText(jwksUri, "tripatha.sparql.jwt.jwks-uri must be set when tripatha.sparql.jwt.enabled=true");
            }
        }

        static Jwt disabled() {
            return new Jwt(false, "", "", "", "sub", "tripatha_auths", "tripatha_visibility", "roles",
                    List.of(), List.of("tripatha-admin"), List.of(), false, Duration.ofMinutes(10), Duration.ofSeconds(30));
        }
    }

    /**
     * Transaction settings under {@code tripatha.tx.*} (Level 1 write buffering, Level 2 commit
     * journal in {@code <prefix>txlog}, and Level 3 optimistic concurrency locking).
     */
    public record Tx(
            @DefaultValue("false") boolean enabled,
            @DefaultValue("true") boolean journal,
            @DefaultValue("graph") String locking,
            @DefaultValue("100000") int maxBuffer,
            @DefaultValue("30s") Duration lockLease,
            @DefaultValue("1000") int maxSubjectLocks,
            @DefaultValue("3") int conflictRetries,
            @DefaultValue("60s") Duration recoveryInterval,
            @DefaultValue("true") boolean consistentReads,
            @DefaultValue("5") int consistentReadRetries,
            @DefaultValue("5s") Duration consistentReadWait,
            @DefaultValue("100000") int consistentReadMaxRows) {

        public Tx {
            locking = locking == null || locking.isBlank() ? "graph" : locking.trim().toLowerCase(Locale.ROOT);
            Assert.isTrue("none".equals(locking) || "graph".equals(locking) || "subject".equals(locking),
                    "tripatha.tx.locking must be none, graph, or subject");
            Assert.isTrue(maxBuffer > 0, "tripatha.tx.max-buffer must be positive");
            lockLease = lockLease == null ? Duration.ofSeconds(30) : lockLease;
            Assert.isTrue(lockLease.toMillis() >= 1_000L, "tripatha.tx.lock-lease must be at least 1s");
            Assert.isTrue(maxSubjectLocks > 0, "tripatha.tx.max-subject-locks must be positive");
            Assert.isTrue(conflictRetries >= 0, "tripatha.tx.conflict-retries must be nonnegative");
            recoveryInterval = recoveryInterval == null ? Duration.ofSeconds(60) : recoveryInterval;
            Assert.isTrue(!recoveryInterval.isNegative(), "tripatha.tx.recovery-interval must be nonnegative");
            Assert.isTrue(consistentReadRetries >= 0, "tripatha.tx.consistent-read-retries must be nonnegative");
            consistentReadWait = consistentReadWait == null ? Duration.ofSeconds(5) : consistentReadWait;
            Assert.isTrue(!consistentReadWait.isNegative(), "tripatha.tx.consistent-read-wait must be nonnegative");
            Assert.isTrue(consistentReadMaxRows >= 0, "tripatha.tx.consistent-read-max-rows must be nonnegative");
        }

        static Tx defaults() {
            return new Tx(false, true, "graph", 100_000, Duration.ofSeconds(30), 1_000, 3, Duration.ofSeconds(60),
                    true, 5, Duration.ofSeconds(5), 100_000);
        }
    }
}
