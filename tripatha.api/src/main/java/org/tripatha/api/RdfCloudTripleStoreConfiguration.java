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
package org.tripatha.api;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.tripatha.api.layout.TableLayoutStrategy;
import org.tripatha.api.layout.TablePrefixLayoutStrategy;
import org.tripatha.api.persist.RdfEvalStatsDAO;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;

/**
 * Rdf triple store specific configuration
 */
public abstract class RdfCloudTripleStoreConfiguration extends Configuration {

    //    public static final String CONF_ISQUERYTIMEBASED = "query.timebased";
    public static final String CONF_TTL = "query.ttl";
    public static final String CONF_STARTTIME = "query.startTime";
    //    public static final String CONF_TIMEINDEXURIS = "query.timeindexuris";
    public static final String CONF_NUM_THREADS = "query.numthreads";
    public static final String CONF_PERFORMANT = "query.performant";
    public static final String CONF_INFER = "query.infer";
    public static final String CONF_USE_STATS = "query.usestats";
    public static final String CONF_USE_COMPOSITE = "query.usecompositecard";
    public static final String CONF_TBL_PREFIX = "query.tblprefix";
    public static final String CONF_BATCH_SIZE = "query.batchsize";
    /** How many left-hand rows of a join are looked up together in one batch scan; 1 or less disables it. */
    public static final String CONF_JOIN_BATCH_SIZE = "query.join.batchsize";
    /** Most statements one join batch may prefetch; beyond it the batch falls back to per-row lookups. */
    public static final String CONF_JOIN_PREFETCH_LIMIT = "query.join.prefetchlimit";
    /**
     * Fetch the lookups of a whole chain of joins and OPTIONALs on the entities a driver binds
     * (their attributes) in one batch per window of driver rows, instead of one per join.
     */
    public static final String CONF_JOIN_ENTITY_PREFETCH = "query.join.entityprefetch";
    /** Estimate whether to check a required star pattern before fetching the remaining attributes. */
    public static final String CONF_JOIN_COST_BASED_PREFETCH = "query.join.costbasedprefetch";
    /** Whether lookups of patterns whose object no other part of the query uses are counted, not read (ARCH.md 20.2.7, O26). */
    public static final String CONF_JOIN_COUNT_UNUSED = "query.join.countunused";
    /**
     * Read a subject asked for by several lookups of one batch as one range (default false: on
     * the warm join benchmark it read 4 times the cells for no gain, ARCH.md 20.2.8, O21).
     */
    public static final String CONF_JOIN_SUBJECT_RANGES = "query.join.subjectranges";
    /** Narrow a pattern's scan to the prefix a {@code STRSTARTS} filter requires of its object (default true). */
    public static final String CONF_QUERY_PREFIX_RANGES = "query.prefixranges";
    /**
     * Merge joins (O22) read their lists in up to this many slices of the subject space, cut at
     * the store's split points and intersected on threads of their own (ARCH.md 20.4.2, O24;
     * default 4). 1 reads each list whole.
     */
    public static final String CONF_JOIN_MERGE_SLICES = "query.join.mergeslices";
    /**
     * A star pattern on its own ({@code ?x a :C}, the driver of a chain, a count without the entity
     * index) is read as a merge of one list when its {@code po} counter is at least this long:
     * subjects only, in slices on threads of their own (ARCH.md 20.4.3, O7a; default 10,000).
     * 0 leaves such patterns to RDF4J.
     */
    public static final String CONF_JOIN_MERGE_SINGLE = "query.join.mergesingle";
    /**
     * A batch of lookups whose ranges can't overlap (an entity chain's links, {@code (s, p, ?)}) is
     * read on up to this many threads, each reading, decoding and matching its share of the ranges
     * (ARCH.md 20.2.4, O16). Unset, the store's {@code Capabilities.lookupThreads()} applies: 4 on
     * RocksDB, 16 on Accumulo, 1 on HBase. 1 reads every batch on the query thread.
     */
    public static final String CONF_JOIN_LOOKUP_THREADS = "query.join.lookupthreads";
    /** Each of those threads gets at least this many lookups (default 256): a smaller batch is read on fewer. */
    public static final String CONF_JOIN_LOOKUP_THREAD_KEYS = "query.join.lookupthreadkeys";
    /**
     * An entity prefetch fetches its next window on another thread while the current one is
     * joined, from its second window on (ARCH.md 20.2.4, O16). Unset, it is on where lookups are
     * read on several threads ({@code Capabilities.lookupThreads()} over 1: RocksDB and Accumulo),
     * off on HBase until measured.
     */
    public static final String CONF_JOIN_PREFETCH_AHEAD = "query.join.prefetchahead";
    /**
     * Narrow a pattern's scan to the values a comparison filter on its object allows, one range
     * per stored datatype, when the store's datatype markers say every type sorts like its values
     * (ARCH.md 20.3.5, O14; default true).
     */
    public static final String CONF_QUERY_VALUE_RANGES = "query.valueranges";
    /**
     * How many cells of a pattern's value ranges are counted, at most, to estimate it for join
     * ordering (ARCH.md 20.3.6, O25; default 10,000). Ranges with fewer cells are estimated at
     * their count; ranges that reach it like their whole predicate. 0 counts nothing and
     * estimates a tenth of the predicate.
     */
    public static final String CONF_QUERY_VALUE_RANGE_COUNT = "query.valueranges.count";
    /**
     * Whether value-range planning uses the per-predicate histograms stored in {@code eval}
     * (family {@code h}) above the counting cap (ARCH.md 20.3.10, O36). On by default.
     */
    public static final String CONF_QUERY_VALUE_RANGE_HISTOGRAMS = "query.valueranges.histograms";
    /** Enable buffered Sail transactions with rollback, journal, and optimistic concurrency control (default false). */
    public static final String CONF_TX_ENABLED = "tx.enabled";
    /** Persist commits through the {@code <prefix>txlog} crash-recovery journal when transactions are enabled (default true). */
    public static final String CONF_TX_JOURNAL = "tx.journal";
    /** Optimistic concurrency lock granularity when transactions are enabled: {@code none}, {@code graph} (default), or {@code subject}. */
    public static final String CONF_TX_LOCKING = "tx.locking";
    /** Maximum buffered operations per transaction before failing fast (default 100,000). */
    public static final String CONF_TX_MAX_BUFFER = "tx.maxbuffer";
    /** Lease duration in milliseconds for transaction locks and uncommitted journal recovery (default 30,000). */
    public static final String CONF_TX_LOCK_LEASE_MS = "tx.lockleasems";
    /** Maximum distinct subject locks in {@code subject} locking mode before failing fast (default 1,000). */
    public static final String CONF_TX_MAX_SUBJECT_LOCKS = "tx.maxsubjectlocks";
    /** Periodic background recovery interval in milliseconds for expired journal entries (default 60,000; 0 disables). */
    public static final String CONF_TX_RECOVERY_INTERVAL_MS = "tx.recoveryintervalms";
    /**
     * Enable seqlock read-verify-retry consistency on backends without native snapshots (Accumulo,
     * HBase) when {@code tx.enabled=true} and {@code tx.locking != none}, so read-only queries
     * never return half-applied commits (default true).
     */
    public static final String CONF_TX_CONSISTENT_READS = "tx.consistentreads";
    /** Maximum retry attempts for a consistent read when an overlapping commit is in progress (default 5). */
    public static final String CONF_TX_CONSISTENT_READ_RETRIES = "tx.consistentreadretries";
    /** Maximum time in milliseconds a consistent read waits/retries for an active commit (default 5,000). */
    public static final String CONF_TX_CONSISTENT_READ_WAIT_MS = "tx.consistentreadwaitms";
    /** Maximum rows/statements buffered per consistent read before failing fast (default 100,000; 0 = unlimited). */
    public static final String CONF_TX_CONSISTENT_READ_MAX_ROWS = "tx.consistentreadmaxrows";
    /**
     * Merge joins of a star's constant patterns (ARCH.md 20.4.1, O22): a pattern {@code ?x p o}
     * whose list of subjects is at most this many times the shortest such list of the star is
     * read in subject order and intersected with it, instead of being looked up once per row.
     * About the cost of one lookup over the cost of one cell read in sequence; 0 turns it off.
     */
    public static final String CONF_JOIN_MERGE_RATIO = "query.join.mergeratio";
    /** Maintain the full-text index (table {@code <prefix>text}). */
    public static final String CONF_INDEX_TEXT = "index.text";
    /** Predicates whose text literals are indexed; empty means every text literal. */
    public static final String CONF_INDEX_TEXT_PREDICATES = "index.text.predicates";
    /** Maintain the geospatial index (table {@code <prefix>geo}). */
    public static final String CONF_INDEX_GEO = "index.geo";
    /**
     * Maintain the entity index (table {@code <prefix>entity}, ARCH.md 20.4.4, O23): every
     * statement's subject, filed under its predicate and object in one of a fixed number of
     * shards, so that a star's constant patterns can be intersected shard by shard.
     */
    public static final String CONF_INDEX_ENTITY = "index.entity";
    /**
     * How many shards the entity index has (default 16). Part of its definition: changing it
     * means a rebuild. A shard is one row, which no backend splits, so about one per 200 M
     * triples of the store's expected size.
     */
    public static final String CONF_INDEX_ENTITY_SHARDS = "index.entity.shards";
    /**
     * Let the servers intersect the entity index's shards when they can (Accumulo with Tripatha's
     * iterator jar; default true). Off, merge joins intersect the shards on the client.
     */
    public static final String CONF_QUERY_ENTITY_SERVERS = "query.entityindex.servers";
    /** Rebuild indexes that are not ready (enabled on existing data, or redefined) when the store starts. */
    public static final String CONF_INDEX_REBUILD = "index.rebuild";
    /**
     * The id of a loader rebuild job (ARCH.md 20.6.5, O5): the store marks the indexes that aren't
     * ready BUILDING for that job, clears the redefined ones, and leaves building them to the job.
     */
    public static final String CONF_INDEX_REBUILD_JOB = "index.rebuild.job";
    /**
     * How often a store re-reads its indexes' states, in milliseconds (default 60,000; 0 or less:
     * never), so readers use an index a rebuild job made ready without a restart.
     */
    public static final String CONF_INDEX_STATE_REFRESH = "index.state.refresh";
    /**
     * Let text search size a word past its probe by the text index's posting counts, when they are
     * complete (ARCH.md 20.3.8, O6; default true). Off, every large word looks alike, as before.
     */
    public static final String CONF_QUERY_TEXT_COUNTS = "query.textcounts";
    /**
     * Read the counters a query's join ordering needs together, before it starts (ARCH.md
     * 20.2.6; default true): one round trip instead of one per pattern.
     */
    public static final String CONF_QUERY_STATS_PREFETCH = "query.stats.prefetch";
    /** Let queries use the secondary indexes (they are still maintained when this is false). */
    public static final String CONF_USE_INDEX = "query.useindex";
    public static final String CONF_OFFSET = "query.offset";
    public static final String CONF_LIMIT = "query.limit";
    public static final String CONF_QUERYPLAN_FLAG = "query.printqueryplan";
    public static final String CONF_QUERY_AUTH = "query.auth";
    public static final String CONF_RESULT_FORMAT = "query.resultformat";
    public static final String CONF_CV = "conf.cv";
    public static final String CONF_TBL_SPO = "tbl.spo";
    public static final String CONF_TBL_PO = "tbl.po";
    public static final String CONF_TBL_OSP = "tbl.osp";
    public static final String CONF_TBL_NS = "tbl.ns";
    public static final String CONF_TBL_EVAL = "tbl.eval";
    /**
     * The hashed row layout (prefix {@code spo} rows with a hash of the subject, {@code po} rows
     * with one of the predicate).
     *
     * @deprecated it doesn't spread hot keys (every row of a predicate gets the same prefix), costs 33 bytes per {@code spo} and {@code po} row, and graph sizes and merge joins refuse it (ARCH.md 20.8, O9). Stores on it keep working.
     */
    @Deprecated
    public static final String CONF_PREFIX_ROW_WITH_HASH = "tbl.hashprefix";
    public static final String STATS_PUSH_EMPTY_RDFTYPE_DOWN = "conf.stats.rdftype.down";
    public static final String INFER_INCLUDE_ALL_VALUES_FROM = "infer.include.allvaluesfrom";
    public static final String INFER_INCLUDE_DOMAIN_RANGE = "infer.include.domainrange";
    public static final String INFER_INCLUDE_HAS_SELF = "infer.include.hasself";
    public static final String INFER_INCLUDE_HAS_VALUE = "infer.include.hasvalue";
    public static final String INFER_INCLUDE_INTERSECTION_OF = "infer.include.intersectionof";
    public static final String INFER_INCLUDE_INVERSEOF = "infer.include.inverseof";
    public static final String INFER_INCLUDE_ONE_OF = "infer.include.oneof";
    public static final String INFER_INCLUDE_PROPERTY_CHAIN = "infer.include.propertychain";
    public static final String INFER_INCLUDE_REFLEXIVE_PROP = "infer.include.reflexiveprop";
    public static final String INFER_INCLUDE_SOME_VALUES_FROM = "infer.include.somevaluesfrom";
    public static final String INFER_INCLUDE_SAME_AS = "infer.include.sameas";
    public static final String INFER_INCLUDE_SUBCLASSOF = "infer.include.subclassof";
    public static final String INFER_INCLUDE_SUBPROPOF = "infer.include.subpropof";
    public static final String INFER_INCLUDE_SYMMPROP = "infer.include.symmprop";
    public static final String INFER_INCLUDE_TRANSITIVEPROP = "infer.include.transprop";

    public static final String RDF_DAO_CLASS = "class.rdf.dao";
    public static final String RDF_EVAL_STATS_DAO_CLASS = "class.rdf.evalstats";

    public static final String REGEX_SUBJECT = "query.regex.subject";
    public static final String REGEX_PREDICATE = "query.regex.predicate";
    public static final String REGEX_OBJECT = "query.regex.object";
    private static final String[] EMPTY_STR_ARR = new String[0];

    private TableLayoutStrategy tableLayoutStrategy = new TablePrefixLayoutStrategy();

    public RdfCloudTripleStoreConfiguration() {
    }

    public RdfCloudTripleStoreConfiguration(final Configuration other) {
        super(other);
        if (other instanceof RdfCloudTripleStoreConfiguration) {
            setTableLayoutStrategy(((RdfCloudTripleStoreConfiguration) other).getTableLayoutStrategy());
        }
    }

    @Override
    public abstract RdfCloudTripleStoreConfiguration clone();

    public TableLayoutStrategy getTableLayoutStrategy() {
        return tableLayoutStrategy;
    }

    public void setTableLayoutStrategy(final TableLayoutStrategy tableLayoutStrategy) {
        if (tableLayoutStrategy != null) {
            this.tableLayoutStrategy = tableLayoutStrategy;
        } else {
            this.tableLayoutStrategy = new TablePrefixLayoutStrategy(); //default
        }
        set(CONF_TBL_SPO, this.tableLayoutStrategy.getSpo());
        set(CONF_TBL_PO, this.tableLayoutStrategy.getPo());
        set(CONF_TBL_OSP, this.tableLayoutStrategy.getOsp());
        set(CONF_TBL_NS, this.tableLayoutStrategy.getNs());
        set(CONF_TBL_EVAL, this.tableLayoutStrategy.getEval());
    }

    public Long getTtl() {
        final String val = get(CONF_TTL);
        if (val != null) {
            return Long.valueOf(val);
        }
        return null;
    }

    public void setTtl(final Long ttl) {
        Preconditions.checkNotNull(ttl);
        Preconditions.checkArgument(ttl >= 0, "ttl must be non negative");
        set(CONF_TTL, ttl.toString());
    }

    public Long getStartTime() {
        final String val = get(CONF_STARTTIME);
        if (val != null) {
            return Long.valueOf(val);
        }
        return null;
    }

    public void setStartTime(final Long startTime) {
        Preconditions.checkNotNull(startTime);
        Preconditions.checkArgument(startTime >= 0, "startTime must be non negative");
        set(CONF_STARTTIME, startTime.toString());
    }

    public Integer getNumThreads() {
        return getInt(CONF_NUM_THREADS, 2);
    }

    public void setNumThreads(final Integer numThreads) {
        Preconditions.checkNotNull(numThreads);
        Preconditions.checkArgument(numThreads > 0, "numThreads must be greater than 0");
        setInt(CONF_NUM_THREADS, numThreads);
    }

    public Boolean isPerformant() {
        return getBoolean(CONF_PERFORMANT, true);
    }

    public void setPerformant(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(CONF_PERFORMANT, val);
    }

    public Boolean isInfer() {
        return getBoolean(CONF_INFER, false);
    }

    public void setInfer(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(CONF_INFER, val);
    }

    public Boolean isUseStats() {
        return getBoolean(CONF_USE_STATS, true);
    }

    public void setUseStats(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(CONF_USE_STATS, val);
    }

    public boolean isTextIndex() {
        return getBoolean(CONF_INDEX_TEXT, false);
    }

    public void setTextIndex(final boolean enabled) {
        setBoolean(CONF_INDEX_TEXT, enabled);
    }

    /** The predicate IRIs whose text literals are indexed; empty means all of them. */
    public List<String> getTextIndexPredicates() {
        final List<String> predicates = new ArrayList<>();
        for (final String p : getTrimmedStrings(CONF_INDEX_TEXT_PREDICATES)) {
            if (!p.isEmpty()) {
                predicates.add(p);
            }
        }
        return Collections.unmodifiableList(predicates);
    }

    public void setTextIndexPredicates(final Collection<String> predicates) {
        Preconditions.checkNotNull(predicates);
        setStrings(CONF_INDEX_TEXT_PREDICATES, predicates.toArray(new String[0]));
    }

    public boolean isGeoIndex() {
        return getBoolean(CONF_INDEX_GEO, false);
    }

    public void setGeoIndex(final boolean enabled) {
        setBoolean(CONF_INDEX_GEO, enabled);
    }

    public boolean isEntityIndex() {
        return getBoolean(CONF_INDEX_ENTITY, false);
    }

    public void setEntityIndex(final boolean enabled) {
        setBoolean(CONF_INDEX_ENTITY, enabled);
    }

    public int getEntityIndexShards() {
        return getInt(CONF_INDEX_ENTITY_SHARDS, 16);
    }

    public void setEntityIndexShards(final int shards) {
        setInt(CONF_INDEX_ENTITY_SHARDS, shards);
    }

    public boolean isEntityIndexServers() {
        return getBoolean(CONF_QUERY_ENTITY_SERVERS, true);
    }

    public void setEntityIndexServers(final boolean enabled) {
        setBoolean(CONF_QUERY_ENTITY_SERVERS, enabled);
    }

    public boolean isRebuildIndexes() {
        return getBoolean(CONF_INDEX_REBUILD, false);
    }

    public void setRebuildIndexes(final boolean rebuild) {
        setBoolean(CONF_INDEX_REBUILD, rebuild);
    }

    /** The loader rebuild job this store belongs to, or null. */
    public String getIndexRebuildJob() {
        final String job = get(CONF_INDEX_REBUILD_JOB);
        return job == null || job.isBlank() ? null : job;
    }

    public void setIndexRebuildJob(final String job) {
        set(CONF_INDEX_REBUILD_JOB, job);
    }

    public long getIndexStateRefresh() {
        return getLong(CONF_INDEX_STATE_REFRESH, 60_000L);
    }

    public void setIndexStateRefresh(final long millis) {
        setLong(CONF_INDEX_STATE_REFRESH, millis);
    }

    public boolean isStatsPrefetch() {
        return getBoolean(CONF_QUERY_STATS_PREFETCH, true);
    }

    public void setStatsPrefetch(final boolean prefetch) {
        setBoolean(CONF_QUERY_STATS_PREFETCH, prefetch);
    }

    public boolean isTextCounts() {
        return getBoolean(CONF_QUERY_TEXT_COUNTS, true);
    }

    public void setTextCounts(final boolean use) {
        setBoolean(CONF_QUERY_TEXT_COUNTS, use);
    }

    public boolean isUseIndex() {
        return getBoolean(CONF_USE_INDEX, true);
    }

    public void setUseIndex(final boolean use) {
        setBoolean(CONF_USE_INDEX, use);
    }

    public Boolean isPrefixRowsWithHash() {
        return getBoolean(CONF_PREFIX_ROW_WITH_HASH, false);
    }

    /** @deprecated it doesn't spread hot keys (every row of a predicate gets the same prefix), costs 33 bytes per {@code spo} and {@code po} row, and graph sizes and merge joins refuse it (ARCH.md 20.8, O9). Stores on it keep working; a new store should leave it off. */
    @Deprecated
    public void setPrefixRowsWithHash(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(CONF_PREFIX_ROW_WITH_HASH, val);
    }

    public String getTablePrefix() {
        return get(CONF_TBL_PREFIX, RdfCloudTripleStoreConstants.TBL_PRFX_DEF);
    }

    public void setTablePrefix(final String tablePrefix) {
        Preconditions.checkNotNull(tablePrefix);
        set(CONF_TBL_PREFIX, tablePrefix);
        setTableLayoutStrategy(new TablePrefixLayoutStrategy(tablePrefix)); //TODO: Should we change the layout strategy
    }

    public Integer getBatchSize() {
        final String val = get(CONF_BATCH_SIZE);
        if (val != null) {
            return Integer.valueOf(val);
        }
        return null;
    }

    public void setBatchSize(final Long batchSize) {
        Preconditions.checkNotNull(batchSize);
        Preconditions.checkArgument(batchSize > 0, "Batch Size must be greater than 0");
        setLong(CONF_BATCH_SIZE, batchSize);
    }

    public Long getOffset() {
        final String val = get(CONF_OFFSET);
        if (val != null) {
            return Long.valueOf(val);
        }
        return null;
    }

    public void setOffset(final Long offset) {
        Preconditions.checkNotNull(offset);
        Preconditions.checkArgument(offset >= 0, "offset must be positive");
        setLong(CONF_OFFSET, offset);
    }

    public Long getLimit() {
        final String val = get(CONF_LIMIT);
        if (val != null) {
            return Long.valueOf(val);
        }
        return null;
    }

    public void setLimit(final Long limit) {
        Preconditions.checkNotNull(limit);
        Preconditions.checkArgument(limit >= 0, "limit must be positive");
        setLong(CONF_LIMIT, limit);
    }

    public Boolean isDisplayQueryPlan() {
        return getBoolean(CONF_QUERYPLAN_FLAG, false);
    }

    public void setDisplayQueryPlan(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(CONF_QUERYPLAN_FLAG, val);
    }

    /**
     * @return
     * @deprecated
     */
    @Deprecated
    public String getAuth() {
        return Joiner.on(",").join(getAuths());
    }

    /**
     * @param auth
     * @deprecated
     */
    @Deprecated
    public void setAuth(final String auth) {
        Preconditions.checkNotNull(auth);
        setStrings(CONF_QUERY_AUTH, auth);
    }

    public String[] getAuths() {
        return getStrings(CONF_QUERY_AUTH, EMPTY_STR_ARR);
    }

    public void setAuths(final String... auths) {
        Preconditions.checkNotNull(auths);
        setStrings(CONF_QUERY_AUTH, auths);
    }

    public String getEmit() {
        return get(CONF_RESULT_FORMAT);
    }

    public void setEmit(final String emit) {
        Preconditions.checkNotNull(emit);
        set(CONF_RESULT_FORMAT, emit);
    }

    public String getCv() {
        return get(CONF_CV);
    }

    public void setCv(final String cv) {
        Preconditions.checkNotNull(cv);
        set(CONF_CV, cv);
    }

    public Boolean isUseCompositeCardinality() {
        return getBoolean(CONF_USE_COMPOSITE, true);
    }

    public void setCompositeCardinality(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(CONF_USE_COMPOSITE, val);
    }

    public Boolean isStatsPushEmptyRdftypeDown() {
        return getBoolean(STATS_PUSH_EMPTY_RDFTYPE_DOWN, false);
    }

    public void setStatsPushEmptyRdftypeDown(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(STATS_PUSH_EMPTY_RDFTYPE_DOWN, val);
    }

    /**
     * @return {@code true} if owl:allValuesFrom inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferAllValuesFrom() {
        return getBoolean(INFER_INCLUDE_ALL_VALUES_FROM, true);
    }

    /**
     * Sets whether owl:allValuesFrom inferencing is enabled or disabled.
     * @param value {@code true} if owl:allValuesFrom inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferAllValuesFrom(final Boolean value) {
        Preconditions.checkNotNull(value);
        setBoolean(INFER_INCLUDE_ALL_VALUES_FROM, value);
    }

    /**
     * @return {@code true} if rdfs:domain and rdfs:range inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferDomainRange() {
        return getBoolean(INFER_INCLUDE_DOMAIN_RANGE, true);
    }

    /**
     * Sets whether rdfs:domain and rdfs:range inferencing is enabled or disabled.
     * @param val {@code true} if rdfs:domain/range inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferDomainRange(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(INFER_INCLUDE_DOMAIN_RANGE, val);
    }

    /**
     * @return {@code true} if owl:hasSelf inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferHasSelf() {
        return getBoolean(INFER_INCLUDE_HAS_SELF, true);
    }

    /**
     * Sets whether owl:hasSelf inferencing is enabled or disabled.
     * @param val {@code true} if owl:hasSelf inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferHasSelf(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(INFER_INCLUDE_HAS_SELF, val);
    }

    /**
     * @return {@code true} if owl:hasValue inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferHasValue() {
        return getBoolean(INFER_INCLUDE_HAS_VALUE, true);
    }

    /**
     * Sets whether owl:hasValue inferencing is enabled or disabled.
     * @param value {@code true} if owl:hasValue inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferHasValue(final Boolean value) {
        Preconditions.checkNotNull(value);
        setBoolean(INFER_INCLUDE_HAS_VALUE, value);
    }

    /**
     * @return {@code true} if owl:intersectionOf inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferIntersectionOf() {
        return getBoolean(INFER_INCLUDE_INTERSECTION_OF, true);
    }

    /**
     * Sets whether owl:intersectionOf inferencing is enabled or disabled.
     * @param value {@code true} if owl:intersectionOf inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferIntersectionOf(final Boolean value) {
        Preconditions.checkNotNull(value);
        setBoolean(INFER_INCLUDE_INTERSECTION_OF, value);
    }

    /**
     * @return {@code true} if owl:inverseOf inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferInverseOf() {
        return getBoolean(INFER_INCLUDE_INVERSEOF, true);
    }

    /**
     * Sets whether owl:inverseOf inferencing is enabled or disabled.
     * @param val {@code true} if owl:inverseOf inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferInverseOf(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(INFER_INCLUDE_INVERSEOF, val);
    }

    /**
     * @return {@code true} if owl:oneOf inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferOneOf() {
        return getBoolean(INFER_INCLUDE_ONE_OF, true);
    }

    /**
     * Sets whether owl:oneOf inferencing is enabled or disabled.
     * @param value {@code true} if owl:oneOf inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferOneOf(final Boolean value) {
        Preconditions.checkNotNull(value);
        setBoolean(INFER_INCLUDE_ONE_OF, value);
    }

    /**
     * @return {@code true} if owl:propertyChainAxiom inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferPropertyChain() {
        return getBoolean(INFER_INCLUDE_PROPERTY_CHAIN, true);
    }

    /**
     * Sets whether owl:propertyChainAxiom inferencing is enabled or disabled.
     * @param value {@code true} if owl:propertyChainAxiom inferencing is
     * enabled. {@code false} otherwise.
     */
    public void setInferPropertyChain(final Boolean value) {
        Preconditions.checkNotNull(value);
        setBoolean(INFER_INCLUDE_PROPERTY_CHAIN, value);
    }

    /**
     * @return {@code true} if owl:ReflexiveProperty inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferReflexiveProperty() {
        return getBoolean(INFER_INCLUDE_REFLEXIVE_PROP, true);
    }

    /**
     * Sets whether owl:ReflexiveProperty inferencing is enabled or disabled.
     * @param value {@code true} if owl:ReflexiveProperty inferencing is
     * enabled. {@code false} otherwise.
     */
    public void setInferReflexiveProperty(final Boolean value) {
        Preconditions.checkNotNull(value);
        setBoolean(INFER_INCLUDE_REFLEXIVE_PROP, value);
    }

    /**
     * @return {@code true} if owl:sameAs inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferSameAs() {
        return getBoolean(INFER_INCLUDE_SAME_AS, true);
    }

    /**
     * Sets whether owl:sameAs inferencing is enabled or disabled.
     * @param value {@code true} if owl:sameAs inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferSameAs(final Boolean value) {
        Preconditions.checkNotNull(value);
        setBoolean(INFER_INCLUDE_SAME_AS, value);
    }

    /**
     * @return {@code true} if owl:someValuesFrom inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferSomeValuesFrom() {
        return getBoolean(INFER_INCLUDE_SOME_VALUES_FROM, true);
    }

    /**
     * Sets whether owl:someValuesFrom inferencing is enabled or disabled.
     * @param value {@code true} if owl:someValuesFrom inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferSomeValuesFrom(final Boolean value) {
        Preconditions.checkNotNull(value);
        setBoolean(INFER_INCLUDE_SOME_VALUES_FROM, value);
    }

    /**
     * @return {@code true} if rdfs:subClassOf inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferSubClassOf() {
        return getBoolean(INFER_INCLUDE_SUBCLASSOF, true);
    }

    /**
     * Sets whether rdfs:subClassOf inferencing is enabled or disabled.
     * @param val {@code true} if rdfs:subClassOf inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferSubClassOf(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(INFER_INCLUDE_SUBCLASSOF, val);
    }

    /**
     * @return {@code true} if rdfs:subPropertyOf inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferSubPropertyOf() {
        return getBoolean(INFER_INCLUDE_SUBPROPOF, true);
    }

    /**
     * Sets whether rdfs:subPropertyOf inferencing is enabled or disabled.
     * @param val {@code true} if rdfs:subPropertyOf inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferSubPropertyOf(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(INFER_INCLUDE_SUBPROPOF, val);
    }

    /**
     * @return {@code true} if owl:SymmetricProperty inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferSymmetricProperty() {
        return getBoolean(INFER_INCLUDE_SYMMPROP, true);
    }

    /**
     * Sets whether owl:SymmetricProperty inferencing is enabled or disabled.
     * @param val {@code true} if owl:SymmetricProperty inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferSymmetricProperty(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(INFER_INCLUDE_SYMMPROP, val);
    }

    /**
     * @return {@code true} if owl:TransitiveProperty inferencing is enabled.
     * {@code false} otherwise. Defaults to {@code true} if nothing is
     * specified.
     */
    public Boolean isInferTransitiveProperty() {
        return getBoolean(INFER_INCLUDE_TRANSITIVEPROP, true);
    }

    /**
     * Sets whether owl:TransitiveProperty inferencing is enabled or disabled.
     * @param val {@code true} if owl:TransitiveProperty inferencing is enabled.
     * {@code false} otherwise.
     */
    public void setInferTransitiveProperty(final Boolean val) {
        Preconditions.checkNotNull(val);
        setBoolean(INFER_INCLUDE_TRANSITIVEPROP, val);
    }

    public void setRdfEvalStatsDaoClass(final Class<? extends RdfEvalStatsDAO> rdfEvalStatsDaoClass) {
        Preconditions.checkNotNull(rdfEvalStatsDaoClass);
        setClass(RDF_EVAL_STATS_DAO_CLASS, rdfEvalStatsDaoClass, RdfEvalStatsDAO.class);
    }

    public Class<? extends RdfEvalStatsDAO> getRdfEvalStatsDaoClass() {
        return getClass(RDF_EVAL_STATS_DAO_CLASS, null, RdfEvalStatsDAO.class);
    }

    public String getRegexSubject() {
        return get(REGEX_SUBJECT);
    }

    public void setRegexSubject(final String regexSubject) {
        Preconditions.checkNotNull(regexSubject);
        set(REGEX_SUBJECT, regexSubject);
    }

    public String getRegexPredicate() {
        return get(REGEX_PREDICATE);
    }

    public void setRegexPredicate(final String regex) {
        Preconditions.checkNotNull(regex);
        set(REGEX_PREDICATE, regex);
    }

    public String getRegexObject() {
        return get(REGEX_OBJECT);
    }

    public void setRegexObject(final String regex) {
        Preconditions.checkNotNull(regex);
        set(REGEX_OBJECT, regex);
    }

    /** @return left rows per batched join lookup (default 1000); 1 or less means no batching. */
    public int getJoinBatchSize() {
        return getInt(CONF_JOIN_BATCH_SIZE, 1000);
    }

    public void setJoinBatchSize(final int size) {
        setInt(CONF_JOIN_BATCH_SIZE, size);
    }

    /** @return most statements a single join batch may hold in memory (default 100,000). */
    public int getJoinPrefetchLimit() {
        return getInt(CONF_JOIN_PREFETCH_LIMIT, 100_000);
    }

    public void setJoinPrefetchLimit(final int limit) {
        setInt(CONF_JOIN_PREFETCH_LIMIT, limit);
    }

    /** @return whether entity chains are prefetched (default true); needs join batching on too. */
    public boolean isJoinEntityPrefetch() {
        return getBoolean(CONF_JOIN_ENTITY_PREFETCH, true);
    }

    public void setJoinEntityPrefetch(final boolean enabled) {
        setBoolean(CONF_JOIN_ENTITY_PREFETCH, enabled);
    }

    public boolean isJoinCostBasedPrefetch() {
        return getBoolean(CONF_JOIN_COST_BASED_PREFETCH, false);
    }

    public void setJoinCostBasedPrefetch(final boolean enabled) {
        setBoolean(CONF_JOIN_COST_BASED_PREFETCH, enabled);
    }

    /**
     * @return whether the lookups of a pattern whose object no other part of the query uses are
     *         counted by the store instead of read (ARCH.md 20.2.7, O26; default true)
     */
    public boolean isJoinCountUnused() {
        return getBoolean(CONF_JOIN_COUNT_UNUSED, true);
    }

    public void setJoinCountUnused(final boolean enabled) {
        setBoolean(CONF_JOIN_COUNT_UNUSED, enabled);
    }

    /** Whether a subject asked for by several lookups of one batch is read as one range. */
    public boolean isJoinSubjectRanges() {
        return getBoolean(CONF_JOIN_SUBJECT_RANGES, false);
    }

    public void setJoinSubjectRanges(final boolean enabled) {
        setBoolean(CONF_JOIN_SUBJECT_RANGES, enabled);
    }

    /** @return how much longer than a star's shortest list a list may be and still be merged; 0 when merge joins are off. */
    public double getJoinMergeRatio() {
        return getDouble(CONF_JOIN_MERGE_RATIO, 0);
    }

    public void setJoinMergeRatio(final double ratio) {
        setDouble(CONF_JOIN_MERGE_RATIO, ratio);
    }

    /**
     * @return into how many slices of the subject space a merge join may cut its lists, each
     *         intersected on a thread of its own; 1 reads them whole on the query thread
     */
    public int getJoinMergeSlices() {
        return getInt(CONF_JOIN_MERGE_SLICES, 4);
    }

    public void setJoinMergeSlices(final int slices) {
        setInt(CONF_JOIN_MERGE_SLICES, slices);
    }

    /** @return how long a star pattern on its own must be to be read as a merge of one list; 0 when never. */
    public long getJoinMergeSingle() {
        return getLong(CONF_JOIN_MERGE_SINGLE, 10_000);
    }

    public void setJoinMergeSingle(final long length) {
        setLong(CONF_JOIN_MERGE_SINGLE, length);
    }

    /** See {@link #CONF_JOIN_LOOKUP_THREADS}; 1 when unset (the Sail's factory sets the store's default). */
    public int getJoinLookupThreads() {
        return Math.max(1, getInt(CONF_JOIN_LOOKUP_THREADS, 1));
    }

    public void setJoinLookupThreads(final int threads) {
        setInt(CONF_JOIN_LOOKUP_THREADS, threads);
    }

    public boolean isJoinPrefetchAhead() {
        return getBoolean(CONF_JOIN_PREFETCH_AHEAD, false);
    }

    public void setJoinPrefetchAhead(final boolean ahead) {
        setBoolean(CONF_JOIN_PREFETCH_AHEAD, ahead);
    }

    public int getJoinLookupThreadKeys() {
        return Math.max(1, getInt(CONF_JOIN_LOOKUP_THREAD_KEYS, 256));
    }

    public void setJoinLookupThreadKeys(final int keys) {
        setInt(CONF_JOIN_LOOKUP_THREAD_KEYS, keys);
    }

    /** Whether a {@code STRSTARTS} filter on a pattern's object narrows the pattern's scan to the prefix. */
    public boolean isPrefixRanges() {
        return getBoolean(CONF_QUERY_PREFIX_RANGES, true);
    }

    public void setPrefixRanges(final boolean enabled) {
        setBoolean(CONF_QUERY_PREFIX_RANGES, enabled);
    }

    /** Whether a comparison filter on a pattern's object narrows the pattern's scan to value ranges. */
    public boolean isValueRanges() {
        return getBoolean(CONF_QUERY_VALUE_RANGES, true);
    }

    public void setValueRanges(final boolean enabled) {
        setBoolean(CONF_QUERY_VALUE_RANGES, enabled);
    }

    /**
     * @return the most cells counted to estimate a pattern's value ranges, whatever the patterns
     *         joined with it; 0 counts none
     */
    public int getValueRangeCount() {
        return getInt(CONF_QUERY_VALUE_RANGE_COUNT, 1_000_000);
    }

    public void setValueRangeCount(final int cap) {
        setInt(CONF_QUERY_VALUE_RANGE_COUNT, cap);
    }

    /** Whether value-range planning reads histograms from {@code eval} when the store keeps them. */
    public boolean isValueRangeHistograms() {
        return getBoolean(CONF_QUERY_VALUE_RANGE_HISTOGRAMS, true);
    }

    public void setValueRangeHistograms(final boolean enabled) {
        setBoolean(CONF_QUERY_VALUE_RANGE_HISTOGRAMS, enabled);
    }

    /** Whether buffered Sail transactions (L1/L2/L3) are enabled on connections. */
    public boolean isTxEnabled() {
        return getBoolean(CONF_TX_ENABLED, false);
    }

    public void setTxEnabled(final boolean enabled) {
        setBoolean(CONF_TX_ENABLED, enabled);
    }

    /** Whether commits are journaled to {@code <prefix>txlog} for crash recovery (Level 2). */
    public boolean isTxJournal() {
        return getBoolean(CONF_TX_JOURNAL, true);
    }

    public void setTxJournal(final boolean enabled) {
        setBoolean(CONF_TX_JOURNAL, enabled);
    }

    /** Optimistic locking granularity ({@code none}, {@code graph}, or {@code subject}; Level 3). */
    public String getTxLocking() {
        return get(CONF_TX_LOCKING, "graph");
    }

    public void setTxLocking(final String mode) {
        set(CONF_TX_LOCKING, mode);
    }

    /** Maximum buffered operations allowed in one transaction before failing fast. */
    public int getTxMaxBuffer() {
        return Math.max(1, getInt(CONF_TX_MAX_BUFFER, 100_000));
    }

    public void setTxMaxBuffer(final int maxBuffer) {
        setInt(CONF_TX_MAX_BUFFER, maxBuffer);
    }

    /** Lease duration in milliseconds for optimistic locks and journal crash recovery. */
    public long getTxLockLeaseMs() {
        return Math.max(1_000L, getLong(CONF_TX_LOCK_LEASE_MS, 30_000L));
    }

    public void setTxLockLeaseMs(final long leaseMs) {
        setLong(CONF_TX_LOCK_LEASE_MS, leaseMs);
    }

    /** Maximum distinct subject locks allowed in {@code subject} locking mode. */
    public int getTxMaxSubjectLocks() {
        return Math.max(1, getInt(CONF_TX_MAX_SUBJECT_LOCKS, 1_000));
    }

    public void setTxMaxSubjectLocks(final int maxLocks) {
        setInt(CONF_TX_MAX_SUBJECT_LOCKS, maxLocks);
    }

    /** Periodic background recovery interval in milliseconds for expired {@code txlog} entries (0 disables). */
    public long getTxRecoveryIntervalMs() {
        return Math.max(0L, getLong(CONF_TX_RECOVERY_INTERVAL_MS, 60_000L));
    }

    public void setTxRecoveryIntervalMs(final long intervalMs) {
        setLong(CONF_TX_RECOVERY_INTERVAL_MS, intervalMs);
    }

    /** Whether seqlock read-verify-retry is enabled for reads on non-snapshot backends (default true). */
    public boolean isTxConsistentReads() {
        return getBoolean(CONF_TX_CONSISTENT_READS, true);
    }

    public void setTxConsistentReads(final boolean consistentReads) {
        setBoolean(CONF_TX_CONSISTENT_READS, consistentReads);
    }

    /** Maximum retries for consistent reads when an overlapping commit is active (default 5). */
    public int getTxConsistentReadRetries() {
        return Math.max(0, getInt(CONF_TX_CONSISTENT_READ_RETRIES, 5));
    }

    public void setTxConsistentReadRetries(final int retries) {
        setInt(CONF_TX_CONSISTENT_READ_RETRIES, retries);
    }

    /** Maximum wait budget in milliseconds for consistent reads while an overlapping commit applies (default 5,000). */
    public long getTxConsistentReadWaitMs() {
        return Math.max(0L, getLong(CONF_TX_CONSISTENT_READ_WAIT_MS, 5_000L));
    }

    public void setTxConsistentReadWaitMs(final long waitMs) {
        setLong(CONF_TX_CONSISTENT_READ_WAIT_MS, waitMs);
    }

    /** Maximum buffered rows/statements per consistent read (default 100,000; 0 = unlimited). */
    public int getTxConsistentReadMaxRows() {
        return Math.max(0, getInt(CONF_TX_CONSISTENT_READ_MAX_ROWS, 100_000));
    }

    public void setTxConsistentReadMaxRows(final int maxRows) {
        setInt(CONF_TX_CONSISTENT_READ_MAX_ROWS, maxRows);
    }
}
