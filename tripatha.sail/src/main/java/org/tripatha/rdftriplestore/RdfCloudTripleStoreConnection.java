package org.tripatha.rdftriplestore;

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

import java.util.function.Function;
import org.eclipse.rdf4j.query.algebra.evaluation.NativeTripleTermSource;
import org.eclipse.rdf4j.model.TripleTerm;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import java.util.HashSet;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.domain.RyaTypeRange;
import org.tripatha.api.domain.RyaValueRange;
import org.eclipse.rdf4j.common.iteration.UnionIteration;
import org.tripatha.api.domain.RyaSchema;
import org.tripatha.api.domain.RyaTripleTerm;
import org.tripatha.api.resolver.impl.TripleTermResolver;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.RyaStoreEvalStatsDAO;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.index.IndexCatalog;
import org.tripatha.store.tx.TxConflictException;
import org.tripatha.store.tx.TxCoordinator;
import org.tripatha.store.tx.TxLockManager;
import org.tripatha.store.tx.TxLockMode;
import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.api.domain.RyaAnyTypeRange;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.StatementMetadata;
import org.tripatha.api.persist.RdfEvalStatsDAO;
import org.tripatha.api.persist.RyaDAO;
import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.api.resolver.RdfToRyaConversions;
import org.tripatha.api.resolver.RyaToRdfConversions;
import org.tripatha.rdftriplestore.evaluation.AdaptivePredicateCache;
import org.tripatha.rdftriplestore.evaluation.BatchLookup;
import org.tripatha.rdftriplestore.evaluation.LookupKey;
import org.tripatha.rdftriplestore.evaluation.PredicateSliceSource;
import org.tripatha.rdftriplestore.evaluation.RdfCloudTripleStoreEvaluationStatistics;
import org.tripatha.rdftriplestore.evaluation.RyaDefaultStatistics;
import org.tripatha.rdftriplestore.evaluation.RyaEvaluationStrategy;
import org.tripatha.rdftriplestore.evaluation.RyaQueryOptimizerPipeline;
import org.tripatha.rdftriplestore.evaluation.SubjectMergeSource;
import org.tripatha.rdftriplestore.evaluation.ValueRangeOptimizer;
import org.tripatha.rdftriplestore.inference.InferenceEngine;
import org.tripatha.rdftriplestore.inference.InferenceOptimizer;
import org.tripatha.rdftriplestore.namespace.NamespaceManager;
import org.tripatha.rdftriplestore.stats.ApproxCountOptimizer;
import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.CloseableIteratorIteration;
import org.eclipse.rdf4j.common.iteration.ConvertingIteration;
import org.eclipse.rdf4j.common.iteration.FilterIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Namespace;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.query.Binding;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.Dataset;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.algebra.QueryRoot;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.TripleSource;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.impl.EmptyBindingSet;
import org.eclipse.rdf4j.sail.SailConflictException;
import org.eclipse.rdf4j.sail.SailException;
import org.eclipse.rdf4j.sail.UpdateContext;
import org.eclipse.rdf4j.sail.helpers.AbstractSailConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A connection to a {@link RdfCloudTripleStore}. Writes go straight to the DAO: there is no
 * transaction isolation, and rollback does not undo writes.
 *
 * <p>Each connection works on its own copy of the store configuration, so settings changed
 * through {@link #getConf()} (visibility of new statements, scan authorizations, inference)
 * affect this connection only.
 */
public class RdfCloudTripleStoreConnection<C extends RdfCloudTripleStoreConfiguration> extends AbstractSailConnection {
    private static final Logger log = LoggerFactory.getLogger(RdfCloudTripleStoreConnection.class);

    private final RdfCloudTripleStore<C> store;
    private final RyaDAO<C> ryaDAO;
    private final RdfEvalStatsDAO<C> rdfEvalStatsDAO;
    private final InferenceEngine inferenceEngine;
    private final NamespaceManager namespaceManager;
    private final C conf;
    /** Staged operations for the active transaction when {@code tx.enabled=true} (Level 1). */
    private TransactionBuffer txBuffer;
    /** Optimistic versions observed during the active transaction (Level 3 OCC). */
    private Map<String, Long> observedVersions;
    /** Native read snapshot for Level 4a Snapshot Isolation (e.g. RocksDB {@code Snapshot}). */
    private org.tripatha.store.spi.StoreSnapshot txSnapshot;
    /** Snapshots of reads outside a transaction, one per read, closed with its results or this connection. */
    private final Set<org.tripatha.store.spi.StoreSnapshot> querySnapshots = ConcurrentHashMap.newKeySet();
    /** Nesting depth inside an active seqlock consistent read (avoids double-buffering helper calls). */
    private int consistentReadDepth;
    /** Guards {@link #closingIterations} while cross-thread iteration closes (query timeouts) finish. */
    private final Object iterationCloseLock = new Object();
    private int closingIterations;

    @SuppressWarnings("unchecked")
    public RdfCloudTripleStoreConnection(final RdfCloudTripleStore<C> store, final C conf) throws SailException {
        super(store);
        this.store = store;
        this.conf = (C) conf.clone();
        this.ryaDAO = store.getRyaDAO();
        this.rdfEvalStatsDAO = store.getRdfEvalStatsDAO();
        this.inferenceEngine = store.getInferenceEngine();
        this.namespaceManager = store.getNamespaceManager();
        if (ryaDAO == null || !ryaDAO.isInitialized() || namespaceManager == null) {
            throw new SailException("The Tripatha store is not initialized");
        }
    }

    /** @return this connection's configuration; changes apply to this connection only. */
    public C getConf() {
        return conf;
    }

    public InferenceEngine getInferenceEngine() {
        return inferenceEngine;
    }

    // ------------------------------------------------------------------ writes

    @Override
    public void addStatement(final UpdateContext op, final Resource subject, final IRI predicate, final Value object,
            final Resource... contexts) throws SailException {
        if (observedVersions != null && subject != null) {
            final RyaIRI ryaSubject = RdfToRyaConversions.convertResource(subject);
            for (final Resource context : contextsOrDefault(contexts)) {
                observeScopeForWrite(ryaSubject, RdfToRyaConversions.convertResource(context));
            }
        }
        super.addStatement(op, subject, predicate, object, contexts);
    }

    @Override
    public void removeStatement(final UpdateContext op, final Resource subject, final IRI predicate, final Value object,
            final Resource... contexts) throws SailException {
        if (observedVersions != null) {
            final Resource[] normalized = contexts == null || contexts.length == 0 ? new Resource[0] : distinct(contexts);
            observeScopesForDelete(subject, normalized);
        }
        super.removeStatement(op, subject, predicate, object, contexts);
    }

    @Override
    protected void addStatementInternal(final Resource subject, final IRI predicate, final Value object,
            final Resource... contexts) throws SailException {
        final String cvString = conf.getCv();
        final byte[] cv = cvString == null ? null : cvString.getBytes(StandardCharsets.UTF_8);
        final List<RyaStatement> statements = new ArrayList<>();
        for (final Resource context : contextsOrDefault(contexts)) {
            statements.add(new RyaStatement(
                    RdfToRyaConversions.convertResource(subject),
                    RdfToRyaConversions.convertIRI(predicate),
                    RdfToRyaConversions.convertValue(object),
                    RdfToRyaConversions.convertResource(context),
                    null, new StatementMetadata(), cv));
        }
        if (txBuffer != null) {
            for (final RyaStatement st : statements) {
                observeScopeForWrite(st.getSubject(), st.getContext());
                txBuffer.stageAdd(st);
            }
            return;
        }
        try {
            ryaDAO.add(statements.iterator());
        } catch (final RyaDAOException e) {
            throw new SailException(e);
        }
    }

    @Override
    protected void removeStatementsInternal(final Resource subject, final IRI predicate, final Value object,
            final Resource... contexts) throws SailException {
        if (txBuffer != null) {
            final Resource[] normalized = contexts == null || contexts.length == 0 ? new Resource[0] : distinct(contexts);
            observeScopesForDelete(subject, normalized);
            txBuffer.stageDelete(subject, predicate, object, normalized);
            return;
        }
        try {
            if (contexts == null || contexts.length == 0) {
                ryaDAO.delete(pattern(subject, predicate, object, null), st -> true, conf);
                return;
            }
            for (final Resource context : distinct(contexts)) {
                if (context == null) {
                    // A null context in a Tripatha pattern means "any graph", so keep only default-graph matches.
                    ryaDAO.delete(pattern(subject, predicate, object, null), st -> st.getContext() == null, conf);
                } else {
                    ryaDAO.delete(pattern(subject, predicate, object, context), st -> true, conf);
                }
            }
        } catch (final RyaDAOException e) {
            throw new SailException(e);
        }
    }

    @Override
    protected void clearInternal(final Resource... contexts) throws SailException {
        if (txBuffer != null) {
            final Resource[] normalized = contexts == null || contexts.length == 0 ? new Resource[0] : distinct(contexts);
            observeScopesForClear(normalized);
            txBuffer.stageClear(normalized);
            return;
        }
        try {
            final RyaIRI[] graphs = new RyaIRI[contexts == null ? 0 : contexts.length];
            for (int i = 0; i < graphs.length; i++) {
                graphs[i] = RdfToRyaConversions.convertResource(normalizeContext(contexts[i]));
            }
            ryaDAO.dropGraph(conf, graphs);
        } catch (final RyaDAOException e) {
            throw new SailException(e);
        }
    }

    // ------------------------------------------------------------------ reads

    @Override
    protected boolean hasStatementInternal(final Resource subject, final IRI predicate, final Value object,
            final boolean includeInferred, final Resource... contexts) throws SailException {
        if (useConsistentReads()) {
            final Set<String> scopes = collectScopesForRead(subject, includeInferred, contexts);
            return executeConsistentRead(scopes, () -> {
                try (CloseableIteration<? extends Statement> it =
                        getStatementsDirect(conf, subject, predicate, object, includeInferred, contexts)) {
                    return it.hasNext();
                }
            });
        }
        return super.hasStatementInternal(subject, predicate, object, includeInferred, contexts);
    }

    @Override
    protected CloseableIteration<? extends Statement> getStatementsInternal(final Resource subject, final IRI predicate,
            final Value object, final boolean includeInferred, final Resource... contexts) throws SailException {
        if (useConsistentReads()) {
            final Set<String> scopes = collectScopesForRead(subject, includeInferred, contexts);
            final List<Statement> rows = executeConsistentRead(scopes, () -> {
                try (CloseableIteration<? extends Statement> it =
                        getStatementsDirect(conf, subject, predicate, object, includeInferred, contexts)) {
                    return drainConsistentRead(it, conf.getTxConsistentReadMaxRows());
                }
            });
            return new CloseableIteratorIteration<>(rows.iterator());
        }
        if (consistentReadDepth == 0) {
            observeScopesForRead(subject, contexts);
        }
        return withQuerySnapshot(snapshot -> getStatementsDirect(
                snapshotConf(snapshot), subject, predicate, object, includeInferred, contexts));
    }

    private CloseableIteration<? extends Statement> getStatementsDirect(final C readConf, final Resource subject,
            final IRI predicate, final Value object, final boolean includeInferred, final Resource... contexts)
            throws SailException {
        // Inferred lookups go through the query engine, which only supports "all graphs" here;
        // a context-restricted lookup (ADD/COPY/MOVE, the default graph) returns stored statements.
        if (includeInferred && conf.isInfer() && inferenceEngine != null && (contexts == null || contexts.length == 0)) {
            return inferredStatements(subject, predicate, object);
        }
        final CloseableIteration<? extends Statement> base =
                new StoreTripleSource<>(readConf, ryaDAO).getStatements(subject, predicate, object, contexts);
        if (txBuffer != null && !txBuffer.isEmpty()) {
            return txBuffer.overlay(base, subject, predicate, object, contexts);
        }
        return base;
    }

    /**
     * Evaluates the pattern, across all graphs, through the query engine so that inferred
     * statements are included.
     */
    private CloseableIteration<? extends Statement> inferredStatements(final Resource subject, final IRI predicate,
            final Value object) {
        final Var s = var("s", subject);
        final Var p = var("p", predicate);
        final Var o = var("o", object);
        final Var c = new Var("c");
        final CloseableIteration<? extends BindingSet> results =
                evaluateInternal(new StatementPattern(s, p, o, c), null, EmptyBindingSet.getInstance(), true);
        final ValueFactory vf = store.getValueFactory();
        return new ConvertingIteration<BindingSet, Statement>(results) {
            @Override
            protected Statement convert(final BindingSet bs) {
                final Resource subj = (Resource) value(s, bs);
                final IRI pred = (IRI) value(p, bs);
                final Value obj = value(o, bs);
                final Value ctx = value(c, bs);
                return ctx == null ? vf.createStatement(subj, pred, obj) : vf.createStatement(subj, pred, obj, (Resource) ctx);
            }
        };
    }

    private static Var var(final String name, final Value value) {
        return value == null ? new Var(name) : new Var(name, value);
    }

    private static Value value(final Var var, final BindingSet bs) {
        return var.hasValue() ? var.getValue() : bs.getValue(var.getName());
    }

    /**
     * Plans {@code tupleExpr} through Tripatha's full optimizer pipeline and precompiler (annotating
     * join algorithms and cardinality estimates) without executing any data scans.
     */
    public String explain(final TupleExpr tupleExpr, final Dataset dataset, final BindingSet bindings,
            final boolean includeInferred) throws SailException {
        return plan(tupleExpr, dataset, bindings, includeInferred, null).optimized().toString();
    }

    private record Planned(TupleExpr optimized, QueryEvaluationStep step) {
    }

    /**
     * Returns {@code true} if {@code expr} has multiple pattern-owning projection scopes,
     * {@code UNION}, {@code EXISTS}, or {@code MINUS} blocks that may re-probe the same lookups
     * across blocks (ARCH.md 20.3.20, O52f; refined in O55b so wrapper projections like
     * {@code SELECT ... { { SELECT ... GROUP BY ... } } ORDER BY ...} do not trigger multi-block
     * caching).
     */
    private static boolean hasMultiBlockReuse(final TupleExpr expr) {
        final boolean[] multi = {false};
        final int[] patternScopes = {0};
        expr.visit(new org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor<RuntimeException>() {
            private boolean scopeHasPattern = false;

            @Override
            public void meet(final org.eclipse.rdf4j.query.algebra.Projection node) {
                final boolean parentHasPattern = scopeHasPattern;
                scopeHasPattern = false;
                super.meet(node);
                if (scopeHasPattern && ++patternScopes[0] > 1) {
                    multi[0] = true;
                }
                scopeHasPattern = parentHasPattern;
            }

            @Override
            public void meet(final StatementPattern node) {
                scopeHasPattern = true;
            }

            @Override
            public void meet(final org.eclipse.rdf4j.query.algebra.Union node) {
                multi[0] = true;
            }

            @Override
            public void meet(final org.eclipse.rdf4j.query.algebra.Exists node) {
                multi[0] = true;
            }

            @Override
            public void meet(final org.eclipse.rdf4j.query.algebra.Difference node) {
                multi[0] = true;
            }
        });
        return multi[0];
    }

    private Planned plan(TupleExpr tupleExpr, final Dataset dataset, final BindingSet bindings,
            final boolean includeInferred, final org.tripatha.store.spi.StoreSnapshot snapshot) throws SailException {
        final C queryConf = queryConfiguration(bindings);
        if (snapshot != null) {
            ((StoreRdfConfiguration) queryConf).setReadSnapshot(snapshot);
        }
        if (!includeInferred) {
            queryConf.setInfer(false);
        }
        tupleExpr = tupleExpr.clone();
        if (!(tupleExpr instanceof QueryRoot)) {
            tupleExpr = new QueryRoot(tupleExpr);
        }

        final EvaluationStatistics statistics = queryConf.isUseStats() && rdfEvalStatsDAO != null
                ? new RdfCloudTripleStoreEvaluationStatistics<>(queryConf, rdfEvalStatsDAO)
                : new RyaDefaultStatistics();
        final AdaptivePredicateCache.Stats adaptiveStats = dataset == null
                && queryConf.getLimit() == null
                && queryConf.getJoinBatchSize() > 1
                && statistics instanceof RdfCloudTripleStoreEvaluationStatistics<?> countedStats
                ? new AdaptivePredicateCache.Stats() {
                    @Override
                    public long predicateObjectCount(final IRI predicate, final Value object) {
                        return countedStats.cachedPredicateObjectCount(predicate, object);
                    }

                    @Override
                    public long predicateCount(final IRI predicate) {
                        return countedStats.cachedPredicateCount(predicate);
                    }
                } : null;
        final boolean bufferedReads = txBuffer != null && !txBuffer.isEmpty();
        if (consistentReadDepth == 0) {
            observeScopesForQuery(tupleExpr, dataset, bindings, queryConf);
        }
        final TripleSource baseSource = new StoreTripleSource<>(queryConf, ryaDAO, hasMultiBlockReuse(tupleExpr), adaptiveStats);
        final TripleSource tripleSource = bufferedReads
                ? new TransactionBuffer.BufferedTripleSource(baseSource, txBuffer) : baseSource;
        final InferenceEngine ontology = queryConf.isInfer() && inferenceEngine != null ? inferenceEngine.snapshot() : null;
        final RyaEvaluationStrategy strategy = new RyaEvaluationStrategy(tripleSource, dataset, ontology, statistics,
                store.getFederatedServiceResolver());
        final IndexCatalog indexes = !bufferedReads && ryaDAO instanceof RyaStoreDAO accumulo
                ? accumulo.getIndexCatalog() : IndexCatalog.NONE;
        // The datatypes of a predicate's objects (the markers) and the counts of value ranges,
        // read with this query's labels.
        final ValueRangeOptimizer.Store valueRangeStore = !bufferedReads && ryaDAO instanceof RyaStoreDAO dao
                && queryConf instanceof StoreRdfConfiguration storeConf ? new ValueRangeOptimizer.Store() {
                    @Override
                    public Optional<Set<String>> datatypes(final IRI predicate) {
                        return dao.objectDatatypes(RdfToRyaConversions.convertIRI(predicate), storeConf);
                    }

                    @Override
                    public Optional<org.tripatha.store.DatatypeMarkers.PredicateData> predicateData(final IRI predicate,
                            final boolean needHistogram) {
                        return dao.objectDatatypesAndHistogram(RdfToRyaConversions.convertIRI(predicate), storeConf,
                                needHistogram);
                    }

                    @Override
                    public long count(final IRI predicate, final List<RyaValueRange> ranges, final long cap) {
                        try (StoreTrace.Reason why = StoreTrace.reason(() -> "value ranges: count the cells, up to " + cap
                                + ", to order the joins")) {
                            return dao.getQueryEngine().countValueRanges(RdfToRyaConversions.convertIRI(predicate), ranges, cap,
                                    storeConf);
                        }
                    }
                } : null;
        // Approximate counts come from the counters, read with this query's authorizations.
        final ApproxCountOptimizer graphSizes = new ApproxCountOptimizer(
                !bufferedReads && rdfEvalStatsDAO instanceof RyaStoreEvalStatsDAO stats
                        && queryConf instanceof StoreRdfConfiguration accumuloConf
                        ? new ApproxCountOptimizer.Counts() {
                            @Override
                            public Map<String, Long> graphs() {
                                return stats.graphSizes(accumuloConf);
                            }

                            @Override
                            public Map<String, Long> classes(final Set<String> only) {
                                return stats.classSizes(accumuloConf, only);
                            }

                            @Override
                            public Map<String, Long> predicates(final Set<String> only) {
                                return stats.predicateSizes(accumuloConf, only);
                            }
                        }
                        : null);
        strategy.setOptimizerPipeline(new RyaQueryOptimizerPipeline(strategy, tripleSource, statistics,
                new InferenceOptimizer(queryConf, ontology), indexes, queryConf, graphSizes, valueRangeStore));
        try {
            final TupleExpr parsed = tupleExpr;
            StoreTrace.plan("parsed", parsed::toString);
            final TupleExpr optimized;
            try (StoreTrace.Reason why = StoreTrace.reason(() -> "query planning")) {
                optimized = strategy.optimize(tupleExpr, statistics, bindings);
            }
            if (queryConf.isDisplayQueryPlan()) {
                log.info("Tripatha query plan:\n{}", optimized);
            }
            // Keep QueryRoot intact when calling precompile() so RDF4J 6 activates
            // ArrayBindingBasedQueryEvaluationContext (O(1) array-backed bindings instead of
            // LinkedHashMap QueryBindingSet on every intermediate row; ARCH.md 20.3.19, O51d).
            final TupleExpr root = optimized instanceof QueryRoot ? optimized : new QueryRoot(optimized);
            final QueryEvaluationStep step = strategy.precompile(root);
            if (StoreTrace.isActive()) {
                StoreTrace.plan("optimized", optimized::toString);
            }
            return new Planned(optimized, step);
        } catch (final QueryEvaluationException e) {
            throw new SailException(e);
        }
    }

    @Override
    protected CloseableIteration<? extends BindingSet> evaluateInternal(final TupleExpr tupleExpr, final Dataset dataset,
            final BindingSet bindings, final boolean includeInferred) throws SailException {
        if (useConsistentReads()) {
            final C queryConf = queryConfiguration(bindings);
            final Set<String> scopes = collectScopesForQuery(tupleExpr, dataset, bindings, queryConf);
            final List<BindingSet> rows = executeConsistentRead(scopes, () -> {
                try (CloseableIteration<? extends BindingSet> it =
                        plan(tupleExpr, dataset, bindings, includeInferred, null).step().evaluate(bindings)) {
                    return drainConsistentRead(it, conf.getTxConsistentReadMaxRows());
                } catch (final QueryEvaluationException e) {
                    throw new SailException(e);
                }
            });
            return new CloseableIteratorIteration<>(rows.iterator());
        }
        try {
            return withQuerySnapshot(
                    snapshot -> plan(tupleExpr, dataset, bindings, includeInferred, snapshot).step().evaluate(bindings));
        } catch (final QueryEvaluationException e) {
            throw new SailException(e);
        }
    }

    /**
     * Copies this connection's configuration and applies per-query overrides passed as
     * bindings named after configuration keys ({@code query.auth}, {@code query.infer}, ...).
     */
    @SuppressWarnings("unchecked")
    private C queryConfiguration(final BindingSet bindings) {
        final C queryConf = (C) conf.clone();
        if (bindings == null) {
            return queryConf;
        }
        final Binding plan = bindings.getBinding(RdfCloudTripleStoreConfiguration.CONF_QUERYPLAN_FLAG);
        if (plan != null) {
            queryConf.setDisplayQueryPlan(Boolean.parseBoolean(plan.getValue().stringValue()));
        }
        final Binding auth = bindings.getBinding(RdfCloudTripleStoreConfiguration.CONF_QUERY_AUTH);
        if (auth != null) {
            queryConf.setAuths(auth.getValue().stringValue().split(","));
        }
        final Binding ttl = bindings.getBinding(RdfCloudTripleStoreConfiguration.CONF_TTL);
        if (ttl != null) {
            queryConf.setTtl(Long.valueOf(ttl.getValue().stringValue()));
        }
        final Binding startTime = bindings.getBinding(RdfCloudTripleStoreConfiguration.CONF_STARTTIME);
        if (startTime != null) {
            queryConf.setStartTime(Long.valueOf(startTime.getValue().stringValue()));
        }
        final Binding infer = bindings.getBinding(RdfCloudTripleStoreConfiguration.CONF_INFER);
        if (infer != null) {
            queryConf.setInfer(Boolean.parseBoolean(infer.getValue().stringValue()));
        }
        final Binding useStats = bindings.getBinding(RdfCloudTripleStoreConfiguration.CONF_USE_STATS);
        if (useStats != null) {
            queryConf.setUseStats(Boolean.parseBoolean(useStats.getValue().stringValue()));
        }
        final Binding useIndex = bindings.getBinding(RdfCloudTripleStoreConfiguration.CONF_USE_INDEX);
        if (useIndex != null) {
            queryConf.setUseIndex(Boolean.parseBoolean(useIndex.getValue().stringValue()));
        }
        return queryConf;
    }

    @Override
    protected CloseableIteration<? extends Resource> getContextIDsInternal() throws SailException {
        if (useConsistentReads()) {
            final Set<String> scopes = collectScopesForRead(null, false);
            final List<Resource> graphs = executeConsistentRead(scopes, () -> getContextIDsDirect(conf));
            return new CloseableIteratorIteration<>(graphs.iterator());
        }
        if (consistentReadDepth == 0) {
            observeScopesForRead(null);
        }
        return withQuerySnapshot(
                snapshot -> new CloseableIteratorIteration<>(getContextIDsDirect(snapshotConf(snapshot)).iterator()));
    }

    private List<Resource> getContextIDsDirect(final C readConf) throws SailException {
        try {
            final List<Resource> graphs = new ArrayList<>();
            try (CloseableIteration<RyaIRI> ids = ryaDAO.getContextIDs(readConf)) {
                while (ids.hasNext()) {
                    graphs.add(RyaToRdfConversions.convertResource(ids.next()));
                }
            }
            if (txBuffer != null && !txBuffer.isEmpty()) {
                final Set<Resource> candidates = txBuffer.overlayContextIDs(graphs);
                final List<Resource> nonEmpty = new ArrayList<>(candidates.size());
                for (final Resource g : candidates) {
                    try (CloseableIteration<? extends Statement> probe =
                            getStatementsInternal(null, null, null, false, g)) {
                        if (probe.hasNext()) {
                            nonEmpty.add(g);
                        }
                    }
                }
                return nonEmpty;
            }
            return graphs;
        } catch (final RyaDAOException e) {
            throw new SailException(e);
        }
    }

    @Override
    protected long sizeInternal(final Resource... contexts) throws SailException {
        if (useConsistentReads()) {
            final Set<String> scopes = collectScopesForRead(null, false, contexts);
            return executeConsistentRead(scopes, () -> sizeDirect(conf, contexts));
        }
        if (consistentReadDepth == 0) {
            observeScopesForRead(null, contexts);
        }
        final org.tripatha.store.spi.StoreSnapshot snapshot = openQuerySnapshot();
        try {
            return sizeDirect(snapshotConf(snapshot), contexts);
        } finally {
            closeQuerySnapshot(snapshot);
        }
    }

    private long sizeDirect(final C readConf, final Resource... contexts) throws SailException {
        if (txBuffer != null && !txBuffer.isEmpty()) {
            long count = 0L;
            try (CloseableIteration<? extends Statement> it =
                    getStatementsInternal(null, null, null, false, contexts)) {
                while (it.hasNext()) {
                    it.next();
                    count++;
                }
            }
            return count;
        }
        final Resource[] graphs = contexts == null ? new Resource[0] : distinct(contexts);
        final RyaIRI[] ryaGraphs = new RyaIRI[graphs.length];
        for (int i = 0; i < graphs.length; i++) {
            ryaGraphs[i] = RdfToRyaConversions.convertResource(graphs[i]);
        }
        try {
            return ryaDAO.size(readConf, ryaGraphs);
        } catch (final RyaDAOException e) {
            throw new SailException(e);
        }
    }

    // ------------------------------------------------------------------ namespaces

    @Override
    protected String getNamespaceInternal(final String prefix) throws SailException {
        return namespaceManager.getNamespace(prefix);
    }

    @Override
    protected CloseableIteration<? extends Namespace> getNamespacesInternal() throws SailException {
        return namespaceManager.iterateNamespace();
    }

    @Override
    protected void setNamespaceInternal(final String prefix, final String name) throws SailException {
        namespaceManager.addNamespace(prefix, name);
    }

    @Override
    protected void removeNamespaceInternal(final String prefix) throws SailException {
        namespaceManager.removeNamespace(prefix);
    }

    @Override
    protected void clearNamespacesInternal() throws SailException {
        final List<String> prefixes = new ArrayList<>();
        try (CloseableIteration<? extends Namespace> it = namespaceManager.iterateNamespace()) {
            while (it.hasNext()) {
                prefixes.add(it.next().getPrefix());
            }
        }
        for (final String prefix : prefixes) {
            namespaceManager.removeNamespace(prefix);
        }
    }

    // ------------------------------------------------------------------ transactions (L1/L2/L3 when tx.enabled=true)

    private boolean isTransactional() {
        return conf.isTxEnabled() && ryaDAO instanceof RyaStoreDAO && conf instanceof StoreRdfConfiguration;
    }

    private String txVisibility() {
        return conf.getCv() == null ? "" : conf.getCv();
    }

    /**
     * All visibility labels this connection is allowed to read: unlabeled ({@code ""}), every
     * configured read authorization in {@code conf.getAuths()}, and this connection's write
     * visibility tokens. Observing versions across these labels links writers who share read
     * access (e.g. both read {@code A} and {@code B}, one writes {@code A} and one writes
     * {@code B}) without leaking conflicts across disjoint tenants.
     */
    private boolean useConsistentReads() {
        return consistentReadDepth == 0
                && isTransactional()
                && conf.isTxConsistentReads()
                && txLockMode() != TxLockMode.NONE
                && ryaDAO instanceof RyaStoreDAO dao
                && !dao.getStore().supportsSnapshots();
    }

    private <T> T executeConsistentRead(final Set<String> readScopes, final Supplier<T> reader) throws SailException {
        final RyaStoreDAO dao = (RyaStoreDAO) ryaDAO;
        final StoreRdfConfiguration storeConf = (StoreRdfConfiguration) conf;
        consistentReadDepth++;
        try {
            return dao.txCoordinator().executeConsistentRead(
                    storeConf, readScopes, observedVersions, dao::replayTxBatch, reader);
        } catch (final TxConflictException conflict) {
            throw new SailConflictException(conflict.getMessage(), conflict);
        } catch (final RyaDAOException e) {
            throw new SailException(e);
        } finally {
            consistentReadDepth--;
        }
    }

    private static <T> List<T> drainConsistentRead(final CloseableIteration<? extends T> iter, final int maxRows) {
        final List<T> out = new ArrayList<>();
        while (iter.hasNext()) {
            if (maxRows > 0 && out.size() >= maxRows) {
                final String msg = "Consistent read exceeded tx.consistentreadmaxrows (" + maxRows
                        + " rows); raise tripatha.tx.consistent-read-max-rows, add a LIMIT, or disable "
                        + "tripatha.tx.consistent-reads for large streaming exports";
                throw new SailException(msg, new org.tripatha.store.tx.TxConsistentReadLimitException(msg));
            }
            out.add(iter.next());
        }
        return out;
    }

    private Set<String> txReadLabels() {
        return txReadLabels(conf);
    }

    private static Set<String> txReadLabels(final RdfCloudTripleStoreConfiguration cfg) {
        final java.util.LinkedHashSet<String> labels = new java.util.LinkedHashSet<>();
        labels.add("");
        final String[] auths = cfg.getAuths();
        if (auths != null) {
            for (final String a : auths) {
                if (a != null && !a.isEmpty()) {
                    labels.add(a);
                }
            }
        }
        final String cv = cfg.getCv();
        labels.addAll(TxLockManager.visibilityTokens(cv == null ? "" : cv));
        return labels;
    }

    /** Labels this connection's writes are tagged with (atomic tokens of {@code conf.getCv()}). */
    private Set<String> txWriteLabels() {
        return TxLockManager.visibilityTokens(txVisibility());
    }

    /**
     * Labels locked exclusively on commit: every atomic token of {@code conf.getCv()} plus every
     * read authorization in {@code conf.getAuths()}. Disjoint tenants (e.g. {@code auths=[A], cv=A}
     * vs {@code auths=[B], cv=B}) hold completely disjoint lock sets, while clients sharing read
     * authorizations serialize on their shared labels.
     */
    private Set<String> txLockLabels() {
        final java.util.LinkedHashSet<String> labels = new java.util.LinkedHashSet<>(txWriteLabels());
        final String[] auths = conf.getAuths();
        if (auths != null) {
            for (final String a : auths) {
                if (a != null && !a.isEmpty()) {
                    labels.add(a);
                }
            }
        }
        return labels;
    }

    private TxLockMode txLockMode() {
        return TxLockMode.parse(conf.getTxLocking());
    }

    private void recordObservedVersion(final String scopeKey) {
        if (observedVersions == null || observedVersions.containsKey(scopeKey) || txLockMode() == TxLockMode.NONE) {
            return;
        }
        if (ryaDAO instanceof RyaStoreDAO dao) {
            final TxCoordinator coord = dao.txCoordinator();
            final String txLog = conf.getTableLayoutStrategy().getTxLog();
            final long version = dao.getStore().tables().exists(txLog)
                    ? coord.locks().readVersion(scopeKey, txSnapshot) : 0L;
            observedVersions.put(scopeKey, version);
        }
    }

    private void observeGraphForReadableLabels(final RyaIRI graph) {
        for (final String vis : txReadLabels()) {
            recordObservedVersion(TxLockManager.graphScope(graph, vis));
        }
    }

    private void observeSubjectForReadableLabels(final RyaIRI subject) {
        for (final String vis : txReadLabels()) {
            recordObservedVersion(TxLockManager.subjectScope(subject, vis));
        }
    }

    private void observeAnyWriteForReadableLabels() {
        for (final String vis : txReadLabels()) {
            recordObservedVersion(TxLockManager.anyWriteScope(vis));
        }
    }

    private void observeAllGraphsForReadableLabels() {
        for (final String vis : txReadLabels()) {
            recordObservedVersion(TxLockManager.allGraphsScope(vis));
        }
    }

    private void observeScopeForWrite(final RyaIRI subject, final RyaIRI context) {
        final TxLockMode mode = txLockMode();
        if (mode == TxLockMode.NONE) {
            return;
        }
        if (mode == TxLockMode.GRAPH) {
            observeGraphForReadableLabels(context);
        } else if (subject != null) {
            observeSubjectForReadableLabels(subject);
        }
    }

    private void observeScopesForDelete(final Resource subject, final Resource[] normalizedContexts) {
        final TxLockMode mode = txLockMode();
        if (mode == TxLockMode.NONE) {
            return;
        }
        if (mode == TxLockMode.SUBJECT && subject != null) {
            observeSubjectForReadableLabels(RdfToRyaConversions.convertResource(subject));
            return;
        }
        if (normalizedContexts.length == 0) {
            observeAllGraphsForReadableLabels();
        } else {
            for (final Resource ctx : normalizedContexts) {
                observeGraphForReadableLabels(ctx == null ? null : RdfToRyaConversions.convertResource(ctx));
            }
        }
    }

    private void observeScopesForClear(final Resource[] normalizedContexts) {
        if (txLockMode() == TxLockMode.NONE) {
            return;
        }
        if (normalizedContexts.length == 0) {
            observeAllGraphsForReadableLabels();
        } else {
            for (final Resource ctx : normalizedContexts) {
                observeGraphForReadableLabels(ctx == null ? null : RdfToRyaConversions.convertResource(ctx));
            }
        }
    }

    private Set<String> collectScopesForRead(final Resource subject, final boolean includeInferred,
            final Resource... contexts) {
        final Set<String> scopes = new LinkedHashSet<>();
        if (txLockMode() == TxLockMode.NONE) {
            return scopes;
        }
        final Set<String> labels = txReadLabels();
        for (final String vis : labels) {
            scopes.add(TxLockManager.allGraphsScope(vis));
        }
        if (includeInferred && conf.isInfer() && inferenceEngine != null && (contexts == null || contexts.length == 0)) {
            for (final String vis : labels) {
                scopes.add(TxLockManager.anyWriteScope(vis));
            }
            return scopes;
        }
        if (txLockMode() == TxLockMode.SUBJECT) {
            if (subject != null) {
                final RyaIRI subj = RdfToRyaConversions.convertResource(subject);
                for (final String vis : labels) {
                    scopes.add(TxLockManager.subjectScope(subj, vis));
                }
            } else {
                for (final String vis : labels) {
                    scopes.add(TxLockManager.anyWriteScope(vis));
                }
            }
            return scopes;
        }
        if (contexts == null || contexts.length == 0) {
            // Empty contexts in RDF4J reads across all graphs (default + every named graph).
            for (final String vis : labels) {
                scopes.add(TxLockManager.anyWriteScope(vis));
            }
        } else {
            for (final Resource ctx : distinct(contexts)) {
                final RyaIRI g = ctx == null ? null : RdfToRyaConversions.convertResource(ctx);
                for (final String vis : labels) {
                    scopes.add(TxLockManager.graphScope(g, vis));
                }
            }
        }
        return scopes;
    }

    private void observeScopesForRead(final Resource subject, final Resource... contexts) {
        if (observedVersions == null || txLockMode() == TxLockMode.NONE) {
            return;
        }
        for (final String scope : collectScopesForRead(subject, false, contexts)) {
            recordObservedVersion(scope);
        }
    }

    private Set<String> collectScopesForQuery(final TupleExpr tupleExpr, final Dataset dataset,
            final BindingSet bindings, final RdfCloudTripleStoreConfiguration queryConf) {
        final Set<String> scopes = new LinkedHashSet<>();
        final TxLockMode mode = txLockMode();
        if (mode == TxLockMode.NONE) {
            return scopes;
        }
        final Set<String> labels = txReadLabels(queryConf);
        for (final String vis : labels) {
            scopes.add(TxLockManager.allGraphsScope(vis));
        }
        if (mode == TxLockMode.SUBJECT) {
            final boolean[] needsAny = {false};
            tupleExpr.visit(new org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor<RuntimeException>() {
                @Override
                public void meet(final StatementPattern sp) {
                    final Value subj = resolveVar(sp.getSubjectVar(), bindings);
                    if (subj instanceof Resource res) {
                        final RyaIRI ryaSubj = RdfToRyaConversions.convertResource(res);
                        for (final String vis : labels) {
                            scopes.add(TxLockManager.subjectScope(ryaSubj, vis));
                        }
                    } else {
                        needsAny[0] = true;
                    }
                }

                @Override
                public void meet(final org.eclipse.rdf4j.query.algebra.ArbitraryLengthPath path) {
                    needsAny[0] = true;
                    super.meet(path);
                }

                @Override
                public void meet(final org.eclipse.rdf4j.query.algebra.ZeroLengthPath path) {
                    needsAny[0] = true;
                    super.meet(path);
                }
            });
            if (needsAny[0]) {
                for (final String vis : labels) {
                    scopes.add(TxLockManager.anyWriteScope(vis));
                }
            }
            return scopes;
        }

        // GRAPH locking mode: inspect dataset AND every StatementPattern/path graph clause in the query AST.
        final boolean hasDatasetDefault = dataset != null && !dataset.getDefaultGraphs().isEmpty();
        final boolean hasDatasetNamed = dataset != null && !dataset.getNamedGraphs().isEmpty();
        if (hasDatasetDefault) {
            for (final IRI g : dataset.getDefaultGraphs()) {
                final Resource norm = normalizeContext(g);
                final RyaIRI ryaG = norm == null ? null : RdfToRyaConversions.convertResource(norm);
                for (final String vis : labels) {
                    scopes.add(TxLockManager.graphScope(ryaG, vis));
                }
            }
        }
        if (hasDatasetNamed) {
            for (final IRI g : dataset.getNamedGraphs()) {
                final Resource norm = normalizeContext(g);
                final RyaIRI ryaG = norm == null ? null : RdfToRyaConversions.convertResource(norm);
                for (final String vis : labels) {
                    scopes.add(TxLockManager.graphScope(ryaG, vis));
                }
            }
        }

        final boolean[] needsAnyGraph = {false};
        final boolean[] sawPattern = {false};
        tupleExpr.visit(new org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor<RuntimeException>() {
            private void observePatternContext(final StatementPattern.Scope scope, final org.eclipse.rdf4j.query.algebra.Var ctxVar) {
                sawPattern[0] = true;
                if (scope == StatementPattern.Scope.NAMED_CONTEXTS) {
                    final Value ctxVal = resolveVar(ctxVar, bindings);
                    if (ctxVal instanceof Resource res) {
                        final Resource norm = normalizeContext(res);
                        final RyaIRI ryaG = norm == null ? null : RdfToRyaConversions.convertResource(norm);
                        for (final String vis : labels) {
                            scopes.add(TxLockManager.graphScope(ryaG, vis));
                        }
                    } else if (!hasDatasetNamed) {
                        // Variable GRAPH ?g without an enumerated dataset named-graph list: any commit conflicts.
                        needsAnyGraph[0] = true;
                    }
                } else if (!hasDatasetDefault) {
                    // Unscoped default-context pattern with no FROM clause reads across all graphs in Tripatha.
                    needsAnyGraph[0] = true;
                }
            }

            @Override
            public void meet(final StatementPattern sp) {
                observePatternContext(sp.getScope(), sp.getContextVar());
            }

            @Override
            public void meet(final org.eclipse.rdf4j.query.algebra.ArbitraryLengthPath path) {
                observePatternContext(path.getScope(), path.getContextVar());
                super.meet(path);
            }

            @Override
            public void meet(final org.eclipse.rdf4j.query.algebra.ZeroLengthPath path) {
                observePatternContext(path.getScope(), path.getContextVar());
                super.meet(path);
            }
        });
        if (needsAnyGraph[0]) {
            for (final String vis : labels) {
                scopes.add(TxLockManager.anyWriteScope(vis));
            }
        } else if (!sawPattern[0] && !hasDatasetDefault && !hasDatasetNamed) {
            for (final String vis : labels) {
                scopes.add(TxLockManager.graphScope(null, vis));
            }
        }
        return scopes;
    }

    private void observeScopesForQuery(final TupleExpr tupleExpr, final Dataset dataset, final BindingSet bindings,
            final RdfCloudTripleStoreConfiguration queryConf) {
        if (observedVersions == null || txLockMode() == TxLockMode.NONE) {
            return;
        }
        for (final String scope : collectScopesForQuery(tupleExpr, dataset, bindings, queryConf)) {
            recordObservedVersion(scope);
        }
    }

    private static Value resolveVar(final org.eclipse.rdf4j.query.algebra.Var var, final BindingSet bindings) {
        if (var == null) {
            return null;
        }
        if (var.hasValue()) {
            return var.getValue();
        }
        if (bindings != null && var.getName() != null) {
            return bindings.getValue(var.getName());
        }
        return null;
    }

    /**
     * A snapshot for one read outside a transaction, so that its scans all see the same commits, or
     * {@code null}: the transaction has one, or the store has none (see {@link #useConsistentReads}).
     */
    private org.tripatha.store.spi.StoreSnapshot openQuerySnapshot() {
        if (txSnapshot != null || !isTransactional() || !(ryaDAO instanceof RyaStoreDAO dao)
                || !dao.getStore().supportsSnapshots()) {
            return null;
        }
        final org.tripatha.store.spi.StoreSnapshot snapshot = dao.getStore().openSnapshot();
        querySnapshots.add(snapshot);
        return snapshot;
    }

    private void closeQuerySnapshot(final org.tripatha.store.spi.StoreSnapshot snapshot) {
        if (snapshot != null && querySnapshots.remove(snapshot)) {
            snapshot.close();
        }
    }

    /** This connection's configuration, reading from {@code snapshot} if there is one. */
    @SuppressWarnings("unchecked")
    private C snapshotConf(final org.tripatha.store.spi.StoreSnapshot snapshot) {
        if (snapshot == null) {
            return conf;
        }
        final C readConf = (C) conf.clone();
        ((StoreRdfConfiguration) readConf).setReadSnapshot(snapshot);
        return readConf;
    }

    /** Runs a read that returns its results as it goes, with one snapshot until they end or are closed. */
    private <T> CloseableIteration<? extends T> withQuerySnapshot(
            final Function<org.tripatha.store.spi.StoreSnapshot, CloseableIteration<? extends T>> read) {
        final org.tripatha.store.spi.StoreSnapshot snapshot = openQuerySnapshot();
        if (snapshot == null) {
            return read.apply(null);
        }
        boolean opened = false;
        try {
            final CloseableIteration<? extends T> results = read.apply(snapshot);
            opened = true;
            return new CloseableIteration<T>() {
                private volatile boolean closed;

                @Override
                public boolean hasNext() {
                    if (closed) {
                        return false;
                    }
                    if (results.hasNext()) {
                        return true;
                    }
                    close();
                    return false;
                }

                @Override
                public T next() {
                    return results.next();
                }

                @Override
                public void remove() {
                    results.remove();
                }

                @Override
                public void close() {
                    closed = true;
                    try {
                        results.close();
                    } finally {
                        closeQuerySnapshot(snapshot);
                    }
                }
            };
        } finally {
            if (!opened) {
                closeQuerySnapshot(snapshot);
            }
        }
    }

    private void closeTxSnapshot() {
        if (conf instanceof StoreRdfConfiguration storeConf) {
            storeConf.setReadSnapshot(null);
        }
        final org.tripatha.store.spi.StoreSnapshot snap = txSnapshot;
        txSnapshot = null;
        if (snap != null) {
            snap.close();
        }
    }

    @Override
    protected void startTransactionInternal() throws SailException {
        closeTxSnapshot();
        if (!isTransactional()) {
            txBuffer = null;
            observedVersions = null;
            return;
        }
        txBuffer = new TransactionBuffer(conf.getTxMaxBuffer());
        observedVersions = new java.util.LinkedHashMap<>();
        if (ryaDAO instanceof RyaStoreDAO dao && dao.getStore().supportsSnapshots()
                && conf instanceof StoreRdfConfiguration storeConf) {
            txSnapshot = dao.getStore().openSnapshot();
            storeConf.setReadSnapshot(txSnapshot);
        }
        if (txLockMode() != TxLockMode.NONE) {
            observeAllGraphsForReadableLabels();
        }
    }

    @Override
    protected void commitInternal() throws SailException {
        final TransactionBuffer buffer = txBuffer;
        final Map<String, Long> versions = observedVersions;
        txBuffer = null;
        observedVersions = null;
        // Release the read snapshot before resolving concrete deletes under Level 3 commit locks.
        closeTxSnapshot();
        if (buffer != null) {
            final RyaStoreDAO dao = (RyaStoreDAO) ryaDAO;
            final StoreRdfConfiguration storeConf = (StoreRdfConfiguration) conf;
            final TxLockMode mode = txLockMode();
            if (buffer.isEmpty()) {
                if (conf.isTxConsistentReads() && mode != TxLockMode.NONE
                        && !dao.getStore().supportsSnapshots() && versions != null && !versions.isEmpty()) {
                    try {
                        dao.txCoordinator().verifyReadOnlyTransaction(storeConf, versions, dao::replayTxBatch);
                    } catch (final TxConflictException conflict) {
                        throw new SailConflictException(conflict.getMessage(), conflict);
                    } catch (final RyaDAOException e) {
                        throw new SailException(e);
                    }
                }
                return;
            }
            final TransactionBuffer.LockPlan plan = buffer.planLocks(
                    mode, txLockLabels(), txWriteLabels(), txReadLabels(), conf.getTxMaxSubjectLocks());
            final String txId = TxCoordinator.newTxId();
            try {
                dao.txCoordinator().commit(txId, storeConf, plan.lockScopes(),
                        versions == null ? Map.of() : versions,
                        plan.bumpScopes(),
                        () -> {
                            final var batch = buffer.resolveConcreteBatch(txId, dao, storeConf);
                            dao.validateTxBatch(batch);
                            return batch;
                        },
                        batch -> dao.applyTxBatch(batch, storeConf, true),
                        dao::replayTxBatch);
                return;
            } catch (final TxConflictException conflict) {
                throw new SailConflictException(conflict.getMessage(), conflict);
            } catch (final RyaDAOException e) {
                throw new SailException(e);
            }
        }
        try {
            ryaDAO.flush();
        } catch (final RyaDAOException e) {
            throw new SailException(e);
        }
    }

    @Override
    protected void rollbackInternal() throws SailException {
        closeTxSnapshot();
        if (txBuffer != null) {
            txBuffer.clear();
            txBuffer = null;
            observedVersions = null;
            return;
        }
        log.debug("Rollback requested, but Tripatha writes are not transactional; nothing undone");
    }

    @Override
    protected <T, E extends Exception> CloseableIteration<T> registerIteration(final CloseableIteration<T> iter) {
        final CloseableIteration<T> registered = super.registerIteration(iter);
        if (registered == iter) {
            return registered;
        }
        return new SafeCloseIteration<>(registered);
    }

    @Override
    protected void closeInternal() throws SailException {
        closeTxSnapshot();
        querySnapshots.forEach(this::closeQuerySnapshot);
        if (!isActiveOperation()) {
            return;
        }
        // RDF4J's TimeLimitIteration closes a timed-out query from its timer thread and marks its
        // own non-volatile closed flag before SailBaseIteration.handleClose() finishes closing the
        // underlying scanners and calling iterationClosed(). Wait for any in-flight close (and a
        // brief grace window if the timer thread has not yet entered close()) so AbstractSailConnection
        // does not report "Connection closed before all iterations were closed." on a timed-out query.
        synchronized (iterationCloseLock) {
            final long graceDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(250);
            while (closingIterations > 0 || (isActiveOperation() && System.nanoTime() < graceDeadline)) {
                final long waitMs = closingIterations > 0 ? 50L : 5L;
                try {
                    iterationCloseLock.wait(waitMs);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    /**
     * Serializes {@link #close()} around RDF4J's {@code SailBaseIteration}, whose inherited
     * {@code AbstractCloseableIteration.closed} flag is neither volatile nor atomic: without this,
     * a concurrent timer-thread timeout close and query-thread close can double-increment
     * {@code iterationsClosed} (making {@code isActiveOperation()} permanently true) or let
     * {@code conn.close()} overtake an in-flight {@code handleClose()}.
     */
    private final class SafeCloseIteration<T> implements CloseableIteration<T> {
        private final CloseableIteration<T> delegate;
        private final Object closeLock = new Object();
        private volatile boolean closed;

        SafeCloseIteration(final CloseableIteration<T> delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean hasNext() {
            return !closed && delegate.hasNext();
        }

        @Override
        public T next() {
            return delegate.next();
        }

        @Override
        public void close() {
            synchronized (closeLock) {
                if (closed) {
                    return;
                }
                closed = true;
                synchronized (iterationCloseLock) {
                    closingIterations++;
                }
                try {
                    delegate.close();
                } finally {
                    synchronized (iterationCloseLock) {
                        closingIterations--;
                        iterationCloseLock.notifyAll();
                    }
                }
            }
        }
    }

    // ------------------------------------------------------------------ helpers

    private static RyaStatement pattern(final Resource subject, final IRI predicate, final Value object,
            final Resource context) {
        return new RyaStatement(RdfToRyaConversions.convertResource(subject), RdfToRyaConversions.convertIRI(predicate),
                RdfToRyaConversions.convertValue(object), RdfToRyaConversions.convertResource(context));
    }

    private static Resource normalizeContext(final Resource context) {
        return org.eclipse.rdf4j.model.vocabulary.RDF4J.NIL.equals(context)
                || org.eclipse.rdf4j.model.vocabulary.SESAME.NIL.equals(context) ? null : context;
    }

    /** @return the contexts to write to: the default graph when none are given. */
    private static Resource[] contextsOrDefault(final Resource[] contexts) {
        return contexts == null || contexts.length == 0 ? new Resource[] { null } : distinct(contexts);
    }

    private static Resource[] distinct(final Resource[] contexts) {
        final Set<Resource> unique = new LinkedHashSet<>();
        for (final Resource c : contexts) {
            unique.add(normalizeContext(c));
        }
        return unique.toArray(new Resource[0]);
    }

    /**
     * Statement lookups for query evaluation, with RDF4J context semantics: no contexts means
     * every graph; a {@code null} context means the default graph only.
     */
    public static class StoreTripleSource<C extends RdfCloudTripleStoreConfiguration>
            implements NativeTripleTermSource, PredicateSliceSource, SubjectMergeSource {
        private final C conf;
        private final RyaDAO<C> ryaDAO;
        /** Statements and counts fetched ahead of time by batched joins; consulted before the store. */
        private final Deque<Batch> prefetched = new ConcurrentLinkedDeque<>();
        /** Bounded query-scoped cache of completed batched lookups across windows and subqueries (O48b). */
        private static final int ADAPTIVE_PROBE_CAP = 4_096;
        private final ConcurrentHashMap<LookupKey, List<Statement>> queryStatements;
        private final ConcurrentHashMap<LookupKey, Long> queryCounts = new ConcurrentHashMap<>();
        private final AtomicLong cachedStatements = new AtomicLong();
        private final AtomicLong cachedStatementKeys = new AtomicLong();
        private final AtomicLong cachedCountKeys = new AtomicLong();
        private final AtomicLong stmtCacheHits = new AtomicLong();
        private final AtomicLong countCacheHits = new AtomicLong();
        private final long queryCacheLimit;
        private final boolean multiBlock;
        private final AdaptivePredicateCache adaptiveCache;
        private volatile boolean stmtCacheDisabled;
        private volatile boolean countCacheDisabled;
        private long prefetches;
        private long overflows;
        private long cacheHits;
        private long storeLookups;

        public StoreTripleSource(final C conf, final RyaDAO<C> ryaDAO) {
            this(conf, ryaDAO, true, null);
        }

        public StoreTripleSource(final C conf, final RyaDAO<C> ryaDAO, final boolean multiBlock) {
            this(conf, ryaDAO, multiBlock, null);
        }

        public StoreTripleSource(final C conf, final RyaDAO<C> ryaDAO, final boolean multiBlock,
                final AdaptivePredicateCache.Stats adaptiveStats) {
            this.conf = conf;
            this.ryaDAO = ryaDAO;
            this.multiBlock = multiBlock;
            this.queryStatements = new ConcurrentHashMap<>(multiBlock ? 4096 : 256);
            this.queryCacheLimit = Math.max(0L, (long) conf.getJoinPrefetchLimit() * 2L);
            if (adaptiveStats != null && this.queryCacheLimit > 0L) {
                final int lookupCost = ryaDAO instanceof RyaStoreDAO dao
                        ? (int) Math.round(dao.getStore().capabilities().lookupCost()) : 8;
                final AdaptivePredicateCache.SubjectBytesScanner rawSubjects =
                        !Boolean.TRUE.equals(conf.isPrefixRowsWithHash())
                                && conf instanceof org.tripatha.store.StoreRdfConfiguration sc
                                && ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine qe
                                ? (p, o) -> qe.subjects(RdfToRyaConversions.convertIRI(p),
                                        RdfToRyaConversions.convertValue(o), null, null, sc)
                                : null;
                this.adaptiveCache = new AdaptivePredicateCache(adaptiveStats,
                        (p, o) -> inGraphs(new Resource[0], graph -> pattern(null, p, o, graph)),
                        rawSubjects, getValueFactory(), lookupCost);
            } else {
                this.adaptiveCache = null;
            }
        }

        public C getConf() {
            return conf;
        }

        @Override
        public int mergeSlices() {
            return conf.getJoinMergeSlices();
        }

        public RyaDAO<C> getRyaDAO() {
            return ryaDAO;
        }

        /**
         * Fetches the statements for many lookups at once and serves them from memory until the
         * returned handle is closed.
         *
         * @return the handle, or {@code null} if the batch was too large to hold (then nothing is
         *         cached and lookups go to the store).
         */
        public AutoCloseable prefetch(final Collection<LookupKey> keys) {
            return prefetch(keys, List.of());
        }

        /**
         * Fetches the statements for some lookups and counts the statements of others
         * ({@link #count}, ARCH.md 20.2.7, O26), all at once, and serves them from memory until the
         * returned handle is closed.
         *
         * @return the handle, or {@code null} if the batch was too large to hold.
         */
        public AutoCloseable prefetch(final Collection<LookupKey> keys, final Collection<LookupKey> counted) {
            final int n = keys.size() + counted.size();
            final Prefetch fetched = prefetch(keys, counted, () -> "batched join: " + n
                    + " right-hand lookup" + (n == 1 ? "" : "s") + " fetched together");
            return fetched.isHeld() ? fetched : null;
        }

        /**
         * Fetches the statements for many lookups at once and serves them from memory until the
         * returned handle is closed.
         *
         * @param reason why the batch is read, for the trace.
         * @return the handle, never {@code null}: it holds nothing when there was nothing to
         *         fetch, or when the batch was too large to hold ({@link Prefetch#isOverflow()}).
         */
        public Prefetch prefetch(final Collection<LookupKey> keys, final Supplier<String> reason) {
            return prefetch(keys, List.of(), reason);
        }

        /** {@link #prefetch(Collection, Supplier)}, with some lookups counted instead ({@link #count}). */
        public Prefetch prefetch(final Collection<LookupKey> keys, final Collection<LookupKey> counted, final Supplier<String> reason) {
            return hold(fetch(keys, counted, reason));
        }

        /**
         * Fetches the statements for many lookups, without holding them: any thread may call it,
         * as an entity prefetch does for its next window (ARCH.md 20.2.4, O16). The query thread
         * then holds the result with {@link #hold}.
         *
         * @return the statements per lookup, or {@code null} if the batch was too large to hold
         */
        public Batch fetch(final Collection<LookupKey> keys, final Collection<LookupKey> counted, final Supplier<String> reason) {
            final long prefetchLimit = conf.getJoinPrefetchLimit();
            if (adaptiveCache != null) {
                if (!keys.isEmpty()) {
                    adaptiveCache.observeKeys(keys);
                }
                if (!counted.isEmpty()) {
                    adaptiveCache.observeCountedKeys(counted);
                }
            }
            final boolean hasAdaptive = adaptiveCache != null && adaptiveCache.hasTables();
            // Consult the adaptive semi-join/predicate cache (O55b/O55c) and the bounded query-scoped
            // cache (O48b) first so repeated or hot-predicate keys never re-scan the store.
            Map<LookupKey, List<Statement>> cachedStmts = null;
            Collection<LookupKey> reqKeys = List.of();
            long hitStatements = 0;
            boolean allStmtsFromCache = false;
            if (!keys.isEmpty()) {
                if (!hasAdaptive && (stmtCacheDisabled || cachedStatementKeys.get() == 0)) {
                    reqKeys = keys;
                } else {
                    List<LookupKey> missKeys = null;
                    int hits = 0;
                    int adaptiveHits = 0;
                    final boolean checkQueryCache = !stmtCacheDisabled && cachedStatementKeys.get() > 0;
                    for (final LookupKey key : keys) {
                        if (hasAdaptive && adaptiveCache.isCovered(key)) {
                            // Answered directly from AdaptivePredicateCache without Statement/HashMap allocation (O55b/c).
                            adaptiveHits++;
                            hits++;
                            continue;
                        }
                        final List<Statement> hit = checkQueryCache ? queryStatements.get(key) : null;
                        if (hit != null) {
                            hits++;
                            hitStatements += hit.size();
                            if (hitStatements > prefetchLimit) {
                                return null;
                            }
                            if (missKeys != null) {
                                if (cachedStmts == null) {
                                    cachedStmts = HashMap.newHashMap(keys.size());
                                }
                                cachedStmts.put(key, hit);
                            }
                        } else {
                            if (missKeys == null) {
                                missKeys = new ArrayList<>(keys.size());
                                if (hits > adaptiveHits) {
                                    // Backfill earlier queryStatements hits now that we know this batch is a partial hit.
                                    cachedStmts = HashMap.newHashMap(keys.size());
                                    int copied = 0;
                                    final int targetCopies = hits - adaptiveHits;
                                    for (final LookupKey prev : keys) {
                                        if (copied >= targetCopies) {
                                            break;
                                        }
                                        if (hasAdaptive && adaptiveCache.isCovered(prev)) {
                                            continue;
                                        }
                                        final List<Statement> prevHit = queryStatements.get(prev);
                                        if (prevHit != null) {
                                            cachedStmts.put(prev, prevHit);
                                        }
                                        copied++;
                                    }
                                }
                            }
                            missKeys.add(key);
                        }
                    }
                    if (hits > 0) {
                        stmtCacheHits.addAndGet(hits);
                    }
                    if (missKeys == null) {
                        // 100% cache hit: expose queryStatements directly when any queryStatements hits exist (O53d).
                        allStmtsFromCache = hits > adaptiveHits;
                        reqKeys = List.of();
                    } else {
                        reqKeys = hits == 0 ? keys : missKeys;
                    }
                }
            }
            Map<LookupKey, Long> cachedCnts = null;
            Collection<LookupKey> reqCounted = List.of();
            if (!counted.isEmpty()) {
                if (!hasAdaptive && (countCacheDisabled || (cachedCountKeys.get() == 0 && cachedStatementKeys.get() == 0))) {
                    reqCounted = counted;
                } else {
                    List<LookupKey> missCounted = null;
                    int cHits = 0;
                    final boolean checkQueryCountCache = !countCacheDisabled
                            && (cachedCountKeys.get() > 0 || cachedStatementKeys.get() > 0);
                    for (final LookupKey key : counted) {
                        Long cnt = null;
                        if (hasAdaptive && key.contexts().isEmpty()
                                && key.subject() != null && key.predicate() != null && key.object() == null) {
                            final long aCnt = adaptiveCache.lookupCount(key.subject(), key.predicate());
                            if (aCnt >= 0L) {
                                cnt = Long.valueOf(aCnt);
                            }
                        }
                        if (cnt == null && checkQueryCountCache) {
                            cnt = queryCounts.get(key);
                            if (cnt == null && !stmtCacheDisabled) {
                                final List<Statement> stmts = queryStatements.get(key);
                                if (stmts != null) {
                                    cnt = (long) stmts.size();
                                }
                            }
                        }
                        if (cnt != null) {
                            cHits++;
                            if (cachedCnts == null) {
                                cachedCnts = HashMap.newHashMap(counted.size());
                            }
                            cachedCnts.put(key, cnt);
                        } else {
                            if (missCounted == null) {
                                missCounted = new ArrayList<>(counted.size());
                            }
                            missCounted.add(key);
                        }
                    }
                    if (cHits > 0) {
                        countCacheHits.addAndGet(cHits);
                    }
                    reqCounted = cachedCnts == null ? counted : (missCounted == null ? List.of() : missCounted);
                }
            }
            if (reqKeys.isEmpty() && reqCounted.isEmpty()) {
                return new Batch(allStmtsFromCache ? queryStatements : (cachedStmts == null ? Map.of() : cachedStmts),
                        cachedCnts == null ? Map.of() : cachedCnts);
            }
            // A store that would send the cells to count them (Accumulo's and HBase's, until their
            // servers count) reads the counted lookups with the others, in the same scans: a count
            // of its own would be a second round trip for the same cells. Their lists' sizes are
            // then the counts.
            final boolean apart = !reqCounted.isEmpty() && storeCounts();
            final Collection<LookupKey> read = apart || reqCounted.isEmpty() ? reqKeys : union(reqKeys, reqCounted);
            final long remainingLimit = prefetchLimit - hitStatements;
            try (StoreTrace.Reason why = StoreTrace.reason(reason)) {
                // The count and the reads at the same time: one more round trip, but not one more wait.
                final BatchLookup.Fetched fetched = apart ? BatchLookup.fetchAndCount(ryaDAO, conf, read, reqCounted, remainingLimit)
                        : new BatchLookup.Fetched(read.isEmpty() ? Map.of() : BatchLookup.fetch(ryaDAO, conf, read, remainingLimit),
                                Map.of());
                if (fetched.statements() == null) {
                    return null;
                }
                if (queryCacheLimit > 0) {
                    cacheFetched(fetched.statements(), fetched.counts());
                }
                final Map<LookupKey, List<Statement>> allStmts;
                if (allStmtsFromCache) {
                    allStmts = queryStatements;
                } else if (cachedStmts == null) {
                    allStmts = fetched.statements();
                } else if (fetched.statements().isEmpty()) {
                    allStmts = cachedStmts;
                } else {
                    cachedStmts.putAll(fetched.statements());
                    allStmts = cachedStmts;
                }
                final Map<LookupKey, Long> allCounts;
                if (cachedCnts == null) {
                    allCounts = fetched.counts();
                } else if (fetched.counts().isEmpty()) {
                    allCounts = cachedCnts;
                } else {
                    cachedCnts.putAll(fetched.counts());
                    allCounts = cachedCnts;
                }
                // A count is a number: it never makes a batch too large to hold.
                return new Batch(allStmts, allCounts);
            }
        }

        private void cacheFetched(final Map<LookupKey, List<Statement>> statements, final Map<LookupKey, Long> counts) {
            if (!stmtCacheDisabled && !statements.isEmpty()) {
                long keyCount = cachedStatementKeys.get();
                if (!multiBlock && keyCount >= ADAPTIVE_PROBE_CAP && stmtCacheHits.get() == 0) {
                    stmtCacheDisabled = true;
                    queryStatements.clear();
                    cachedStatementKeys.set(0L);
                } else if (cachedStatements.get() < queryCacheLimit && keyCount < queryCacheLimit) {
                    long addedKeys = 0L;
                    long addedStmts = 0L;
                    long stmtsNow = cachedStatements.get();
                    for (final Map.Entry<LookupKey, List<Statement>> entry : statements.entrySet()) {
                        if (keyCount + addedKeys >= queryCacheLimit) {
                            break;
                        }
                        final int size = entry.getValue().size();
                        if (stmtsNow + addedStmts + size > queryCacheLimit) {
                            continue;
                        }
                        if (queryStatements.putIfAbsent(entry.getKey(), entry.getValue()) == null) {
                            addedKeys++;
                            addedStmts += size;
                        }
                    }
                    if (addedKeys > 0L) {
                        cachedStatementKeys.addAndGet(addedKeys);
                    }
                    if (addedStmts > 0L) {
                        cachedStatements.addAndGet(addedStmts);
                    }
                }
            }
            if (!countCacheDisabled && !counts.isEmpty()) {
                long cKeyCount = cachedCountKeys.get();
                if (!multiBlock && cKeyCount >= ADAPTIVE_PROBE_CAP && countCacheHits.get() == 0) {
                    countCacheDisabled = true;
                    queryCounts.clear();
                    cachedCountKeys.set(0L);
                } else if (cKeyCount < queryCacheLimit) {
                    long addedKeys = 0L;
                    for (final Map.Entry<LookupKey, Long> entry : counts.entrySet()) {
                        if (cKeyCount + addedKeys >= queryCacheLimit) {
                            break;
                        }
                        if (queryCounts.putIfAbsent(entry.getKey(), entry.getValue()) == null) {
                            addedKeys++;
                        }
                    }
                    if (addedKeys > 0L) {
                        cachedCountKeys.addAndGet(addedKeys);
                    }
                }
            }
        }

        private static Collection<LookupKey> union(final Collection<LookupKey> a, final Collection<LookupKey> b) {
            final java.util.LinkedHashSet<LookupKey> all = new java.util.LinkedHashSet<>(a);
            all.addAll(b);
            return all;
        }

        /** Whether the store counts without reading ({@code Store.countsWithoutReading}), asked once. */
        private Boolean storeCounts;

        private boolean storeCounts() {
            if (storeCounts == null) {
                storeCounts = ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine engine
                        && conf instanceof StoreRdfConfiguration storeConf && engine.countsWithoutReading(storeConf);
            }
            return storeCounts;
        }

        /**
         * How many statements {@code getStatements} would return for this lookup, without them
         * (ARCH.md 20.2.7, O26): from a held batch's counts or statements, else counted by the store.
         *
         * @return the count, or -1 when the store can't count this lookup (the caller then looks it up)
         */
        public long count(final LookupKey key) {
            if (adaptiveCache != null && adaptiveCache.hasTables() && key.contexts().isEmpty()
                    && key.subject() != null && key.predicate() != null && key.object() == null) {
                final long aCnt = adaptiveCache.lookupCount(key.subject(), key.predicate());
                if (aCnt >= 0L) {
                    cacheHits++;
                    return aCnt;
                }
            }
            for (final Batch batch : prefetched) {
                final Long counted = batch.counts().get(key);
                if (counted != null) {
                    cacheHits++;
                    return counted;
                }
                final List<Statement> found = batch.statements().get(key);
                if (found != null) {
                    cacheHits++;
                    return found.size();
                }
            }
            final Long cachedCount = queryCounts.get(key);
            if (cachedCount != null) {
                cacheHits++;
                return cachedCount;
            }
            final List<Statement> cachedList = queryStatements.get(key);
            if (cachedList != null) {
                cacheHits++;
                return cachedList.size();
            }
            // A store that reads to count is no faster than the lookup.
            final Long counted = storeCounts() ? BatchLookup.count(ryaDAO, conf, List.of(key)).get(key) : null;
            if (counted == null) {
                return -1;
            }
            storeLookups++;
            return counted;
        }

        /**
         * Serves a fetched batch from memory until the returned handle is closed; on the query
         * thread only, since the batches held are its own.
         *
         * @param fetched what {@link #fetch} returned: {@code null} for a batch too large to hold
         */
        public Prefetch hold(final Batch fetched) {
            if (fetched == null) {
                overflows++;
                return new Prefetch(null, true);
            }
            if (fetched.statements().isEmpty() && fetched.counts().isEmpty()) {
                return new Prefetch(null, false);
            }
            prefetches++;
            prefetched.push(fetched);
            return new Prefetch(fetched, false);
        }

        /**
         * Fetches statements for a direct {@link BatchedJoinStep} window without pushing onto the
         * {@code prefetched} stack, updating prefetch/overflow metrics consistently (O53a).
         */
        public Batch fetchDirect(final Collection<LookupKey> keys) {
            final int n = keys.size();
            final Batch fetched = fetch(keys, List.of(), () -> "batched join: " + n
                    + " right-hand lookup" + (n == 1 ? "" : "s") + " fetched together");
            if (fetched == null) {
                overflows++;
            } else if (!fetched.statements().isEmpty() || !fetched.counts().isEmpty()) {
                prefetches++;
            }
            return fetched;
        }

        /** Records one cache hit served directly from a {@link #fetchDirect} batch (O53a). */
        public void recordCacheHit() {
            cacheHits++;
        }

        /** Streams {@code (object, count)} pairs for {@code ?s <p> ?o} directly from {@code po} (O60). */
        public CloseableIteration<org.tripatha.store.query.RyaStoreQueryEngine.ObjectCount> groupCountByObject(
                final IRI predicate, final boolean distinctSubjects) {
            return groupCountByObject(predicate, distinctSubjects, null, null);
        }

        /** Sliced variant of {@link #groupCountByObject(IRI, boolean)} (O60b). */
        public CloseableIteration<org.tripatha.store.query.RyaStoreQueryEngine.ObjectCount> groupCountByObject(
                final IRI predicate, final boolean distinctSubjects, final byte[] fromRow, final byte[] toRow) {
            if (!(ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine qe)
                    || !(conf instanceof org.tripatha.store.StoreRdfConfiguration sc)) {
                return null;
            }
            return qe.groupCountByObject(RdfToRyaConversions.convertIRI(predicate), distinctSubjects, fromRow, toRow, sc);
        }

        /** Fast volatile check for whether any adaptive semi-join or predicate table is active (O55b/c/d). */
        public boolean hasAdaptiveTables() {
            return adaptiveCache != null && adaptiveCache.hasTables();
        }

        /**
         * Checks whether a stage-1 filter lookup ({@code O59}) produced at least one match across
         * the adaptive cache, the stage batch, or the query-scoped cache. Returns {@code true}
         * conservatively if the key was not cached (never drops a real match).
         */
        public boolean matchesStageBatch(final LookupKey key, final boolean countedPattern, final Batch stageBatch) {
            if (adaptiveCache != null && adaptiveCache.hasTables() && key.contexts().isEmpty()
                    && key.subject() != null && key.predicate() != null) {
                if (countedPattern && key.object() == null) {
                    final long cnt = adaptiveCache.lookupCount(key.subject(), key.predicate());
                    if (cnt >= 0L) {
                        return cnt > 0L;
                    }
                } else {
                    final Object raw = adaptiveCache.lookupRaw(key.subject(), key.predicate(), key.object());
                    if (raw != null) {
                        return raw != AdaptivePredicateCache.NO_MATCH;
                    }
                }
            }
            if (stageBatch != null) {
                if (countedPattern) {
                    final Long cnt = stageBatch.counts().get(key);
                    if (cnt != null) {
                        return cnt > 0L;
                    }
                }
                final List<Statement> stmts = stageBatch.statements().get(key);
                if (stmts != null) {
                    return !stmts.isEmpty();
                }
            }
            if (countedPattern) {
                final Long cachedCount = queryCounts.get(key);
                if (cachedCount != null) {
                    return cachedCount > 0L;
                }
            }
            final List<Statement> cachedList = queryStatements.get(key);
            if (cachedList != null) {
                return !cachedList.isEmpty();
            }
            return true;
        }

        /** Zero-allocation count lookup into {@link AdaptivePredicateCache}, or {@code -1} on miss (O55c). */
        public long lookupAdaptiveCount(final Resource subject, final IRI predicate) {
            if (adaptiveCache == null || !adaptiveCache.hasTables()) {
                return -1L;
            }
            final long cnt = adaptiveCache.lookupCount(subject, predicate);
            if (cnt >= 0L) {
                cacheHits++;
            }
            return cnt;
        }

        /** Zero-allocation raw lookup into {@link AdaptivePredicateCache}, or {@code null} on miss (O55b/c). */
        public Object lookupAdaptiveRaw(final Resource subject, final IRI predicate, final Value object) {
            if (adaptiveCache == null || !adaptiveCache.hasTables()) {
                return null;
            }
            final Object raw = adaptiveCache.lookupRaw(subject, predicate, object);
            if (raw != null) {
                cacheHits++;
            }
            return raw;
        }

        /** Prefetched predicate cardinality for streaming hash-join decisions (O63), or {@code -1}. */
        public long predicateCount(final IRI predicate) {
            return adaptiveCache == null ? -1L : adaptiveCache.predicateCount(predicate);
        }

        /** Backend random-lookup cost factor for streaming hash-join decisions (O63). */
        public int lookupCost() {
            return adaptiveCache != null ? adaptiveCache.lookupCost() : 8;
        }

        /**
         * Opens a streaming {@code po} scan for {@code predicate} that filters raw UTF-8 subject
         * bytes through {@code matcher} before decoding objects (O63), or {@code null} if the
         * store configuration does not support raw {@code po} scans.
         */
        public CloseableIteration<org.tripatha.store.query.RyaStoreQueryEngine.MatchedObject> scanPredicateForSubjects(
                final IRI predicate,
                final org.tripatha.store.query.RyaStoreQueryEngine.RawSubjectMatcher matcher) {
            return scanPredicateForSubjects(predicate, matcher, null, null);
        }

        /** Sliced variant of {@link #scanPredicateForSubjects(IRI, RyaStoreQueryEngine.RawSubjectMatcher)} (O63b). */
        public CloseableIteration<org.tripatha.store.query.RyaStoreQueryEngine.MatchedObject> scanPredicateForSubjects(
                final IRI predicate,
                final org.tripatha.store.query.RyaStoreQueryEngine.RawSubjectMatcher matcher,
                final byte[] fromRow, final byte[] toRow) {
            if (Boolean.TRUE.equals(conf.isPrefixRowsWithHash())
                    || conf.getRegexSubject() != null
                    || conf.getRegexPredicate() != null
                    || conf.getRegexObject() != null) {
                return null;
            }
            if (conf instanceof org.tripatha.store.StoreRdfConfiguration sc
                    && ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine qe) {
                return qe.scanPredicateForSubjects(RdfToRyaConversions.convertIRI(predicate), matcher, fromRow, toRow, sc);
            }
            return null;
        }

        /** Value-range restricted streaming {@code po} hash-join scan (O63c). */
        public CloseableIteration<org.tripatha.store.query.RyaStoreQueryEngine.MatchedObject> scanValueRangesForSubjects(
                final IRI predicate,
                final List<org.tripatha.api.domain.RyaValueRange> ranges,
                final org.tripatha.store.query.RyaStoreQueryEngine.RawSubjectMatcher matcher,
                final byte[] fromRow, final byte[] toRow) {
            if (Boolean.TRUE.equals(conf.isPrefixRowsWithHash())
                    || conf.getRegexSubject() != null
                    || conf.getRegexPredicate() != null
                    || conf.getRegexObject() != null) {
                return null;
            }
            if (conf instanceof org.tripatha.store.StoreRdfConfiguration sc
                    && ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine qe) {
                return qe.scanValueRangesForSubjects(RdfToRyaConversions.convertIRI(predicate), ranges, matcher,
                        fromRow, toRow, sc);
            }
            return null;
        }

        /**
         * Returns the backing list of statements if {@code (subject, predicate, object)} (all graphs)
         * is already held in a prefetched batch or the query-scoped cache, else {@code null} (O53a).
         */
        public List<Statement> getCachedStatements(final Resource subject, final IRI predicate, final Value object) {
            if (adaptiveCache != null && adaptiveCache.hasTables()) {
                final List<Statement> adaptive = adaptiveCache.lookupExisting(subject, predicate, object);
                if (adaptive != null) {
                    cacheHits++;
                    return adaptive;
                }
            }
            if (prefetched.isEmpty() && cachedStatementKeys.get() == 0) {
                return null;
            }
            final LookupKey key = LookupKey.of(subject, predicate, object);
            for (final Batch batch : prefetched) {
                final List<Statement> found = batch.statements().get(key);
                if (found != null) {
                    cacheHits++;
                    return found;
                }
            }
            if (cachedStatementKeys.get() > 0) {
                final List<Statement> cached = queryStatements.get(key);
                if (cached != null) {
                    cacheHits++;
                    return cached;
                }
            }
            return null;
        }

        /** @return how many batches were prefetched. */
        public long getPrefetchCount() {
            return prefetches;
        }

        /** @return how many batches were too large to hold, so their lookups went to the store. */
        public long getPrefetchOverflowCount() {
            return overflows;
        }

        /** @return how many lookups were answered from a prefetched batch. */
        public long getCacheHitCount() {
            return cacheHits;
        }

        /** @return how many lookups went to the store. */
        public long getStoreLookupCount() {
            return storeLookups;
        }

        @Override
        public CloseableIteration<? extends Statement> getStatements(final Resource subject, final IRI predicate,
                final Value object, final Resource... contexts) throws QueryEvaluationException {
            if (adaptiveCache != null && adaptiveCache.hasTables() && (contexts == null || contexts.length == 0)) {
                final List<Statement> adaptive = adaptiveCache.lookupExisting(subject, predicate, object);
                if (adaptive != null) {
                    cacheHits++;
                    return new CloseableIteratorIteration<>(adaptive.iterator());
                }
            }
            if (!prefetched.isEmpty() || !queryStatements.isEmpty()) {
                final LookupKey key = LookupKey.of(subject, predicate, object, contexts);
                for (final Batch batch : prefetched) {
                    final List<Statement> found = batch.statements().get(key);
                    if (found != null) {
                        cacheHits++;
                        return new CloseableIteratorIteration<>(found.iterator());
                    }
                }
                final List<Statement> cached = queryStatements.get(key);
                if (cached != null) {
                    cacheHits++;
                    return new CloseableIteratorIteration<>(cached.iterator());
                }
            }
            storeLookups++;
            if (object instanceof Literal lit
                    && (RDF.LANGSTRING.equals(lit.getDatatype()) || RDF.DIRLANGSTRING.equals(lit.getDatatype()))) {
                // Language tags are case-insensitive in RDF 1.1/1.2 ("abc"@EN == "abc"@en), while stored
                // rows preserve original tag case for compatibility. Widen the prefix to "<label>@" and
                // verify equality via RDF4J's Literal.equals (exact label + case-insensitive tag + dir).
                final CloseableIteration<Statement> base = subject != null
                        ? inGraphs(contexts, graph -> pattern(subject, predicate, null, graph))
                        : inGraphs(contexts, graph -> new RyaStatement(
                                null,
                                predicate == null ? null : RdfToRyaConversions.convertIRI(predicate),
                                RyaAnyTypeRange.startingWith(lit.getLabel() + "@"),
                                RdfToRyaConversions.convertResource(graph)));
                return new FilterIteration<>(base) {
                    @Override
                    protected boolean accept(final Statement st) {
                        return lit.equals(st.getObject());
                    }

                    @Override
                    protected void handleClose() {
                        base.close();
                    }
                };
            }
            return inGraphs(contexts, graph -> pattern(subject, predicate, object, graph));
        }

        /**
         * The statements whose object is a triple term starting with {@code prefix}
         * ({@link TripleTermResolver#prefix}), such as the terms about one subject: one range scan
         * of the predicate's objects, or of all objects without a predicate.
         */
        public CloseableIteration<? extends Statement> getStatementsAboutTripleTerms(final IRI predicate, final String prefix,
                final Resource... contexts) throws QueryEvaluationException {
            storeLookups++;
            final RyaIRI p = RdfToRyaConversions.convertIRI(predicate);
            try (StoreTrace.Reason why = StoreTrace.reason(() -> "triple terms: only statements about terms with the pattern's constant parts are read")) {
                // U+10FFFF: no text sorts after its UTF-8.
                return inGraphs(contexts, graph -> new RyaStatement(null, p, new RyaTypeRange(new RyaType(RyaSchema.TRIPLE_TERM, prefix),
                        new RyaType(RyaSchema.TRIPLE_TERM, prefix + "\uDBFF\uDFFF")), RdfToRyaConversions.convertResource(graph)));
            }
        }

        /**
         * The statements with this predicate (any, if {@code null}) whose object's data starts with
         * {@code prefix}, whatever the object's type: the range of {@code po} (or {@code osp}) that
         * holds them. Only for a caller that checks each object itself, as a {@code STRSTARTS}
         * filter does.
         */
        public CloseableIteration<? extends Statement> getStatementsWithObjectPrefix(final IRI predicate, final String prefix,
                final Resource... contexts) throws QueryEvaluationException {
            storeLookups++;
            final RyaIRI p = predicate == null ? null : RdfToRyaConversions.convertIRI(predicate);
            try (StoreTrace.Reason why = StoreTrace.reason(() -> "STRSTARTS: only objects starting with \"" + prefix + "\" are read")) {
                return inGraphs(contexts, graph -> new RyaStatement(null, p, RyaAnyTypeRange.startingWith(prefix),
                        RdfToRyaConversions.convertResource(graph)));
            }
        }

        /**
         * The statements with this predicate whose object is in one of the ranges of values
         * ({@code ValueRangePattern}): one range of {@code po} per range. Only for a caller that
         * checks each object itself, as the comparison filter the ranges were made for does.
         *
         * @param condition the comparisons, for the trace
         */
        public CloseableIteration<? extends Statement> getStatementsInValueRanges(final IRI predicate,
                final List<RyaValueRange> ranges, final String condition, final Resource... contexts)
                throws QueryEvaluationException {
            storeLookups++;
            final RyaIRI p = RdfToRyaConversions.convertIRI(predicate);
            final List<CloseableIteration<Statement>> parts = new ArrayList<>(ranges.size());
            try (StoreTrace.Reason why = StoreTrace.reason(() -> "value ranges: only objects with " + condition + " are read, "
                    + ranges.size() + " range" + (ranges.size() == 1 ? "" : "s"))) {
                for (final RyaValueRange range : ranges) {
                    parts.add(inGraphs(contexts, graph -> new RyaStatement(null, p, range, RdfToRyaConversions.convertResource(graph))));
                }
            } catch (final RuntimeException e) {
                parts.forEach(CloseableIteration::close);
                throw e;
            }
            return parts.size() == 1 ? parts.get(0) : new UnionIteration<>(parts);
        }

        /**
         * The entity index (ARCH.md 20.4.4, O23), when queries may use it: it is READY and
         * {@code query.useindex} is on. Null otherwise.
         */
        @Override
        public org.tripatha.store.index.EntityIndex entityIndex() {
            if (!conf.isUseIndex() || !(ryaDAO instanceof RyaStoreDAO dao)) {
                return null;
            }
            final IndexCatalog catalog = dao.getIndexCatalog();
            return catalog.isReady(org.tripatha.store.index.IndexType.ENTITY) ? catalog.entityIndex() : null;
        }

        /**
         * The subjects filed under {@code ?s predicate object} in one shard of the entity index,
         * in subject order, once per statement. Safe from any thread: it only opens a scan.
         */
        @Override
        public CloseableIteration<byte[]> entitySubjects(final byte[] shardRow, final byte[] term) {
            if (!(ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine engine)
                    || !(conf instanceof StoreRdfConfiguration storeConf)) {
                throw new QueryEvaluationException("The entity index needs Tripatha's store query engine");
            }
            try {
                return engine.entitySubjects(shardRow, term, storeConf);
            } catch (final RyaDAOException e) {
                throw new QueryEvaluationException(e);
            }
        }

        /**
         * Whether stars read from the entity index are intersected in the servers: the index is
         * usable and the store can (Accumulo with Tripatha's iterators, {@code query.entityindex.servers}).
         */
        @Override
        public boolean entityIntersectsInServers() {
            return entityIndex() != null && ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine engine
                    && conf instanceof StoreRdfConfiguration storeConf && engine.intersectsEntitiesInServers(storeConf);
        }

        /** The subjects every term has in each shard, intersected in the servers; unordered across shards. */
        @Override
        public CloseableIteration<org.tripatha.store.index.EntityIndex.Match> entityMatches(final List<byte[]> shardRows,
                final List<byte[]> terms) {
            if (!(ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine engine)
                    || !(conf instanceof StoreRdfConfiguration storeConf)) {
                throw new QueryEvaluationException("The entity index needs Tripatha's store query engine");
            }
            storeLookups++;
            try {
                return engine.entityMatches(shardRows, terms, storeConf);
            } catch (final RyaDAOException e) {
                throw new QueryEvaluationException(e);
            }
        }

        /** How many subjects every term has in these shards, and their rows, counted by the store. */
        public org.tripatha.store.spi.IntersectionCount entityCount(final List<byte[]> shardRows, final List<byte[]> terms) {
            if (!(ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine engine)
                    || !(conf instanceof StoreRdfConfiguration storeConf)) {
                throw new QueryEvaluationException("The entity index needs Tripatha's store query engine");
            }
            storeLookups++;
            try {
                return engine.entityCount(shardRows, terms, storeConf);
            } catch (final RyaDAOException e) {
                throw new QueryEvaluationException(e);
            }
        }

        /** Counts one more store lookup: for merges, whose scans other threads open. */
        @Override
        public void countLookup() {
            storeLookups++;
        }

        /**
         * Subjects that divide the store's subjects into about {@code slices} parts, sorted by
         * their UTF-8 bytes, for a merge join read in slices; none when the store can't tell.
         */
        @Override
        public List<byte[]> subjectBoundaries(final int slices) {
            return ryaDAO instanceof RyaStoreDAO dao ? dao.subjectBoundaries(slices) : List.of();
        }

        /** {@code po} split rows strictly inside {@code predicate}'s range, for {@link PredicateSliceStep} (O7b). */
        @Override
        public List<byte[]> predicateBoundaries(final IRI predicate, final int slices) {
            return ryaDAO instanceof RyaStoreDAO dao
                    ? dao.predicateBoundaries(RdfToRyaConversions.convertIRI(predicate), slices) : List.of();
        }

        /** One {@code po} slice of {@code ?s predicate ?o}, decoded as iterated (O7b). */
        @Override
        public CloseableIteration<RyaStatement> predicateSlice(final IRI predicate, final byte[] fromRow,
                final byte[] toRow) {
            storeLookups++;
            if (!(ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine engine)
                    || !(conf instanceof StoreRdfConfiguration storeConf)) {
                throw new UnsupportedOperationException("Predicate slices require RyaStoreQueryEngine");
            }
            return engine.predicateSlice(RdfToRyaConversions.convertIRI(predicate), fromRow, toRow, storeConf);
        }

        /**
         * The subjects of the statements {@code ?s predicate object} of every graph, in subject
         * order, as their UTF-8 bytes, once per statement: one range of {@code po}, or the slice of
         * it between two subjects. For a merge join ({@code SubjectMergeStep}), which reads only
         * subjects.
         *
         * @param from the first subject included, or null
         * @param to the first subject left out, or null
         */
        @Override
        public CloseableIteration<byte[]> subjectsInOrder(final IRI predicate, final Value object, final byte[] from,
                final byte[] to) {
            storeLookups++;
            if (!(ryaDAO.getQueryEngine() instanceof org.tripatha.store.query.RyaStoreQueryEngine engine)
                    || !(conf instanceof StoreRdfConfiguration storeConf)) {
                throw new QueryEvaluationException("Merge joins need Tripatha's store query engine");
            }
            try {
                return engine.subjects(RdfToRyaConversions.convertIRI(predicate), RdfToRyaConversions.convertValue(object),
                        from, to, storeConf);
            } catch (final RyaDAOException e) {
                throw new QueryEvaluationException(e);
            }
        }

        /** Runs a lookup with RDF4J's context semantics: no contexts means every graph; {@code null} the default graph only. */
        private CloseableIteration<Statement> inGraphs(final Resource[] contexts, final Function<Resource, RyaStatement> pattern) {
            if (contexts == null || contexts.length == 0) {
                return lookup(pattern.apply(null), false);
            }
            final Resource[] graphs = distinct(contexts);
            if (graphs.length == 1) {
                return lookup(pattern.apply(graphs[0]), graphs[0] == null);
            }
            return new Concat(pattern, graphs);
        }

        private CloseableIteration<Statement> lookup(final RyaStatement pattern, final boolean defaultGraphOnly) {
            final CloseableIteration<RyaStatement> found;
            try {
                found = ryaDAO.getQueryEngine().query(pattern, conf);
            } catch (final RyaDAOException e) {
                throw new QueryEvaluationException(e);
            }
            final CloseableIteration<RyaStatement> filtered = !defaultGraphOnly ? found
                    : new FilterIteration<RyaStatement>(found) {
                        @Override
                        protected boolean accept(final RyaStatement st) {
                            return st.getContext() == null;
                        }

                        @Override
                        protected void handleClose() {
                        }
                    };
            return new ConvertingIteration<RyaStatement, Statement>(filtered) {
                @Override
                protected Statement convert(final RyaStatement st) {
                    return RyaToRdfConversions.convertStatement(st);
                }
            };
        }

        /** Every triple term in the store, at any depth, that has these parts; {@code null} is a wildcard. */
        @Override
        public CloseableIteration<? extends TripleTerm> getTripleTerms(final Resource subject, final IRI predicate,
                final Value object) throws QueryEvaluationException {
            return tripleTerms(subject, predicate, object, false);
        }

        /**
         * The distinct triple terms in the store with these parts ({@code null} is a wildcard):
         * one range scan of the object order, where triple terms are together.
         *
         * @param topLevelOnly only terms that are objects of statements, not terms nested in
         *        them. The scan is then narrowed to the terms about {@code subject}, if given;
         *        nested terms can be inside a term about anything, so they need the whole range.
         */
        public CloseableIteration<TripleTerm> tripleTerms(final Resource subject, final IRI predicate, final Value object,
                final boolean topLevelOnly) throws QueryEvaluationException {
            final RyaIRI s = topLevelOnly ? RdfToRyaConversions.convertResource(subject) : null;
            final RyaIRI p = s == null ? null : RdfToRyaConversions.convertIRI(predicate);
            final String prefix = TripleTermResolver.prefix(s, p);
            // U+10FFFF: no text sorts after its UTF-8.
            final RyaStatement range = new RyaStatement(null, null, new RyaTypeRange(
                    new RyaType(RyaSchema.TRIPLE_TERM, prefix), new RyaType(RyaSchema.TRIPLE_TERM, prefix + "\uDBFF\uDFFF")));
            final CloseableIteration<RyaStatement> found;
            try (StoreTrace.Reason why = StoreTrace.reason(() -> "triple terms: the pattern's term is not bound by another pattern, so "
                    + (s == null ? "all stored triple terms are read" : "the stored triple terms about <" + s.getData() + "> are read"))) {
                storeLookups++;
                found = ryaDAO.getQueryEngine().query(range, conf);
            } catch (final RyaDAOException e) {
                throw new QueryEvaluationException(e);
            }
            return new LookAheadIteration<>() {
                private final Deque<TripleTerm> next = new ArrayDeque<>();
                private final Set<TripleTerm> nestedSeen = new HashSet<>();
                private RyaType last;

                @Override
                protected TripleTerm getNextElement() {
                    while (next.isEmpty() && found.hasNext()) {
                        // The same term is the object of adjacent rows: once per statement, graph and label.
                        final RyaType o = found.next().getObject();
                        if (!(o instanceof RyaTripleTerm) || o.equals(last)) {
                            continue;
                        }
                        last = o;
                        TripleTerm term = (TripleTerm) RyaToRdfConversions.convertValue(o);
                        offer(term);
                        while (!topLevelOnly && term.getObject() instanceof TripleTerm nested) {
                            // A nested term that is also an object of a statement comes from the scan itself.
                            if (nestedSeen.add(nested) && !isStatementObject(nested)) {
                                offer(nested);
                            }
                            term = nested;
                        }
                    }
                    return next.poll();
                }

                private void offer(final TripleTerm term) {
                    if ((subject == null || subject.equals(term.getSubject()))
                            && (predicate == null || predicate.equals(term.getPredicate()))
                            && (object == null || object.equals(term.getObject()))) {
                        next.add(term);
                    }
                }

                @Override
                protected void handleClose() {
                    found.close();
                }
            };
        }

        private boolean isStatementObject(final TripleTerm term) {
            try (CloseableIteration<RyaStatement> it = ryaDAO.getQueryEngine()
                    .query(new RyaStatement(null, null, RdfToRyaConversions.convertValue(term)), conf)) {
                return it.hasNext();
            } catch (final RyaDAOException e) {
                throw new QueryEvaluationException(e);
            }
        }

        @Override
        public ValueFactory getValueFactory() {
            return org.tripatha.api.RdfCloudTripleStoreConstants.VALUE_FACTORY;
        }

        /**
         * What a batch of lookups fetched: the statements of some, the counts of others
         * (ARCH.md 20.2.7, O26).
         */
        public record Batch(Map<LookupKey, List<Statement>> statements, Map<LookupKey, Long> counts) {
            /** Combines two fetched batches for two-stage selective prefetch (O59). */
            public Batch merge(final Batch other) {
                if (other == null) {
                    return null;
                }
                if (statements.isEmpty() && counts.isEmpty()) {
                    return other;
                }
                if (other.statements.isEmpty() && other.counts.isEmpty()) {
                    return this;
                }
                final Map<LookupKey, List<Statement>> mergedStmts;
                if (other.statements.isEmpty()) {
                    mergedStmts = statements;
                } else if (statements.isEmpty()) {
                    mergedStmts = other.statements;
                } else {
                    mergedStmts = HashMap.newHashMap(statements.size() + other.statements.size());
                    mergedStmts.putAll(statements);
                    mergedStmts.putAll(other.statements);
                }
                final Map<LookupKey, Long> mergedCounts;
                if (other.counts.isEmpty()) {
                    mergedCounts = counts;
                } else if (counts.isEmpty()) {
                    mergedCounts = other.counts;
                } else {
                    mergedCounts = HashMap.newHashMap(counts.size() + other.counts.size());
                    mergedCounts.putAll(counts);
                    mergedCounts.putAll(other.counts);
                }
                return new Batch(mergedStmts, mergedCounts);
            }
        }

        /** Statements fetched ahead for a batch of lookups; closing it sends those lookups to the store again. */
        public final class Prefetch implements AutoCloseable {
            private final Batch batch;
            private final boolean overflow;

            private Prefetch(final Batch batch, final boolean overflow) {
                this.batch = batch;
                this.overflow = overflow;
            }

            /** @return whether statements are held (and lookups served from memory) until closed. */
            public boolean isHeld() {
                return batch != null;
            }

            /** @return whether the batch held more than {@code query.join.prefetchlimit} statements. */
            public boolean isOverflow() {
                return overflow;
            }

            @Override
            public void close() {
                if (batch != null) {
                    prefetched.removeIf(m -> m == batch);
                }
            }
        }

        /** Looks up each graph in turn. */
        private final class Concat implements CloseableIteration<Statement> {
            private final Function<Resource, RyaStatement> pattern;
            private final Iterator<Resource> graphs;
            private CloseableIteration<Statement> current;

            Concat(final Function<Resource, RyaStatement> pattern, final Resource[] graphs) {
                this.pattern = pattern;
                this.graphs = Arrays.asList(graphs).iterator();
            }

            @Override
            public boolean hasNext() {
                while (current == null || !current.hasNext()) {
                    if (current != null) {
                        current.close();
                        current = null;
                    }
                    if (!graphs.hasNext()) {
                        return false;
                    }
                    final Resource g = graphs.next();
                    current = lookup(pattern.apply(g), g == null);
                }
                return true;
            }

            @Override
            public Statement next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return current.next();
            }

            @Override
            public void close() {
                if (current != null) {
                    current.close();
                    current = null;
                }
            }
        }
    }
}
