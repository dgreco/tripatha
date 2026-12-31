package org.tripatha.rdftriplestore.evaluation;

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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;

import org.tripatha.api.domain.RyaSchema;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;
import org.tripatha.rdftriplestore.evaluation.index.IndexTripleSource;
import org.tripatha.rdftriplestore.evaluation.index.IndexedStatementPattern;
import org.tripatha.rdftriplestore.evaluation.index.PreparedGeoFunction;
import org.tripatha.rdftriplestore.inference.InferenceEngine;
import org.tripatha.rdftriplestore.inference.InferenceEngineException;
import org.tripatha.rdftriplestore.utils.FixedStatementPattern;
import org.tripatha.rdftriplestore.utils.TransitivePropertySP;
import org.tripatha.store.trace.StoreTrace;
import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.CloseableIteratorIteration;
import org.eclipse.rdf4j.common.transaction.QueryEvaluationMode;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.BooleanLiteral;
import org.eclipse.rdf4j.model.util.Literals;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.Dataset;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.algebra.BinaryTupleOperator;
import org.eclipse.rdf4j.query.algebra.Exists;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.FunctionCall;
import org.eclipse.rdf4j.query.algebra.Group;
import org.eclipse.rdf4j.query.algebra.IRIFunction;
import org.eclipse.rdf4j.query.algebra.IsBNode;
import org.eclipse.rdf4j.query.algebra.IsURI;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.LeftJoin;
import org.eclipse.rdf4j.query.algebra.LocalName;
import org.eclipse.rdf4j.query.algebra.Namespace;
import org.eclipse.rdf4j.query.algebra.Not;
import org.eclipse.rdf4j.query.algebra.Order;
import org.eclipse.rdf4j.query.algebra.Projection;
import org.eclipse.rdf4j.query.algebra.Slice;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Str;
import org.eclipse.rdf4j.query.algebra.TripleRef;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.ValueExpr;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.helpers.TupleExprs;
import org.eclipse.rdf4j.query.algebra.helpers.collectors.VarNameCollector;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryBindingSet;
import org.eclipse.rdf4j.query.algebra.evaluation.NativeTripleTermSource;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryValueEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.TripleSource;
import org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.federation.FederatedServiceResolver;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.ArrayBindingBasedQueryEvaluationContext;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.DefaultEvaluationStrategy;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.evaluationsteps.LeftJoinQueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.iterator.OrderIterator;
import org.eclipse.rdf4j.query.algebra.evaluation.util.OrderComparator;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.evaluationsteps.ProjectionQueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.evaluationsteps.StatementPatternQueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.iterator.JoinIterator;

/**
 * RDF4J's stock evaluation, plus the two statement-pattern kinds produced by Tripatha's inference
 * rewrite, which must not be looked up in the store as ordinary patterns:
 * <ul>
 *   <li>{@link FixedStatementPattern}: matches a list of ontology statements held in memory;</li>
 *   <li>{@link TransitivePropertySP}: matches the transitive closure of a property, computed by
 *       the {@link InferenceEngine}. If neither end is bound it falls back to a plain lookup.</li>
 * </ul>
 * and {@link IndexedStatementPattern}s, whose matches come from a secondary index.
 */
public class RyaEvaluationStrategy extends DefaultEvaluationStrategy {
    private final InferenceEngine inferenceEngine;
    private final boolean storeStatistics;

    public RyaEvaluationStrategy(final TripleSource tripleSource, final Dataset dataset,
            final InferenceEngine inferenceEngine, final EvaluationStatistics statistics) {
        this(tripleSource, dataset, inferenceEngine, statistics, null);
    }

    public RyaEvaluationStrategy(final TripleSource tripleSource, final Dataset dataset,
            final InferenceEngine inferenceEngine, final EvaluationStatistics statistics,
            final FederatedServiceResolver serviceResolver) {
        super(tripleSource, dataset, serviceResolver, 0, statistics);
        setQueryEvaluationMode(QueryEvaluationMode.STRICT);
        this.inferenceEngine = inferenceEngine;
        storeStatistics = statistics instanceof RdfCloudTripleStoreEvaluationStatistics<?>;
    }

    /**
     * Uses an entity chain when this join tops one ({@link EntityChain}); otherwise a
     * {@link BatchedJoinStep} when the right side is a plain store lookup, optionally under
     * filters, and nothing calls for one of RDF4J's other join algorithms; otherwise RDF4J's own.
     */
    @Override
    protected QueryEvaluationStep prepare(final Join node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final QueryEvaluationStep chain = entityChain(node, context);
        if (chain != null) {
            return chain;
        }
        return batchedJoin(node, context, false);
    }

    private QueryEvaluationStep batchedJoin(final Join node, final QueryEvaluationContext context, final boolean staged) {
        final StatementPattern rightPattern = batchableRightPattern(node);
        if (rightPattern == null) {
            final QueryEvaluationStep compat = compatibleHashJoin(node, context);
            return compat != null ? compat : super.prepare(node, context);
        }
        final StoreTripleSource<?> source = (StoreTripleSource<?>) tripleSource;
        final QueryEvaluationStep left = precompile(node.getLeftArg(), context);
        node.setAlgorithm("RyaBatchedJoin");
        final JoinWindow window = JoinWindow.forJoin(node, joinBatchSize(source));
        StoreTrace.planningNote("join", () -> "RyaBatchedJoin for " + PlannerTrace.pattern(rightPattern)
                + ", window " + window.first() + " to " + window.maximum()
                + ", up to " + source.getConf().getJoinLookupThreads() + " lookup threads, "
                + (staged ? "one lookup left after the required check" : noChainReason()));
        if (node.getRightArg() instanceof Filter && rightPattern instanceof ValueRangePattern ranged
                && ranged.getContextVar() == null && !ranged.getRanges().isEmpty()) {
            final java.util.List<org.eclipse.rdf4j.query.algebra.ValueExpr> conditions = new java.util.ArrayList<>();
            TupleExpr cur = node.getRightArg();
            while (cur instanceof Filter f) {
                conditions.add(f.getCondition());
                cur = f.getArg();
            }
            final QueryEvaluationStep right = precompile(rightPattern, context);
            QueryEvaluationStep step = new BatchedJoinStep(left, right, rightPattern, source, window, context);
            for (int i = conditions.size() - 1; i >= 0; i--) {
                final QueryEvaluationStep inner = step;
                final org.eclipse.rdf4j.query.algebra.evaluation.QueryValueEvaluationStep cond =
                        precompile(conditions.get(i), context);
                step = bindings -> new org.eclipse.rdf4j.common.iteration.FilterIteration<>(inner.evaluate(bindings)) {
                    @Override
                    protected boolean accept(final BindingSet row) {
                        try {
                            return org.eclipse.rdf4j.query.algebra.evaluation.util.QueryEvaluationUtil
                                    .getEffectiveBooleanValue(cond.evaluate(row));
                        } catch (final org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException e) {
                            return false;
                        }
                    }

                    @Override
                    protected void handleClose() {
                    }
                };
            }
            return step;
        }
        final QueryEvaluationStep right = precompile(node.getRightArg(), context);
        return new BatchedJoinStep(left, right, rightPattern, source, window, context);
    }

    /**
     * Guards against RDF4J's {@code HashJoinIteration} dropping rows when a right-hand scoped
     * subquery projects an unbound variable shared with the left side (for example BSBM BI
     * {@code B05}).
     */
    private QueryEvaluationStep compatibleHashJoin(final Join node, final QueryEvaluationContext context) {
        if (!(node.getRightArg() instanceof org.eclipse.rdf4j.query.algebra.VariableScopeChange scoped
                && scoped.isVariableScopeChange())) {
            return null;
        }
        final java.util.Set<String> leftNames = node.getLeftArg().getBindingNames();
        final java.util.Set<String> rightNames = node.getRightArg().getBindingNames();
        final java.util.Set<String> leftAssured = node.getLeftArg().getAssuredBindingNames();
        final java.util.Set<String> rightAssured = node.getRightArg().getAssuredBindingNames();
        final java.util.List<String> assured = new java.util.ArrayList<>();
        final java.util.List<String> optional = new java.util.ArrayList<>();
        for (final String name : leftNames) {
            if (!rightNames.contains(name)) {
                continue;
            }
            if (leftAssured.contains(name) && rightAssured.contains(name)) {
                assured.add(name);
            } else {
                optional.add(name);
            }
        }
        if (optional.isEmpty()) {
            return null;
        }
        final QueryEvaluationStep left = precompile(node.getLeftArg(), context);
        final QueryEvaluationStep right = precompile(node.getRightArg(), context);
        final String[] assuredArr = assured.toArray(String[]::new);
        final String[] optionalArr = optional.toArray(String[]::new);
        node.setAlgorithm("CompatibleHashJoinIteration");
        return bindings -> new CompatibleHashJoinIteration(
                left.evaluate(bindings), right.evaluate(bindings), assuredArr, optionalArr);
    }

    /** Batches correlated {@code FILTER [NOT] EXISTS} driver lookups in doubling windows (ARCH.md 20.x, O46). */
    @Override
    protected QueryEvaluationStep prepare(final Filter node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final QueryEvaluationStep batched = batchedExists(node, context);
        return batched != null ? batched : super.prepare(node, context);
    }

    private QueryEvaluationStep batchedExists(final Filter node, final QueryEvaluationContext context) {
        if (!batchingAllowed() || node.isVariableScopeChange()) {
            return null;
        }
        final ValueExpr cond = node.getCondition();
        final Exists exists;
        final boolean negated;
        if (cond instanceof Exists e) {
            exists = e;
            negated = false;
        } else if (cond instanceof Not not && not.getArg() instanceof Exists e) {
            exists = e;
            negated = true;
        } else {
            return null;
        }
        final StatementPattern driver = batchableExistsDriver(exists, node.getArg());
        if (driver == null) {
            return null;
        }
        final StoreTripleSource<?> source = (StoreTripleSource<?>) tripleSource;
        final QueryEvaluationStep arg = precompile(node.getArg(), context);
        final QueryValueEvaluationStep condition = precompile(cond, context);
        final JoinWindow window = JoinWindow.forJoin(node, joinBatchSize(source));
        StoreTrace.planningNote("filter", () -> "RyaBatchedExists (" + (negated ? "NOT EXISTS" : "EXISTS")
                + ") for " + PlannerTrace.pattern(driver) + ", window " + window.first() + " to " + window.maximum()
                + ", up to " + source.getConf().getJoinLookupThreads() + " lookup threads");
        final boolean singlePattern = exists.getSubQuery() == driver;
        return new BatchedExistsFilterStep(arg, condition, driver, source, window, singlePattern, negated, context);
    }

    /**
     * Default join batch ceiling (O68b): 4,000 on distributed backends ({@code lookupCost >= 20},
     * HBase/Accumulo) so large fan-outs cut region/tablet RPC waves 4× while keeping the first
     * doubling window at 64 for low-LIMIT latency; 1,000 on local stores (RocksDB). An explicit
     * {@code query.join.batchsize} always wins.
     */
    private static int joinBatchSize(final StoreTripleSource<?> source) {
        final var conf = source.getConf();
        if (conf.get(org.tripatha.api.RdfCloudTripleStoreConfiguration.CONF_JOIN_BATCH_SIZE) != null) {
            return conf.getJoinBatchSize();
        }
        return source.lookupCost() >= 20 ? 4000 : conf.getJoinBatchSize();
    }

    private StatementPattern batchableExistsDriver(final Exists exists, final TupleExpr outer) {
        TupleExpr cur = exists.getSubQuery();
        while (cur != null) {
            if (cur instanceof Filter f && !f.isVariableScopeChange()) {
                cur = f.getArg();
            } else if (cur instanceof Join j && !j.isVariableScopeChange() && !j.isMergeJoin()) {
                cur = j.getLeftArg();
            } else if (cur instanceof LeftJoin lj && !lj.isVariableScopeChange()) {
                cur = lj.getLeftArg();
            } else {
                break;
            }
        }
        if (cur == null || cur.getClass() != StatementPattern.class) {
            return null;
        }
        final StatementPattern sp = (StatementPattern) cur;
        if (sp.isVariableScopeChange()) {
            return null;
        }
        if ((TripleTermRangeSource.refFor(sp) != null || objectPrefix(sp) != null)
                && !(boundBy(outer, sp.getSubjectVar()) || boundBy(outer, sp.getObjectVar()))) {
            return null;
        }
        final Set<String> outerNames = outer.getBindingNames();
        if (!sharesVariable(sp, outerNames)) {
            return null;
        }
        return sp;
    }

    private static boolean boundBy(final TupleExpr expr, final Var var) {
        return var != null && !var.hasValue() && expr.getAssuredBindingNames().contains(var.getName());
    }

    private static boolean sharesVariable(final StatementPattern sp, final Set<String> names) {
        return isBoundName(sp.getSubjectVar(), names)
                || isBoundName(sp.getPredicateVar(), names)
                || isBoundName(sp.getObjectVar(), names)
                || isBoundName(sp.getContextVar(), names);
    }

    private static boolean isBoundName(final Var var, final Set<String> names) {
        return var != null && !var.hasValue() && names.contains(var.getName());
    }

    /** Uses an entity chain when this OPTIONAL tops one ({@link EntityChain}); otherwise RDF4J's own. */
    @Override
    protected QueryEvaluationStep prepare(final LeftJoin node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final QueryEvaluationStep chain = entityChain(node, context);
        if (chain != null) {
            return chain;
        }
        StoreTrace.planningNote("join", () -> "RDF4J OPTIONAL, " + noChainReason());
        return super.prepare(node, context);
    }

    private String noChainReason() {
        if (!batchingAllowed()) {
            return "batching unavailable";
        }
        return ((StoreTripleSource<?>) tripleSource).getConf().isJoinEntityPrefetch()
                ? "no eligible entity chain" : "entity prefetch disabled";
    }

    /**
     * Builds the entity chain topped by this node: the driver's rows go through an
     * {@link EntityPrefetchStep}, and each link above is RDF4J's own nested loop, evaluated per
     * row, so results and their order are those of the plain plan.
     *
     * @return the chain's step, or {@code null} if this node tops no chain.
     */
    private QueryEvaluationStep entityChain(final BinaryTupleOperator top, final QueryEvaluationContext context) {
        if (!batchingAllowed() || !((StoreTripleSource<?>) tripleSource).getConf().isJoinEntityPrefetch()) {
            return null;
        }
        final EntityChain candidate = EntityChain.find(top);
        if (candidate == null) {
            return null;
        }
        final StoreTripleSource<?> source = (StoreTripleSource<?>) tripleSource;
        final JoinWindow window = JoinWindow.forJoin(top, joinBatchSize(source));
        final boolean stage = storeStatistics && source.getConf().isJoinCostBasedPrefetch()
                && source.getConf().isUseCompositeCardinality() && stageFirst(candidate, window.maximum());
        if (stage && candidate.links().size() == 2 && top instanceof Join join) {
            return batchedJoin(join, context, true);
        }
        final EntityChain chain = stage ? candidate.afterFirst() : candidate;
        final List<BinaryTupleOperator> links = new ArrayList<>(chain.links());
        final List<StatementPattern> patterns = new ArrayList<>(chain.patterns());
        // Order leading inner-join ground-object / counted filter links by ascending estimated
        // cardinality so O59b stages the most selective filter first (e.g. observedProperty before rdf:type).
        int filterRun = 0;
        while (filterRun < links.size() && !(links.get(filterRun) instanceof LeftJoin)
                && links.get(filterRun).getRightArg() instanceof StatementPattern sp
                && sp.getPredicateVar().hasValue()
                && (sp.getObjectVar().hasValue() || sp instanceof CountedPattern)) {
            filterRun++;
        }
        if (filterRun > 1) {
            final Integer[] idx = new Integer[filterRun];
            for (int i = 0; i < filterRun; i++) {
                idx[i] = i;
            }
            java.util.Arrays.sort(idx, java.util.Comparator.comparingDouble(
                    i -> patterns.get(i).getResultSizeEstimate()));
            final List<BinaryTupleOperator> reorderedLinks = new ArrayList<>(links);
            final List<StatementPattern> reorderedPatterns = new ArrayList<>(patterns);
            for (int i = 0; i < filterRun; i++) {
                reorderedLinks.set(i, links.get(idx[i]));
                reorderedPatterns.set(i, patterns.get(idx[i]));
            }
            links.clear();
            links.addAll(reorderedLinks);
            patterns.clear();
            patterns.addAll(reorderedPatterns);
        }
        final boolean[] innerJoin = new boolean[links.size()];
        for (int i = 0; i < innerJoin.length; i++) {
            innerJoin[i] = !(links.get(i) instanceof LeftJoin);
        }
        QueryEvaluationStep step = new EntityPrefetchStep(precompile(chain.driver(), context), patterns,
                innerJoin, source, window, context);
        StoreTrace.planningNote("join", () -> "RyaEntityPrefetch for " + links.size()
                + " lookups bound by the driver (" + links.stream().filter(LeftJoin.class::isInstance).count()
                + " OPTIONAL), window " + window.first() + " to " + window.maximum()
                + ", up to " + source.getConf().getJoinLookupThreads() + " lookup threads"
                + ", prefetch ahead " + source.getConf().isJoinPrefetchAhead());
        for (final BinaryTupleOperator link : links) {
            final QueryEvaluationStep left = step;
            final QueryEvaluationStep right = precompile(link.getRightArg(), context);
            if (link instanceof LeftJoin leftJoin) {
                step = leftJoin(leftJoin, left, right, context);
            } else if (right instanceof StoreStatementPatternStep directRight) {
                // Direct prefetched nested loop avoiding per-row JoinIterator/SingletonBindingIteration (O54c).
                step = directRight.joinOver(left);
                link.setAlgorithm("RyaEntityPrefetch");
            } else {
                // Not super.prepare(Join): RDF4J may pick a join there that doesn't look up per row.
                step = bindings -> JoinIterator.getInstance(left, right, bindings);
                link.setAlgorithm("RyaEntityPrefetch");
            }
        }
        return step;
    }

    private static boolean stageFirst(final EntityChain chain, final int batchSize) {
        return StarPrefetchCost.estimate(chain).map(cost -> {
            final boolean stage = cost.stageFirst(batchSize);
            StoreTrace.planningNote("join", () -> (stage ? "Check first" : "Prefetch together")
                    + " for " + PlannerTrace.pattern(chain.patterns().getFirst()) + ", estimated lookups "
                    + PlannerTrace.number(cost.together()) + " together, " + PlannerTrace.number(cost.staged())
                    + " staged, extra batch budget " + batchSize);
            return stage;
        }).orElse(false);
    }

    /** RDF4J's left join over these steps: what {@code LeftJoinQueryEvaluationStep.supply} builds when the right side has no subquery. */
    private QueryEvaluationStep leftJoin(final LeftJoin node, final QueryEvaluationStep left,
            final QueryEvaluationStep right, final QueryEvaluationContext context) {
        final VarNameCollector optionalVars = new VarNameCollector();
        node.getRightArg().visit(optionalVars);
        QueryValueEvaluationStep condition = null;
        if (node.hasCondition()) {
            node.getCondition().visit(optionalVars);
            condition = precompile(node.getCondition(), context);
        }
        return new LeftJoinQueryEvaluationStep(right, condition, left, node, optionalVars.getVarNames());
    }

    /** Whether lookups may be batched at all for this query. */
    private boolean batchingAllowed() {
        return tripleSource instanceof StoreTripleSource<?> source
                && source.getConf().getJoinBatchSize() > 1
                && source.getConf().getLimit() == null
                && dataset == null
                && !isTrackResultSize() && !isTrackTime();
    }

    /** @return the statement pattern under the join's right side if the join can be batched, else null. */
    private StatementPattern batchableRightPattern(final Join node) {
        if (!batchingAllowed() || node.isMergeJoin()) {
            return unbatched(node.isMergeJoin() ? "merge join already selected" : "batching unavailable");
        }
        // Same rule as RDF4J's own join: such a right side is evaluated without the left bindings.
        if (TupleExprs.isVariableScopeChange(node.getRightArg()) || TupleExprs.containsSubquery(node.getRightArg())) {
            return unbatched("independent right scope or subquery");
        }
        TupleExpr arg = node.getRightArg();
        while (arg instanceof Filter filter) {
            if (filter.isVariableScopeChange()) {
                return unbatched("filter changes scope");
            }
            arg = filter.getArg();
        }
        if (!(arg instanceof StatementPattern sp) || sp.isVariableScopeChange()
                || sp instanceof FixedStatementPattern || sp instanceof TransitivePropertySP) {
            return unbatched("right side is not a plain store lookup");
        }
        // An indexed pattern, or one read as a range of triple terms, object prefixes or values,
        // is a plain store lookup only once its subject or object is bound.
        if ((sp instanceof IndexedStatementPattern || sp instanceof ValueRangePattern
                || TripleTermRangeSource.refFor(sp) != null || objectPrefix(sp) != null)
                && !(boundByLeft(node, sp.getSubjectVar()) || boundByLeft(node, sp.getObjectVar()))) {
            return unbatched("range or index lookup lacks a driver binding");
        }
        return sp;
    }

    private static StatementPattern unbatched(final String reason) {
        StoreTrace.planningNote("join", () -> "RDF4J join, " + reason);
        return null;
    }

    /** The prefix a {@code STRSTARTS} filter requires of the pattern's object, when prefix ranges are on. */
    private String objectPrefix(final StatementPattern sp) {
        return tripleSource instanceof StoreTripleSource<?> source && source.getConf().isPrefixRanges()
                ? ObjectPrefixSource.prefixFor(sp) : null;
    }

    private static boolean boundByLeft(final Join node, final Var var) {
        return var != null && !var.hasValue() && node.getLeftArg().getAssuredBindingNames().contains(var.getName());
    }

    @Override
    protected QueryEvaluationStep prepare(final StatementPattern node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        if (node instanceof CountedPattern counted && tripleSource instanceof StoreTripleSource<?> source) {
            return new CountedPatternStep(counted, super.prepare(node, context), source);
        }
        if (node instanceof IndexedStatementPattern indexed && IndexTripleSource.supports(tripleSource)) {
            return new StatementPatternQueryEvaluationStep(node, context,
                    new IndexTripleSource((StoreTripleSource<?>) tripleSource, indexed.getIndexQuery()));
        }
        if (node instanceof FixedStatementPattern) {
            final FixedStatementPattern fixed = (FixedStatementPattern) node;
            return bindings -> join(fixed, fixed.statements, bindings);
        }
        if (node instanceof TransitivePropertySP && inferenceEngine != null) {
            final QueryEvaluationStep plain = super.prepare(node, context);
            return bindings -> {
                final Value subj = getVarValue(node.getSubjectVar(), bindings);
                final Value pred = getVarValue(node.getPredicateVar(), bindings);
                final Value obj = getVarValue(node.getObjectVar(), bindings);
                if (!(pred instanceof IRI) || (subj == null && obj == null)) {
                    return plain.evaluate(bindings);
                }
                final Value ctx = node.getContextVar() == null ? null : getVarValue(node.getContextVar(), bindings);
                final Resource[] contexts = ctx instanceof Resource ? new Resource[] { (Resource) ctx } : new Resource[0];
                try {
                    final Set<Statement> closure = inferenceEngine.findTransitiveProperty(
                            subj instanceof Resource ? (Resource) subj : null, (IRI) pred, obj, contexts);
                    if (closure == null) {
                        return plain.evaluate(bindings);
                    }
                    return join(node, closure, bindings);
                } catch (final InferenceEngineException e) {
                    throw new QueryEvaluationException(e);
                }
            };
        }
        if (node instanceof ValueRangePattern ranged && tripleSource instanceof StoreTripleSource<?> source) {
            return new StatementPatternQueryEvaluationStep(node, context, new ValueRangeSource(source, ranged));
        }
        if (tripleSource instanceof StoreTripleSource<?> source) {
            final TripleRef termRef = TripleTermRangeSource.refFor(node);
            if (termRef != null) {
                final String constantPrefix = TripleTermRangeSource.prefixFor(node);
                if (constantPrefix != null) {
                    return new StatementPatternQueryEvaluationStep(node, context, new TripleTermRangeSource(source, constantPrefix));
                }
                final QueryEvaluationStep plain = super.prepare(node, context);
                return bindings -> {
                    final Value subj = getVarValue(termRef.getSubjectVar(), bindings);
                    if (subj instanceof Resource resource) {
                        final Value pred = getVarValue(termRef.getPredicateVar(), bindings);
                        final String prefix = TripleTermRangeSource.prefixForValues(resource, pred);
                        return new StatementPatternQueryEvaluationStep(node, context,
                                new TripleTermRangeSource(source, prefix)).evaluate(bindings);
                    }
                    return plain.evaluate(bindings);
                };
            }
            final String objectPrefix = objectPrefix(node);
            if (objectPrefix != null) {
                return new StatementPatternQueryEvaluationStep(node, context, new ObjectPrefixSource(source, objectPrefix));
            }
            if (node.getClass() == StatementPattern.class
                    && node.getContextVar() == null
                    && node.getScope() == StatementPattern.Scope.DEFAULT_CONTEXTS
                    && dataset == null
                    && !isTrackResultSize() && !isTrackTime()
                    && !hasNamedConstant(node)) {
                return new StoreStatementPatternStep(node, source, context);
            }
        }
        return super.prepare(node, context);
    }

    private static boolean hasNamedConstant(final StatementPattern sp) {
        return isNamedConstant(sp.getSubjectVar())
                || isNamedConstant(sp.getPredicateVar())
                || isNamedConstant(sp.getObjectVar());
    }

    private static boolean isNamedConstant(final Var v) {
        return v != null && v.hasValue() && !v.isAnonymous();
    }

    /**
     * Activates RDF4J 6's {@link ArrayBindingBasedQueryEvaluationContext} for {@link org.eclipse.rdf4j.query.algebra.QueryRoot}
     * while preserving {@link StatementPattern#getCardinality()} estimates (which RDF4J's
     * {@code findAllVariablesUsedInQuery} clears when it interns non-constant {@code Var} children;
     * ARCH.md 20.3.19, O51d).
     */
    @Override
    public QueryEvaluationStep precompile(final TupleExpr expr) {
        if (expr instanceof org.eclipse.rdf4j.query.algebra.QueryRoot root
                && !(root.getArg() instanceof org.eclipse.rdf4j.query.algebra.DescribeOperator)) {
            final java.util.List<StatementPattern> patterns = new java.util.ArrayList<>();
            final java.util.List<Double> cards = new java.util.ArrayList<>();
            root.visit(new org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor<RuntimeException>() {
                @Override
                public void meet(final StatementPattern node) {
                    if (node.isCardinalitySet()) {
                        patterns.add(node);
                        cards.add(node.getCardinality());
                    }
                }
            });
            final String[] allVars = ArrayBindingBasedQueryEvaluationContext.findAllVariablesUsedInQuery(root);
            for (int i = 0; i < patterns.size(); i++) {
                patterns.get(i).setCardinality(cards.get(i));
            }
            final QueryEvaluationContext minimal = new QueryEvaluationContext.Minimal(
                    dataset, tripleSource.getValueFactory(), tripleSource.getComparator());
            final QueryEvaluationContext context = new ArrayBindingBasedQueryEvaluationContext(
                    minimal, allVars, tripleSource.getComparator());
            return precompile(root, context);
        }
        return super.precompile(expr);
    }

    /** Adds the node types RDF4J's dispatch doesn't know: a {@link SubjectMergeJoin} and a {@link SubjectMergeCount}. */
    @Override
    public QueryEvaluationStep precompile(final TupleExpr expr, final QueryEvaluationContext context) {
        if (expr instanceof EagerPartialGroupStep.KeyBatchPlaceholder driver) {
            return driver.step();
        }
        if (expr instanceof SubjectMergeJoin merge) {
            return prepare(merge, context);
        }
        if (expr instanceof BushyHashJoin bushy) {
            final QueryEvaluationStep left = precompile(bushy.getLeftArg(), context);
            final QueryEvaluationStep right = precompile(bushy.getRightArg(), context);
            final java.util.List<StatementPattern> revOrder = BushyHashJoinOptimizer.orderPatternsFromBound(
                    bushy.getLeftArg(), bushy.getJoinVar());
            if (revOrder != null && batchingAllowed()) {
                final ThreadLocal<java.util.List<BindingSet>> reverseKeys = new ThreadLocal<>();
                TupleExpr revExpr = new EagerPartialGroupStep.KeyBatchPlaceholder(bushy.getJoinVar(), reverseKeys);
                for (final StatementPattern sp : revOrder) {
                    revExpr = new Join(revExpr, sp.clone());
                }
                final QueryEvaluationStep leftReverse = precompile(revExpr, context);
                return new BushyHashJoinStep(left, right, leftReverse, reverseKeys, bushy.getJoinVar(), context);
            }
            return new BushyHashJoinStep(left, right, bushy.getJoinVar(), context);
        }
        if (expr instanceof PredicateSlicePattern slice) {
            final QueryEvaluationStep fallback = precompile(slice.getPattern(), context);
            return tripleSource instanceof StoreTripleSource<?> source
                    ? new PredicateSliceStep(slice, source, fallback, context) : fallback;
        }
        if (expr instanceof SubjectMergeCount count) {
            final QueryEvaluationStep group = precompile(count.getGroup(), context);
            return tripleSource instanceof StoreTripleSource<?> source ? new SubjectMergeCountStep(count, source, group, context)
                    : group;
        }
        return super.precompile(expr, context);
    }

    /**
     * A merge join of a star's constant patterns ({@link SubjectMergeStep}). The nested loop of
     * the same patterns serves rows that already bind the subject, and any triple source but the
     * store's.
     */
    private QueryEvaluationStep prepare(final SubjectMergeJoin node, final QueryEvaluationContext context) {
        QueryEvaluationStep nestedLoop = null;
        for (final StatementPattern sp : node.getPatterns()) {
            final QueryEvaluationStep left = nestedLoop;
            final QueryEvaluationStep right = precompile(sp, context);
            nestedLoop = left == null ? right : bindings -> JoinIterator.getInstance(left, right, bindings);
        }
        if (!(tripleSource instanceof StoreTripleSource<?> source)) {
            return nestedLoop;
        }
        return new SubjectMergeStep(node, source, nestedLoop, context);
    }

    /** A triple term in a pattern: matched in memory when it is already bound, else read from the store. */
    @Override
    protected QueryEvaluationStep prepare(final TripleRef node, final QueryEvaluationContext context) {
        return tripleSource instanceof NativeTripleTermSource source ? new TripleRefStep(node, source, context)
                : super.prepare(node, context);
    }

    /** Ensures {@code ORDER BY} sorts Tripatha blank-node IRIs as blank nodes before IRIs (SPARQL 1.1/1.2). */
    @Override
    protected QueryEvaluationStep prepare(final Order node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final QueryEvaluationStep arg = precompile(node.getArg(), context);
        final OrderComparator cmp = new OrderComparator(this, node, new TripathaValueComparator(), context);
        return bindings -> new OrderIterator(arg.evaluate(bindings), cmp);
    }

    private static boolean isInternalBNode(final Value value) {
        return value instanceof IRI iri && iri.stringValue().startsWith(RyaSchema.BNODE_NAMESPACE);
    }

    private static boolean isLogicalBNode(final Value value) {
        return value instanceof BNode || isInternalBNode(value);
    }

    /** Treats Tripatha's internal {@link RyaSchema#BNODE_NAMESPACE} IRIs as blank nodes for {@code isBlank()}. */
    @Override
    protected QueryValueEvaluationStep prepare(final IsBNode node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final QueryValueEvaluationStep argStep = precompile(node.getArg(), context);
        return bindings -> BooleanLiteral.valueOf(isLogicalBNode(argStep.evaluate(bindings)));
    }

    /** Excludes Tripatha's internal {@link RyaSchema#BNODE_NAMESPACE} IRIs from {@code isIRI()}/{@code isURI()}. */
    @Override
    protected QueryValueEvaluationStep prepare(final IsURI node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final QueryValueEvaluationStep argStep = precompile(node.getArg(), context);
        return bindings -> {
            final Value val = argStep.evaluate(bindings);
            return BooleanLiteral.valueOf(val instanceof IRI && !isInternalBNode(val));
        };
    }

    /** Rejects Tripatha's internal blank-node IRIs in {@code STR()} per SPARQL 1.1 (type error on blank nodes). */
    @Override
    protected QueryValueEvaluationStep prepare(final Str node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final QueryValueEvaluationStep argStep = precompile(node.getArg(), context);
        return bindings -> {
            final Value argValue = argStep.evaluate(bindings);
            if (argValue instanceof IRI && !isInternalBNode(argValue)) {
                return tripleSource.getValueFactory().createLiteral(argValue.toString());
            } else if (argValue instanceof Literal literal) {
                if (Literals.isLanguageLiteral(literal) || !XSD.STRING.equals(literal.getDatatype())) {
                    return tripleSource.getValueFactory().createLiteral(literal.getLabel());
                }
                return literal;
            }
            throw new ValueExprEvaluationException("Cannot get string value of " + argValue);
        };
    }

    /** Rejects Tripatha's internal blank-node IRIs in {@code IRI()}/{@code URI()} per SPARQL 1.1 (type error on blank nodes). */
    @Override
    protected QueryValueEvaluationStep prepare(final IRIFunction node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final QueryValueEvaluationStep argStep = precompile(node.getArg(), context);
        final QueryValueEvaluationStep fallback = super.prepare(node, context);
        return bindings -> {
            final Value val = argStep.evaluate(bindings);
            if (isInternalBNode(val)) {
                throw new ValueExprEvaluationException("Cannot convert blank node to IRI");
            }
            if (val instanceof IRI) {
                return val;
            }
            return fallback.evaluate(bindings);
        };
    }

    /** Rejects Tripatha's internal blank-node IRIs in {@code NAMESPACE()}. */
    @Override
    protected QueryValueEvaluationStep prepare(final Namespace node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final QueryValueEvaluationStep argStep = precompile(node.getArg(), context);
        return bindings -> {
            final Value val = argStep.evaluate(bindings);
            if (val instanceof IRI iri && !isInternalBNode(iri)) {
                return tripleSource.getValueFactory().createIRI(iri.getNamespace());
            }
            throw new ValueExprEvaluationException("Not an IRI: " + val);
        };
    }

    /** Rejects Tripatha's internal blank-node IRIs in {@code LOCALNAME()}. */
    @Override
    protected QueryValueEvaluationStep prepare(final LocalName node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final QueryValueEvaluationStep argStep = precompile(node.getArg(), context);
        return bindings -> {
            final Value val = argStep.evaluate(bindings);
            if (val instanceof IRI iri && !isInternalBNode(iri)) {
                return tripleSource.getValueFactory().createLiteral(iri.getLocalName());
            }
            throw new ValueExprEvaluationException("Not an IRI: " + val);
        };
    }

    /** Bounded top-K heap for {@code ORDER BY ... LIMIT K [OFFSET M]} (ARCH.md 20.3.18, O50a). */
    @Override
    protected QueryEvaluationStep prepare(final Slice node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        if (!isTrackResultSize() && !isTrackTime() && node.hasLimit() && node.getLimit() > 0) {
            final long offset = node.hasOffset() ? node.getOffset() : 0L;
            final long limit = node.getLimit();
            if (offset >= 0 && offset + limit <= TopKOrderStep.MAX_K) {
                final TupleExpr arg = node.getArg();
                if (arg instanceof Order order) {
                    final QueryEvaluationStep inner = precompile(order.getArg(), context);
                    return new TopKOrderStep(inner, order, expr -> precompile(expr, context), (int) offset, (int) limit);
                }
                if (arg instanceof Projection proj && proj.getArg() instanceof Order order) {
                    final QueryEvaluationStep inner = precompile(order.getArg(), context);
                    final QueryEvaluationStep topK = new TopKOrderStep(inner, order, expr -> precompile(expr, context),
                            (int) offset, (int) limit);
                    return new ProjectionQueryEvaluationStep(proj, topK, context);
                }
            }
        }
        return super.prepare(node, context);
    }

    /** Primitive {@code GROUP BY} fast path, streaming PO group-count (O60), and eager partial aggregation (O50b, O54b). */
    @Override
    protected QueryEvaluationStep prepare(final Group node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        if (!isTrackResultSize() && !isTrackTime() && FastGroupStep.supports(node)) {
            if (tripleSource instanceof StoreTripleSource<?> source) {
                final EagerPartialGroupStep eager = EagerPartialGroupStep.tryCreate(
                        node, this, tripleSource.getValueFactory(), context);
                if (eager != null) {
                    return eager;
                }
                final QueryEvaluationStep input = precompile(node.getArg(), context);
                final FastGroupStep fast = FastGroupStep.tryCreate(node, input, tripleSource.getValueFactory(), context);
                if (fast != null) {
                    if (dataset == null) {
                        final SortedPoGroupCountStep poGroup = SortedPoGroupCountStep.tryCreate(
                                node, source, tripleSource.getValueFactory(), context, fast);
                        if (poGroup != null) {
                            return poGroup;
                        }
                    }
                    return fast;
                }
            } else {
                final QueryEvaluationStep input = precompile(node.getArg(), context);
                final FastGroupStep fast = FastGroupStep.tryCreate(node, input, tripleSource.getValueFactory(), context);
                if (fast != null) {
                    return fast;
                }
            }
        }
        return super.prepare(node, context);
    }

    /** Level-synchronous batched BFS for single-predicate transitive property paths (O61). */
    @Override
    protected QueryEvaluationStep prepare(final org.eclipse.rdf4j.query.algebra.ArbitraryLengthPath node,
            final QueryEvaluationContext context) throws QueryEvaluationException {
        final QueryEvaluationStep fallback = super.prepare(node, context);
        if (!isTrackResultSize() && !isTrackTime() && dataset == null
                && tripleSource instanceof StoreTripleSource<?> source) {
            final BatchedArbitraryLengthPathStep batched = BatchedArbitraryLengthPathStep.tryCreate(
                    node, source, context, fallback);
            if (batched != null) {
                return batched;
            }
        }
        return fallback;
    }

    /** Rejects internal blank-node IRIs as the predicate of an inline {@code <<( ?s ?p ?o )>>} expression. */
    @Override
    protected QueryValueEvaluationStep prepare(final org.eclipse.rdf4j.query.algebra.ValueExprTripleRef node,
            final QueryEvaluationContext context) throws QueryEvaluationException {
        final QueryValueEvaluationStep predStep = precompile(node.getPredicateVar(), context);
        final QueryValueEvaluationStep fallback = super.prepare(node, context);
        return bs -> {
            final Value p = predStep.evaluate(bs);
            if (isInternalBNode(p)) {
                throw new ValueExprEvaluationException("Triple term predicate must be an IRI, not blank node: " + p);
            }
            return fallback.evaluate(bs);
        };
    }

    /** Constant-shape GeoSPARQL relations reuse one prepared JTS geometry per query (O43), Unicode code-point string built-ins, and fused float/double string casts (O50b). */
    @Override
    public QueryValueEvaluationStep prepare(final FunctionCall node, final QueryEvaluationContext context)
            throws QueryEvaluationException {
        final ValueFactory vf = tripleSource.getValueFactory();
        if (org.eclipse.rdf4j.model.vocabulary.RDF.STATEMENT.stringValue().equals(node.getURI())
                && node.getArgs().size() == 3) {
            final QueryValueEvaluationStep subjStep = precompile(node.getArgs().get(0), context);
            final QueryValueEvaluationStep predStep = precompile(node.getArgs().get(1), context);
            final QueryValueEvaluationStep objStep = precompile(node.getArgs().get(2), context);
            return bs -> {
                final Value s = subjStep.evaluate(bs);
                final Value p = predStep.evaluate(bs);
                final Value o = objStep.evaluate(bs);
                if (!(s instanceof Resource r)) {
                    throw new ValueExprEvaluationException("TRIPLE() subject must be IRI or blank node: " + s);
                }
                if (!(p instanceof IRI predIri) || isInternalBNode(predIri)) {
                    throw new ValueExprEvaluationException("TRIPLE() predicate must be an IRI: " + p);
                }
                if (o == null) {
                    throw new ValueExprEvaluationException("TRIPLE() object must be bound");
                }
                return vf.createTripleTerm(r, predIri, o);
            };
        }
        final QueryValueEvaluationStep geo = PreparedGeoFunction.prepare(node, vf, arg -> precompile(arg, context));
        if (geo != null) {
            return geo;
        }
        final QueryValueEvaluationStep unicodeFn = UnicodeStringFunctions.prepare(node, vf, arg -> precompile(arg, context));
        if (unicodeFn != null) {
            return unicodeFn;
        }
        final String floatVar = FastGroupStep.unwrapStringCast(node, XSD.FLOAT.stringValue());
        if (floatVar != null) {
            final boolean viaStr = node.getArgs().get(0) instanceof FunctionCall;
            final java.util.function.Function<BindingSet, Value> getter = context.getValue(floatVar);
            return bs -> {
                final Value v = getter.apply(bs);
                if (v == null) {
                    throw new ValueExprEvaluationException("Unbound variable " + floatVar);
                }
                if (!viaStr) {
                    if (!(v instanceof org.eclipse.rdf4j.model.Literal lit) || lit.getLanguage().isPresent()) {
                        throw new ValueExprEvaluationException("Cannot cast to xsd:float: " + v);
                    }
                    final org.eclipse.rdf4j.model.base.CoreDatatype dt = lit.getCoreDatatype();
                    if (dt == org.eclipse.rdf4j.model.base.CoreDatatype.XSD.BOOLEAN) {
                        return vf.createLiteral(lit.booleanValue() ? 1.0f : 0.0f);
                    }
                    if (dt != org.eclipse.rdf4j.model.base.CoreDatatype.XSD.STRING
                            && !(dt.isXSDDatatype() && ((org.eclipse.rdf4j.model.base.CoreDatatype.XSD) dt).isNumericDatatype())) {
                        throw new ValueExprEvaluationException("Cannot cast " + dt + " to xsd:float");
                    }
                }
                try {
                    return vf.createLiteral(FastGroupStep.parseXsdFloat(v.stringValue()));
                } catch (final NumberFormatException e) {
                    throw new ValueExprEvaluationException("Invalid xsd:float: " + v.stringValue(), e);
                }
            };
        }
        final String doubleVar = FastGroupStep.unwrapStringCast(node, XSD.DOUBLE.stringValue());
        if (doubleVar != null) {
            final boolean viaStr = node.getArgs().get(0) instanceof FunctionCall;
            final java.util.function.Function<BindingSet, Value> getter = context.getValue(doubleVar);
            return bs -> {
                final Value v = getter.apply(bs);
                if (v == null) {
                    throw new ValueExprEvaluationException("Unbound variable " + doubleVar);
                }
                if (!viaStr) {
                    if (!(v instanceof org.eclipse.rdf4j.model.Literal lit) || lit.getLanguage().isPresent()) {
                        throw new ValueExprEvaluationException("Cannot cast to xsd:double: " + v);
                    }
                    final org.eclipse.rdf4j.model.base.CoreDatatype dt = lit.getCoreDatatype();
                    if (dt == org.eclipse.rdf4j.model.base.CoreDatatype.XSD.BOOLEAN) {
                        return vf.createLiteral(lit.booleanValue() ? 1.0d : 0.0d);
                    }
                    if (dt != org.eclipse.rdf4j.model.base.CoreDatatype.XSD.STRING
                            && !(dt.isXSDDatatype() && ((org.eclipse.rdf4j.model.base.CoreDatatype.XSD) dt).isNumericDatatype())) {
                        throw new ValueExprEvaluationException("Cannot cast " + dt + " to xsd:double");
                    }
                }
                try {
                    return vf.createLiteral(FastGroupStep.parseXsdDouble(v.stringValue()));
                } catch (final NumberFormatException e) {
                    throw new ValueExprEvaluationException("Invalid xsd:double: " + v.stringValue(), e);
                }
            };
        }
        return super.prepare(node, context);
    }

    /**
     * Binds the pattern's variables to each statement that agrees with the values already bound.
     */
    private static CloseableIteration<BindingSet> join(final StatementPattern sp, final Collection<Statement> statements,
            final BindingSet bindings) {
        final Var s = sp.getSubjectVar();
        final Var p = sp.getPredicateVar();
        final Var o = sp.getObjectVar();
        final Var c = sp.getContextVar();
        final Value sv = getVarValue(s, bindings);
        final Value pv = getVarValue(p, bindings);
        final Value ov = getVarValue(o, bindings);
        final Value cv = c == null ? null : getVarValue(c, bindings);

        final List<BindingSet> out = new ArrayList<>();
        for (final Statement st : statements) {
            if (!matches(sv, st.getSubject()) || !matches(pv, st.getPredicate()) || !matches(ov, st.getObject())
                    || (cv != null && st.getContext() != null && !cv.equals(st.getContext()))) {
                continue;
            }
            final QueryBindingSet result = new QueryBindingSet(bindings);
            bind(result, s, st.getSubject());
            bind(result, p, st.getPredicate());
            bind(result, o, st.getObject());
            if (st.getContext() != null) {
                bind(result, c, st.getContext());
            }
            out.add(result);
        }
        return new CloseableIteratorIteration<>(out.iterator());
    }

    private static boolean matches(final Value bound, final Value actual) {
        return bound == null || bound.equals(actual);
    }

    private static void bind(final QueryBindingSet result, final Var var, final Value value) {
        if (var != null && !var.isConstant() && !result.hasBinding(var.getName())) {
            result.addBinding(var.getName(), value);
        }
    }
}
