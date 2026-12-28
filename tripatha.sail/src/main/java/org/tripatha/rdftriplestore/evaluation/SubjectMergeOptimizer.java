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
package org.tripatha.rdftriplestore.evaluation;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.Dataset;
import org.eclipse.rdf4j.query.algebra.AbstractQueryModelNode;
import org.eclipse.rdf4j.query.algebra.Difference;
import org.eclipse.rdf4j.query.algebra.Distinct;
import org.eclipse.rdf4j.query.algebra.Extension;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.Group;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.LeftJoin;
import org.eclipse.rdf4j.query.algebra.MultiProjection;
import org.eclipse.rdf4j.query.algebra.Order;
import org.eclipse.rdf4j.query.algebra.Projection;
import org.eclipse.rdf4j.query.algebra.QueryModelNode;
import org.eclipse.rdf4j.query.algebra.QueryRoot;
import org.eclipse.rdf4j.query.algebra.Reduced;
import org.eclipse.rdf4j.query.algebra.Slice;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.Union;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryOptimizer;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.algebra.helpers.AbstractQueryModelVisitor;
import org.eclipse.rdf4j.query.algebra.helpers.TupleExprs;
import org.eclipse.rdf4j.query.algebra.helpers.collectors.VarNameCollector;
import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.rdftriplestore.inference.InferJoin;
import org.tripatha.rdftriplestore.utils.FixedStatementPattern;
import org.tripatha.store.trace.StoreTrace;

/**
 * Replaces the constant patterns of a star with a {@link SubjectMergeJoin}, when reading their
 * subject lists in order costs less than looking each one up per row (ARCH.md 20.4.1, O22).
 *
 * <p>A star pattern is {@code ?x p o}: a plain statement pattern in the default scope, with a
 * variable subject, a constant IRI predicate and a constant object. In a chain of joins whose
 * first argument, the driver that join ordering chose, is a star pattern on {@code ?x}, the star
 * patterns on {@code ?x} are candidates. Each one's length is its {@code po} counter. A candidate
 * is merged if its length is at most {@code query.join.mergeratio} times the shortest one's,
 * that is, if reading it costs less than looking up the shortest list's subjects in it.
 * The merge node becomes the chain's first argument, and the other arguments follow in their
 * order: patterns left out (a whole class, say) are then looked up for the merge's rows only.
 *
 * <p><b>A pattern on its own</b> (ARCH.md 20.4.3, O7a): a star pattern that isn't merged with
 * another, but is evaluated once per query, becomes a merge of one list when its {@code po} counter
 * is at least {@code query.join.mergesingle}: {@code ?x a :C} alone, under a count, a filter or a
 * {@code DISTINCT}, or as the driver of a chain whose other patterns are looked up. It is then read
 * as subjects only, in slices on threads of their own, instead of as statements decoded on the
 * query thread; its rows are the same, a subject with several statements giving several. Evaluated
 * once means that only unary operators, unions and the left sides of joins, OPTIONALs and MINUS
 * lie between it and the query's root: on a join's right side it would be evaluated per row. Not
 * under a {@code LIMIT} shorter than that length, which one scan answers sooner.
 *
 * <p>Inner joins can be reordered freely, so the answers don't change. The chain is walked down
 * plain joins only: a filter, an OPTIONAL or a join with a scope of its own ends it. Nothing is
 * rewritten without counters (they decide), with a dataset, with a result limit or with the
 * hashed row layout, whose {@code po} rows are not sorted by subject within a predicate and object.
 *
 * <p>Runs after {@link LeftDeepJoinOptimizer}, so that the merge is the driver of the batched
 * joins and entity chains above it.
 */
public final class SubjectMergeOptimizer implements QueryOptimizer {
    private final EvaluationStatistics statistics;
    private final RdfCloudTripleStoreConfiguration conf;
    private final boolean allowed;
    private final boolean everyStarPattern;

    /**
     * @param statistics the counters; nothing is merged unless they are the store's
     * @param conf the query's configuration
     * @param allowed false when the query is evaluated with RDF4J's result-size or time tracking
     */
    public SubjectMergeOptimizer(final EvaluationStatistics statistics, final RdfCloudTripleStoreConfiguration conf,
            final boolean allowed) {
        this(statistics, conf, allowed, false);
    }

    /**
     * @param everyStarPattern merge every star pattern on the subject, whatever its length: the
     *        servers intersect the entity index's shards, seeking past what can't match, so a
     *        long list costs little more than a short one (ARCH.md 20.4.4, O23)
     */
    public SubjectMergeOptimizer(final EvaluationStatistics statistics, final RdfCloudTripleStoreConfiguration conf,
            final boolean allowed, final boolean everyStarPattern) {
        this.statistics = statistics;
        this.conf = conf;
        this.allowed = allowed;
        this.everyStarPattern = everyStarPattern;
    }

    @Override
    public void optimize(final TupleExpr tupleExpr, final Dataset dataset, final BindingSet bindings) {
        final String reason = disabledReason(dataset);
        if (reason != null) {
            StoreTrace.planningNote("merge", () -> "Skipped, " + reason);
            return;
        }
        final List<Join> tops = new ArrayList<>();
        tupleExpr.visit(new AbstractQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final Join node) {
                if (plain(node) && !(node.getParentNode() instanceof Join parent && plain(parent)
                        && parent.getLeftArg() == node && !node.isVariableScopeChange())) {
                    tops.add(node);
                }
                super.meet(node);
            }
        });
        for (final Join top : tops) {
            rewrite(top, conf.getJoinMergeRatio());
        }
        final long single = conf.getJoinMergeSingle();
        if (single > 0) {
            mergeAlone(tupleExpr, single);
        }
    }

    private String disabledReason(final Dataset dataset) {
        if (!allowed || conf == null) {
            return allowed ? "no store configuration" : "result tracking enabled";
        }
        if (dataset != null || conf.getJoinMergeRatio() <= 0) {
            return dataset != null ? "explicit dataset" : "merge ratio disabled";
        }
        if (conf.getLimit() != null || Boolean.TRUE.equals(conf.isPrefixRowsWithHash())) {
            return conf.getLimit() != null ? "query.limit set" : "hashed rows";
        }
        return statistics instanceof RdfCloudTripleStoreEvaluationStatistics<?> ? null : "no store counters";
    }

    /** Makes each long star pattern (O7a) or whole-predicate pattern (O7b) evaluated once per query run in slices. */
    private void mergeAlone(final TupleExpr tupleExpr, final long single) {
        final List<StatementPattern> aloneStar = new ArrayList<>();
        final List<StatementPattern> alonePred = new ArrayList<>();
        tupleExpr.visit(new AbstractQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final StatementPattern node) {
                // A pattern with a scope of its own (a UNION's arm, a group) passes it on to the sliced node.
                if (isStarShape(node) && evaluatedOnce(node, single) && statistics.getCardinality(node) >= single) {
                    aloneStar.add(node);
                } else if (isWholePredicateShape(node) && evaluatedOnce(node, single)
                        && statistics.getCardinality(node) >= single
                        // A whole-predicate scan would hide the filter from the fallback step too.
                        && !(conf.isPrefixRanges() && ObjectPrefixSource.prefixFor(node) != null)
                        && TripleTermRangeSource.prefixFor(node) == null) {
                    alonePred.add(node);
                }
            }
        });
        for (final StatementPattern sp : aloneStar) {
            StoreTrace.planningNote("merge", () -> "Slice single star at threshold " + single + " for " + PlannerTrace.pattern(sp));
            final QueryModelNode parent = sp.getParentNode();
            final SubjectMergeJoin merge = new SubjectMergeJoin(sp.getSubjectVar().getName(), List.of(sp));
            merge.setVariableScopeChange(sp.isVariableScopeChange());
            parent.replaceChildNode(sp, merge);
        }
        for (final StatementPattern sp : alonePred) {
            StoreTrace.planningNote("merge", () -> "Slice predicate at threshold " + single + " for " + PlannerTrace.pattern(sp));
            final QueryModelNode parent = sp.getParentNode();
            final PredicateSlicePattern sliced = new PredicateSlicePattern(sp);
            sliced.setVariableScopeChange(sp.isVariableScopeChange());
            parent.replaceChildNode(sp, sliced);
        }
    }

    /**
     * Whether the pattern is evaluated once per evaluation of the query: only unary operators,
     * unions and the left sides of joins, OPTIONALs and MINUS lead from it to the root, and no
     * {@code LIMIT} shorter than {@code single} is among them.
     */
    private static boolean evaluatedOnce(final StatementPattern sp, final long single) {
        QueryModelNode child = sp;
        QueryModelNode parent = sp.getParentNode();
        while (parent != null && !(parent instanceof QueryRoot)) {
            final Class<?> type = parent.getClass();
            if (parent instanceof Slice slice && slice.hasLimit() && Math.max(0, slice.getOffset()) + slice.getLimit() < single) {
                return false;
            }
            final boolean once = type == Filter.class || type == Extension.class || type == Projection.class
                    || type == MultiProjection.class || type == Distinct.class || type == Reduced.class
                    || type == Slice.class || type == Order.class || type == Group.class || type == Union.class
                    || type == Join.class && ((Join) parent).getLeftArg() == child && !((Join) parent).isMergeJoin()
                    || type == LeftJoin.class && ((LeftJoin) parent).getLeftArg() == child
                    || type == Difference.class && ((Difference) parent).getLeftArg() == child;
            if (!once) {
                return false;
            }
            child = parent;
            parent = parent.getParentNode();
        }
        return true;
    }

    /** Maximum branches of an inferred subproperty/subclass expansion distributed into star merges. */
    private static final int MAX_INFERRED_BRANCHES = 16;
    /** ValueRangePattern build-side bounds for O67 entity-star hash join (distributed stores only). */
    private static final double VALUE_RANGE_HASH_MIN = 50_000.0;
    private static final double VALUE_RANGE_HASH_MAX = 2_000_000.0;
    private static final double VALUE_RANGE_HASH_MIN_RATIO = 15.0;

    private record InferredStar(List<TupleExpr> nodes, String subject, String typeVar, List<StatementPattern> branches) {
    }

    private void rewrite(final Join top, final double ratio) {
        final List<TupleExpr> args = chain(top);
        final InferredStar flatInferred = findFlatInferredStar(args);
        final InferredStar driverInferred = flatInferred != null ? flatInferred : inferredStar(args.get(0));
        final String subject;
        if (args.get(0) instanceof StatementPattern driver && isStarPattern(driver)) {
            subject = driver.getSubjectVar().getName();
        } else if (driverInferred != null) {
            subject = driverInferred.subject();
        } else {
            if (everyStarPattern && ratio >= VALUE_RANGE_HASH_MIN_RATIO
                    && maybeRewriteValueRangeStar(top, args, ratio)) {
                return;
            }
            StoreTrace.planningNote("merge", () -> "Skipped, driver is not a constant predicate/object star");
            return;
        }
        final Map<StatementPattern, Double> lengths = new IdentityHashMap<>();
        double shortest = Double.MAX_VALUE;
        InferredStar inferred = flatInferred != null && flatInferred.subject().equals(subject) ? flatInferred : null;
        int inferredCount = inferred != null ? 1 : 0;
        for (final TupleExpr arg : args) {
            if (inferred != null && inferred.nodes().contains(arg)) {
                continue;
            }
            if (arg instanceof StatementPattern sp && isStarPattern(sp) && sp.getSubjectVar().getName().equals(subject)) {
                final double length = statistics.getCardinality(sp);
                lengths.put(sp, length);
                shortest = Math.min(shortest, length);
            } else {
                final InferredStar cand = arg == args.get(0) ? inferredStar(arg) : inferredStar(arg);
                if (cand != null && cand.subject().equals(subject)) {
                    inferred = cand;
                    inferredCount++;
                }
            }
        }
        if (inferredCount == 1 && !lengths.isEmpty() && !typeVarUsedElsewhere(inferred, args)) {
            rewriteInferred(top, args, subject, inferred, lengths, ratio);
            return;
        }
        if (lengths.size() < 2) {
            return;
        }
        final double limit = everyStarPattern ? Double.POSITIVE_INFINITY : ratio * Math.max(1, shortest);
        final List<StatementPattern> merged = new ArrayList<>();
        final List<TupleExpr> rest = new ArrayList<>();
        for (final TupleExpr arg : args) {
            final Double length = arg instanceof StatementPattern sp ? lengths.get(sp) : null;
            if (length != null && length <= limit) {
                merged.add((StatementPattern) arg);
            } else {
                rest.add(arg);
            }
        }
        if (StoreTrace.isActive()) {
            PlannerTrace.merge(args, lengths, shortest, ratio, limit, everyStarPattern, merged.size());
        }
        if (merged.size() < 2) {
            return;
        }
        merged.sort(Comparator.comparingDouble(lengths::get));
        AbstractQueryModelNode tree = new SubjectMergeJoin(subject, merged);
        // O67b: when a large entity-index star (50K..2M) drives a sequential ValueRangePattern on
        // the same subject whose po scan is cheaper than O(star) random spo lookups, stream the
        // ValueRangePattern on the probe (left) side against the star hash map on the build (right) side.
        TupleExpr hashedVr = null;
        if (everyStarPattern && ratio >= VALUE_RANGE_HASH_MIN_RATIO && !hasEnclosingLimit(top)
                && shortest >= VALUE_RANGE_HASH_MIN && shortest <= VALUE_RANGE_HASH_MAX) {
            for (final TupleExpr arg : rest) {
                final ValueRangePattern vr = unwrapValueRange(arg);
                if (vr != null && vr.getScope() == StatementPattern.Scope.DEFAULT_CONTEXTS
                        && vr.getContextVar() == null && !vr.getSubjectVar().hasValue()
                        && vr.getSubjectVar().getName().equals(subject)
                        && vr.getPredicateVar().hasValue() && !vr.getObjectVar().hasValue()) {
                    final double vrCard = statistics.getCardinality(vr);
                    if (Double.isFinite(vrCard) && vrCard > shortest && vrCard <= ratio * shortest) {
                        hashedVr = arg;
                        final long vrEst = Math.round(vrCard);
                        final long starEst = Math.round(shortest);
                        StoreTrace.planningNote("merge", () -> "Hash-join ValueRangePattern (~" + vrEst
                                + " rows) probing " + merged.size() + " entity-index star patterns (~"
                                + starEst + " rows) on ?" + subject + " (O67b)");
                        tree = new BushyHashJoin(arg, (TupleExpr) tree, subject);
                        break;
                    }
                }
            }
        }
        for (final TupleExpr arg : rest) {
            if (arg == hashedVr) {
                continue;
            }
            tree = new Join((TupleExpr) tree, arg);
        }
        // A group with a scope of its own is evaluated once and joined with the rows around it:
        // the new top keeps that, or the merge would run again for every outer row.
        tree.setVariableScopeChange(top.isVariableScopeChange());
        top.replaceWith(tree);
    }

    /**
     * When a large {@link ValueRangePattern} (50K–2M rows) drives a left-deep join followed by
     * two or more constant-predicate/constant-object star patterns on the same subject on a
     * distributed store with server-side entity intersection ({@code everyStarPattern}), replaces
     * the star's {@code O(V)} random {@code spo} point lookups with a parallel
     * {@link BushyHashJoin}: {@code SubjectMergeJoin} (entity index) probes a hash map built from
     * the sequential {@code po} value-range scan (ARCH.md 20.3.31, O67).
     */
    private boolean maybeRewriteValueRangeStar(final Join top, final List<TupleExpr> args, final double ratio) {
        if (args.size() < 3 || hasEnclosingLimit(top)) {
            return false;
        }
        final TupleExpr first = args.get(0);
        final ValueRangePattern vr = unwrapValueRange(first);
        if (vr == null || vr.getScope() != StatementPattern.Scope.DEFAULT_CONTEXTS
                || vr.getContextVar() != null || vr.getSubjectVar().hasValue()
                || !vr.getPredicateVar().hasValue() || vr.getObjectVar().hasValue()) {
            return false;
        }
        final double vrCard = statistics.getCardinality(vr);
        if (!Double.isFinite(vrCard) || vrCard < VALUE_RANGE_HASH_MIN || vrCard > VALUE_RANGE_HASH_MAX) {
            return false;
        }
        final String subject = vr.getSubjectVar().getName();
        final Map<StatementPattern, Double> lengths = new IdentityHashMap<>();
        final List<StatementPattern> merged = new ArrayList<>();
        final List<TupleExpr> rest = new ArrayList<>();
        double shortestStar = Double.POSITIVE_INFINITY;
        for (int i = 1; i < args.size(); i++) {
            final TupleExpr arg = args.get(i);
            if (arg instanceof StatementPattern sp && isStarPattern(sp)
                    && sp.getSubjectVar().getName().equals(subject)) {
                final double len = statistics.getCardinality(sp);
                lengths.put(sp, len);
                shortestStar = Math.min(shortestStar, len);
                merged.add(sp);
            } else {
                rest.add(arg);
            }
        }
        if (merged.size() < 2 || shortestStar > ratio * vrCard) {
            return false;
        }
        merged.sort(Comparator.comparingDouble(lengths::get));
        StoreTrace.planningNote("merge", () -> "Hash-join " + merged.size()
                + " entity-index star patterns on ?" + subject + " against ValueRangePattern (~"
                + Math.round(vrCard) + " rows, O67)");
        final SubjectMergeJoin probe = new SubjectMergeJoin(subject, merged);
        AbstractQueryModelNode tree = new BushyHashJoin(probe, first, subject);
        for (final TupleExpr arg : rest) {
            tree = new Join((TupleExpr) tree, arg);
        }
        tree.setVariableScopeChange(top.isVariableScopeChange());
        top.replaceWith(tree);
        return true;
    }

    private static ValueRangePattern unwrapValueRange(final TupleExpr node) {
        TupleExpr cur = node;
        while (cur instanceof Filter f) {
            cur = f.getArg();
        }
        return cur instanceof ValueRangePattern vr ? vr : null;
    }

    private static boolean hasEnclosingLimit(final TupleExpr node) {
        QueryModelNode cur = node.getParentNode();
        while (cur != null && !(cur instanceof QueryRoot)) {
            if (cur instanceof Slice s && s.hasLimit()) {
                return true;
            }
            cur = cur.getParentNode();
        }
        return false;
    }

    /**
     * Distributes a join over a small inferred subproperty/subclass expansion ({@link InferJoin} of
     * {@link FixedStatementPattern} and a star-shaped pattern on {@code subject}) so each concrete
     * branch can merge with the star's constant patterns via {@link SubjectMergeJoin}.
     */
    private void rewriteInferred(final Join top, final List<TupleExpr> args, final String subject,
            final InferredStar inferred, final Map<StatementPattern, Double> plainLengths, final double ratio) {
        final List<StatementPattern> plainStars = new ArrayList<>();
        final List<TupleExpr> rest = new ArrayList<>();
        for (final TupleExpr arg : args) {
            if (inferred.nodes().contains(arg)) {
                continue;
            }
            if (arg instanceof StatementPattern sp && plainLengths.containsKey(sp)) {
                plainStars.add(sp);
            } else {
                rest.add(arg);
            }
        }
        final List<TupleExpr> branchTrees = new ArrayList<>(inferred.branches().size());
        boolean anyMerged = false;
        for (final StatementPattern branchSp : inferred.branches()) {
            final double branchLen = statistics.getCardinality(branchSp);
            double shortest = branchLen;
            for (final StatementPattern sp : plainStars) {
                shortest = Math.min(shortest, plainLengths.get(sp));
            }
            final double limit = everyStarPattern ? Double.POSITIVE_INFINITY : ratio * Math.max(1, shortest);
            final Map<StatementPattern, Double> branchLengths = new IdentityHashMap<>();
            final List<StatementPattern> merged = new ArrayList<>();
            final List<StatementPattern> unmerged = new ArrayList<>();
            if (branchLen <= limit) {
                merged.add(branchSp);
                branchLengths.put(branchSp, branchLen);
            } else {
                unmerged.add(branchSp);
            }
            for (final StatementPattern sp : plainStars) {
                final StatementPattern copy = sp.clone();
                final double len = plainLengths.get(sp);
                if (len <= limit) {
                    merged.add(copy);
                    branchLengths.put(copy, len);
                } else {
                    unmerged.add(copy);
                }
            }
            TupleExpr branchTree;
            if (merged.size() >= 2) {
                anyMerged = true;
                merged.sort(Comparator.comparingDouble(branchLengths::get));
                branchTree = new SubjectMergeJoin(subject, merged);
                for (final StatementPattern u : unmerged) {
                    branchTree = new Join(branchTree, u);
                }
            } else {
                final List<StatementPattern> all = new ArrayList<>(1 + plainStars.size());
                all.add(branchSp);
                for (final StatementPattern sp : plainStars) {
                    all.add(sp.clone());
                }
                branchTree = all.get(0);
                for (int i = 1; i < all.size(); i++) {
                    branchTree = new Join(branchTree, all.get(i));
                }
            }
            branchTrees.add(branchTree);
        }
        if (!anyMerged) {
            return;
        }
        StoreTrace.planningNote("merge", () -> "Distribute inferred star (" + inferred.branches().size()
                + " branches) on ?" + subject + " into SubjectMergeJoin");
        TupleExpr union = branchTrees.get(0);
        for (int i = 1; i < branchTrees.size(); i++) {
            union = new Union(union, branchTrees.get(i));
        }
        AbstractQueryModelNode tree = (AbstractQueryModelNode) union;
        for (final TupleExpr arg : rest) {
            tree = new Join((TupleExpr) tree, arg);
        }
        tree.setVariableScopeChange(top.isVariableScopeChange());
        top.replaceWith(tree);
    }

    private static boolean typeVarUsedElsewhere(final InferredStar inferred, final List<TupleExpr> args) {
        final VarNameCollector vars = new VarNameCollector();
        for (final TupleExpr arg : args) {
            if (!inferred.nodes().contains(arg)) {
                arg.visit(vars);
            }
        }
        return vars.getVarNames().contains(inferred.typeVar());
    }

    /** Recognizes a flattened {@code (FixedStatementPattern, DoNotExpandSP)} pair in a join chain. */
    private static InferredStar findFlatInferredStar(final List<TupleExpr> args) {
        InferredStar found = null;
        for (final TupleExpr a : args) {
            if (!(a instanceof FixedStatementPattern fsp) || TupleExprs.isVariableScopeChange(fsp)) {
                continue;
            }
            for (final TupleExpr b : args) {
                if (b == a || !(b instanceof StatementPattern sp) || sp instanceof FixedStatementPattern) {
                    continue;
                }
                final InferredStar star = matchInferredPair(List.of(fsp, sp), fsp, sp);
                if (star != null) {
                    if (found != null) {
                        return null; // more than one inferred expansion in the chain
                    }
                    found = star;
                }
            }
        }
        return found;
    }

    /** Recognizes {@code InferJoin(FixedStatementPattern, DoNotExpandSP)} from subPropertyOf/subClassOf expansion. */
    private static InferredStar inferredStar(final TupleExpr node) {
        if (!(node instanceof InferJoin join) || join.isVariableScopeChange()) {
            return null;
        }
        if (!(join.getLeftArg() instanceof FixedStatementPattern fsp) || !(join.getRightArg() instanceof StatementPattern sp)) {
            return null;
        }
        return matchInferredPair(List.of(join), fsp, sp);
    }

    private static InferredStar matchInferredPair(final List<TupleExpr> nodes, final FixedStatementPattern fsp,
            final StatementPattern sp) {
        if (TupleExprs.isVariableScopeChange(sp) || sp.getScope() != StatementPattern.Scope.DEFAULT_CONTEXTS
                || sp.getContextVar() != null) {
            return null;
        }
        if (fsp.statements == null || fsp.statements.isEmpty() || fsp.statements.size() > MAX_INFERRED_BRANCHES) {
            return null;
        }
        final Var s = sp.getSubjectVar();
        final Var p = sp.getPredicateVar();
        final Var o = sp.getObjectVar();
        final Var fspSubj = fsp.getSubjectVar();
        if (s == null || s.hasValue() || fspSubj == null || fspSubj.hasValue() || p == null || o == null) {
            return null;
        }
        final String typeVar = fspSubj.getName();
        final boolean subProp = !p.hasValue() && typeVar.equals(p.getName())
                && (o.getValue() instanceof IRI || o.getValue() instanceof Literal);
        final boolean subClass = p.getValue() instanceof IRI && !o.hasValue() && typeVar.equals(o.getName());
        if (!subProp && !subClass) {
            return null;
        }
        final List<StatementPattern> branches = new ArrayList<>(fsp.statements.size());
        int idx = 0;
        for (final Statement st : fsp.statements) {
            if (!(st.getSubject() instanceof IRI expanded)) {
                return null;
            }
            if (subProp) {
                branches.add(new StatementPattern(s.clone(), Var.of("inferred-p-" + idx++, expanded, true, true), o.clone()));
            } else {
                branches.add(new StatementPattern(s.clone(), p.clone(), Var.of("inferred-o-" + idx++, expanded, true, true)));
            }
        }
        return new InferredStar(nodes, s.getName(), typeVar, branches);
    }

    /** The arguments of a left-deep chain of plain joins, first to last. */
    private static List<TupleExpr> chain(final Join top) {
        final List<TupleExpr> args = new ArrayList<>();
        TupleExpr node = top;
        while (node instanceof Join join && plain(join) && (join == top || !join.isVariableScopeChange())) {
            args.add(0, join.getRightArg());
            node = join.getLeftArg();
        }
        args.add(0, node);
        return args;
    }

    /** RDF4J's own join, evaluated as a nested loop. */
    private static boolean plain(final Join join) {
        return join.getClass() == Join.class && !join.isMergeJoin();
    }

    /**
     * {@code ?x p o} in the default scope: a plain pattern (not one inference or an index built),
     * a variable subject, a constant IRI predicate and a constant IRI or literal object.
     */
    static boolean isStarPattern(final StatementPattern sp) {
        return isStarShape(sp) && !TupleExprs.isVariableScopeChange(sp);
    }

    /** {@code ?s <p> ?o} in the default scope with distinct variable subject and object (O7b). */
    private static boolean isWholePredicateShape(final StatementPattern sp) {
        if (sp.getClass() != StatementPattern.class || sp.getScope() != StatementPattern.Scope.DEFAULT_CONTEXTS
                || sp.getContextVar() != null) {
            return false;
        }
        final Var s = sp.getSubjectVar();
        final Var p = sp.getPredicateVar();
        final Var o = sp.getObjectVar();
        return s != null && !s.hasValue() && p != null && p.getValue() instanceof IRI
                && o != null && !o.hasValue() && !s.getName().equals(o.getName());
    }

    /** A star pattern, maybe with a scope of its own. */
    private static boolean isStarShape(final StatementPattern sp) {
        if (sp.getClass() != StatementPattern.class || sp.getScope() != StatementPattern.Scope.DEFAULT_CONTEXTS
                || sp.getContextVar() != null) {
            return false;
        }
        final Var s = sp.getSubjectVar();
        final Var p = sp.getPredicateVar();
        final Var o = sp.getObjectVar();
        return s != null && !s.hasValue() && p != null && p.getValue() instanceof IRI && o != null
                && (o.getValue() instanceof IRI || o.getValue() instanceof Literal);
    }
}
