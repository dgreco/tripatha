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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.Dataset;
import org.eclipse.rdf4j.query.algebra.Distinct;
import org.eclipse.rdf4j.query.algebra.Extension;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.Group;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.LeftJoin;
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
import org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor;
import org.tripatha.rdftriplestore.evaluation.index.IndexedStatementPattern;
import org.tripatha.rdftriplestore.utils.FixedStatementPattern;

/**
 * Multi-seed connected join order refinement (ARCH.md 20.3.16, O48c).
 *
 * <p>RDF4J's {@code QueryJoinOptimizer} is 1-step greedy: it always picks the single pattern with
 * the smallest standalone cardinality as the join seed, even when that pattern's only neighbor is a
 * huge hub predicate (for example {@code ?productType a bsbm:ProductType} with 585 rows joined to
 * {@code ?product a ?productType} with 1,000,000 triples, which expands to 114,000 rows before a
 * selective filter {@code ?producer bsbm:country <JP>} of 1,529 rows runs).
 *
 * <p>For each maximal connected conjunctive join of 3 to 12 plain {@link StatementPattern}s with no
 * outer bindings, this optimizer simulates connected greedy left-deep sequences from every selective
 * anchor pattern ({@code card <= 10 * minCard}) under a lookup-aware cost model. It replaces
 * {@code QueryJoinOptimizer}'s order only when an alternate seed is strictly cheaper by at least 30%.
 */
final class JoinSeedOptimizer implements QueryOptimizer {
    private static final int MIN_PATTERNS = 3;
    private static final int MAX_PATTERNS = 12;
    /** Only consider alternate seeds within this factor of the smallest pattern's cardinality (O49a). */
    private static final double MAX_SEED_RATIO = 25.0;
    /** Relative cost of one batched store lookup vs one sequential scan row. */
    private static final double LOOKUP_COST = 8.0;
    /** Rewrite only when an alternate seed beats the current order by at least 30%. */
    private static final double IMPROVEMENT_THRESHOLD = 0.7;

    private final EvaluationStatistics statistics;

    JoinSeedOptimizer(final EvaluationStatistics statistics) {
        this.statistics = statistics;
    }

    @Override
    public void optimize(final TupleExpr tupleExpr, final Dataset dataset, final BindingSet bindings) {
        if (bindings != null && bindings.size() > 0) {
            return;
        }
        final List<Join> roots = new ArrayList<>();
        tupleExpr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final Join node) {
                if (!(node.getParentNode() instanceof Join) && hasNoOuterBindings(node)) {
                    roots.add(node);
                }
                super.meet(node);
            }
        });
        for (final Join root : roots) {
            if (root.getParentNode() == null) {
                continue;
            }
            maybeReorder(root);
        }
    }

    /** Only rewrite join blocks that do not receive correlated bindings from an enclosing operator. */
    private static boolean hasNoOuterBindings(final Join join) {
        QueryModelNode cur = join;
        while (cur.getParentNode() != null) {
            final QueryModelNode parent = cur.getParentNode();
            if (parent instanceof QueryRoot) {
                return true;
            }
            if (parent instanceof Projection || parent instanceof Group || parent instanceof Filter
                    || parent instanceof Extension || parent instanceof Distinct || parent instanceof Reduced
                    || parent instanceof Order || parent instanceof Slice || parent instanceof Union) {
                cur = parent;
            } else if (parent instanceof LeftJoin lj && lj.getLeftArg() == cur) {
                cur = parent;
            } else {
                return false;
            }
        }
        return true;
    }

    private void maybeReorder(final Join root) {
        final List<StatementPattern> patterns = new ArrayList<>();
        if (!collectPatterns(root, patterns)) {
            return;
        }
        final int n = patterns.size();
        if (n < MIN_PATTERNS || n > MAX_PATTERNS) {
            return;
        }

        final List<Pat> pats = new ArrayList<>(n);
        double minCard = Double.POSITIVE_INFINITY;
        for (final StatementPattern sp : patterns) {
            final double card = Math.max(1.0, statistics.getCardinality(sp));
            if (!Double.isFinite(card) || card >= Double.MAX_VALUE / 4) {
                return;
            }
            minCard = Math.min(minCard, card);
            pats.add(new Pat(sp, card, varsOf(sp), varName(sp.getSubjectVar())));
        }

        final double currentCost = evaluateOrder(pats);
        if (!Double.isFinite(currentCost)) {
            return;
        }

        List<Pat> bestOrder = null;
        double bestCost = currentCost * IMPROVEMENT_THRESHOLD;
        final double seedCutoff = minCard * MAX_SEED_RATIO;

        for (int i = 1; i < n; i++) {
            final Pat candidate = pats.get(i);
            // Only re-seed from selective 1-variable anchors (constant object/subject); promoting a
            // larger 2-variable predicate scan (e.g. WatDiv F4 ?v0 foaf:homepage ?v1) ahead of a
            // selective 1-variable anchor balloons entity-prefetch lookups (ARCH.md 20.3.20, O52e).
            if (candidate.card > seedCutoff || candidate.vars.size() != 1) {
                continue;
            }
            final Result res = simulateFromSeed(pats, i);
            if (res != null && res.cost < bestCost) {
                bestCost = res.cost;
                bestOrder = res.order;
            }
        }

        if (bestOrder == null) {
            return;
        }

        TupleExpr rebuilt = bestOrder.get(0).sp;
        rebuilt.setParentNode(null);
        for (int i = 1; i < bestOrder.size(); i++) {
            final StatementPattern next = bestOrder.get(i).sp;
            next.setParentNode(null);
            rebuilt = new Join(rebuilt, next);
        }
        root.replaceWith(rebuilt);
    }

    private static boolean collectPatterns(final TupleExpr node, final List<StatementPattern> out) {
        if (node instanceof Join j) {
            return collectPatterns(j.getLeftArg(), out) && collectPatterns(j.getRightArg(), out);
        }
        if (node instanceof StatementPattern sp) {
            if (sp.isVariableScopeChange()
                    || sp instanceof FixedStatementPattern
                    || sp instanceof IndexedStatementPattern
                    || TripleTermRangeSource.prefixFor(sp) != null) {
                return false;
            }
            out.add(sp);
            return true;
        }
        return false;
    }

    private static Set<String> varsOf(final StatementPattern sp) {
        final Set<String> vars = new HashSet<>(4);
        addVar(sp.getSubjectVar(), vars);
        addVar(sp.getPredicateVar(), vars);
        addVar(sp.getObjectVar(), vars);
        addVar(sp.getContextVar(), vars);
        return vars;
    }

    private static void addVar(final Var v, final Set<String> out) {
        if (v != null && !v.hasValue()) {
            out.add(v.getName());
        }
    }

    private static String varName(final Var v) {
        return v != null && !v.hasValue() ? v.getName() : null;
    }

    /** Evaluates the current left-deep sequence; returns +Inf if any step is a Cartesian product. */
    private static double evaluateOrder(final List<Pat> order) {
        final Pat first = order.get(0);
        final Set<String> bound = new HashSet<>(first.vars);
        final Map<String, Double> varDom = new HashMap<>();
        for (final String v : first.vars) {
            varDom.put(v, first.card);
        }
        double rows = first.card;
        double cost = rows;
        for (int i = 1; i < order.size(); i++) {
            final Pat p = order.get(i);
            final Step step = estimateStep(p, bound, varDom, rows);
            if (step == null) {
                return Double.POSITIVE_INFINITY;
            }
            for (final String v : p.vars) {
                if (!bound.contains(v)) {
                    varDom.put(v, p.card);
                }
            }
            bound.addAll(p.vars);
            cost += step.cost;
            rows = step.nextRows;
        }
        return cost;
    }

    private static Result simulateFromSeed(final List<Pat> pats, final int seedIdx) {
        final int n = pats.size();
        final boolean[] used = new boolean[n];
        final List<Pat> order = new ArrayList<>(n);
        final Pat first = pats.get(seedIdx);
        used[seedIdx] = true;
        order.add(first);

        final Set<String> bound = new HashSet<>(first.vars);
        final Map<String, Double> varDom = new HashMap<>();
        for (final String v : first.vars) {
            varDom.put(v, first.card);
        }
        double rows = first.card;
        double cost = rows;

        while (order.size() < n) {
            int bestIdx = -1;
            Step bestStep = null;
            for (int i = 0; i < n; i++) {
                if (used[i]) {
                    continue;
                }
                final Step step = estimateStep(pats.get(i), bound, varDom, rows);
                if (step != null && (bestStep == null || step.betterThan(bestStep))) {
                    bestIdx = i;
                    bestStep = step;
                }
            }
            if (bestIdx < 0) {
                return null; // disconnected BGP
            }
            used[bestIdx] = true;
            final Pat picked = pats.get(bestIdx);
            order.add(picked);
            for (final String v : picked.vars) {
                if (!bound.contains(v)) {
                    varDom.put(v, picked.card);
                }
            }
            bound.addAll(picked.vars);
            cost += bestStep.cost;
            rows = bestStep.nextRows;
        }
        return new Result(order, cost);
    }

    private static Step estimateStep(final Pat p, final Set<String> bound, final Map<String, Double> varDom,
            final double rows) {
        int boundCount = 0;
        int unboundCount = 0;
        double maxBoundDom = 0.0;
        for (final String v : p.vars) {
            if (bound.contains(v)) {
                boundCount++;
                maxBoundDom = Math.max(maxBoundDom, varDom.getOrDefault(v, p.card));
            } else {
                unboundCount++;
            }
        }
        if (boundCount == 0) {
            return null;
        }
        if (unboundCount == 0) {
            // Check / semi-join filter: all variables already bound. Floor selectivity at 0.05 so
            // schema checks (e.g. ?pt a bsbm:ProductType against 1M rdf:type) do not pretend to
            // eliminate 99.9% of rows (O49).
            final double denom = Math.max(Math.max(maxBoundDom, p.card), 1.0);
            final double selectivity = Math.max(0.05, Math.min(1.0, p.card / denom));
            final double nextRows = Math.max(1.0, rows * selectivity);
            final double stepCost = rows * LOOKUP_COST + nextRows;
            return new Step(0, nextRows, p.card, stepCost);
        }
        final boolean subjBound = p.subjVar != null && bound.contains(p.subjVar);
        final double nextRows;
        if (subjBound) {
            // Forward attribute lookup from a bound subject: small fan-out.
            final double domS = varDom.getOrDefault(p.subjVar, p.card);
            final double fanout = p.card > domS ? Math.min(4.0, Math.max(1.0, p.card / Math.max(domS, 1.0))) : 1.0;
            nextRows = rows * fanout;
        } else {
            // Reverse (object-bound) lookup: skewed fan-out scales super-linearly with edge cardinality (O49).
            nextRows = Math.min(p.card, Math.max(rows, Math.pow(rows, 0.4) * Math.pow(p.card, 0.6)));
        }
        final double stepCost = rows * LOOKUP_COST + nextRows;
        return new Step(1, nextRows, p.card, stepCost);
    }

    private record Pat(StatementPattern sp, double card, Set<String> vars, String subjVar) {
    }

    private record Result(List<Pat> order, double cost) {
    }

    private record Step(int priority, double nextRows, double card, double cost) {
        boolean betterThan(final Step other) {
            if (priority != other.priority) {
                return priority < other.priority;
            }
            final int cmp = Double.compare(nextRows, other.nextRows);
            return cmp != 0 ? cmp < 0 : Double.compare(card, other.card) < 0;
        }
    }
}
