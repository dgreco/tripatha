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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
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
 * Parallel bushy hash-join optimizer for multi-star bridge queries (ARCH.md 20.3.24, O58).
 *
 * <p>When a connected conjunctive join of {@value #MIN_PATTERNS} to {@value #MAX_PATTERNS} plain
 * {@link StatementPattern}s (with no outer bindings and no {@code LIMIT}) has a cut variable
 * {@code v} separating at least two multi-pattern branches ({@code >= 3} patterns each) whose
 * internal anchors are each at least {@value #MIN_BRIDGE_RATIO}× smaller than the bridge edge
 * touching {@code v}, any left-deep plan must traverse at least one branch backwards through a
 * high-fanout hub edge (for example WatDiv {@code C2}, where {@code ?v3} separates the
 * {@code Retailer → Offer → Product} star from the {@code User → Purchase → Product} star).
 *
 * <p>This optimizer decomposes the two selective branches into a {@link BushyHashJoin} on
 * {@code v} (each ordered left-deep from its own selective anchor so both run concurrently and
 * benefit from {@code EntityPrefetchStep} / {@code CountedPattern} / {@code AdaptivePredicateCache}),
 * and attaches any remaining components above the hash join as normal left-deep lookups on
 * {@code v}.
 */
final class BushyHashJoinOptimizer implements QueryOptimizer {
    private static final int MIN_PATTERNS = 6;
    private static final int MAX_PATTERNS = 16;
    private static final int MIN_BRANCH_PATTERNS = 3;
    /** Bridge edge touching cut variable must be at least this many times larger than branch anchor. */
    private static final double MIN_BRIDGE_RATIO = 15.0;

    private final EvaluationStatistics statistics;

    BushyHashJoinOptimizer(final EvaluationStatistics statistics) {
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
                if (!(node.getParentNode() instanceof Join) && eligibleRoot(node)) {
                    roots.add(node);
                }
                super.meet(node);
            }
        });
        for (final Join root : roots) {
            if (root.getParentNode() != null) {
                maybeRewrite(root);
            }
        }
    }

    /** Only rewrite join blocks without correlated outer bindings or an enclosing LIMIT. */
    private static boolean eligibleRoot(final Join join) {
        QueryModelNode cur = join;
        while (cur.getParentNode() != null) {
            final QueryModelNode parent = cur.getParentNode();
            if (parent instanceof QueryRoot) {
                return true;
            }
            if (parent instanceof Slice slice && slice.hasLimit()) {
                return false;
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

    private void maybeRewrite(final Join root) {
        final List<StatementPattern> raw = new ArrayList<>();
        if (!collectPatterns(root, raw)) {
            return;
        }
        final int n = raw.size();
        if (n < MIN_PATTERNS || n > MAX_PATTERNS) {
            return;
        }

        final List<Pat> pats = new ArrayList<>(n);
        final Map<String, List<Integer>> varToPats = new LinkedHashMap<>();
        for (int i = 0; i < n; i++) {
            final StatementPattern sp = raw.get(i);
            final double card = Math.max(1.0, statistics.getCardinality(sp));
            if (!Double.isFinite(card) || card >= Double.MAX_VALUE / 4) {
                return;
            }
            final Set<String> vars = varsOf(sp);
            pats.add(new Pat(i, sp, card, vars, varName(sp.getSubjectVar())));
            for (final String v : vars) {
                varToPats.computeIfAbsent(v, k -> new ArrayList<>()).add(i);
            }
        }

        Split best = null;
        for (final Map.Entry<String, List<Integer>> e : varToPats.entrySet()) {
            final String cutVar = e.getKey();
            if (e.getValue().size() < 2) {
                continue;
            }
            final List<List<Pat>> components = componentsWithout(pats, cutVar);
            if (components.size() < 2) {
                continue;
            }
            final List<BranchInfo> qualifying = new ArrayList<>();
            for (final List<Pat> comp : components) {
                if (comp.size() < MIN_BRANCH_PATTERNS) {
                    continue;
                }
                double bridgeCard = Double.POSITIVE_INFINITY;
                double anchorCard = Double.POSITIVE_INFINITY;
                Pat anchorPat = null;
                final Set<String> bridgeVars = new HashSet<>();
                for (final Pat p : comp) {
                    if (p.vars.contains(cutVar)) {
                        bridgeCard = Math.min(bridgeCard, p.card);
                        bridgeVars.addAll(p.vars);
                    } else if (p.card < anchorCard) {
                        anchorCard = p.card;
                        anchorPat = p;
                    }
                }
                // Require the selective anchor to be at least 2 hops away from cutVar (disjoint
                // from bridge pattern variables): 1-hop stars (e.g. C1's ?v0 caption -> ?v0 hasReview ?v4)
                // already filter before crossing the bridge and are faster left-deep.
                if (anchorPat != null && Double.isFinite(bridgeCard)
                        && bridgeCard >= MIN_BRIDGE_RATIO * anchorCard
                        && java.util.Collections.disjoint(anchorPat.vars, bridgeVars)) {
                    qualifying.add(new BranchInfo(comp, anchorCard, bridgeCard, bridgeCard / anchorCard));
                }
            }
            if (qualifying.size() < 2) {
                continue;
            }
            // Pick the two strongest branches (highest bridge/anchor ratio; tie-break by smaller anchor).
            qualifying.sort(Comparator.comparingDouble(BranchInfo::ratio).reversed()
                    .thenComparingDouble(BranchInfo::anchorCard));
            final BranchInfo b1 = qualifying.get(0);
            final BranchInfo b2 = qualifying.get(1);
            final double score = Math.min(b1.ratio, b2.ratio);
            if (best == null || score > best.score) {
                final List<Pat> rest = new ArrayList<>();
                for (final List<Pat> comp : components) {
                    if (comp != b1.patterns && comp != b2.patterns) {
                        rest.addAll(comp);
                    }
                }
                // Smaller-anchor branch on the left (probe) or right (build)? Put the branch with
                // smaller estimated output (or smaller anchor * size) on the right (build side).
                final BranchInfo leftB = b1.anchorCard <= b2.anchorCard ? b1 : b2;
                final BranchInfo rightB = leftB == b1 ? b2 : b1;
                best = new Split(cutVar, leftB.patterns, rightB.patterns, rest, score);
            }
        }

        if (best == null) {
            return;
        }

        final TupleExpr leftTree = buildLeftDeep(orderConnected(best.left, null));
        final TupleExpr rightTree = buildLeftDeep(orderConnected(best.right, null));
        if (leftTree == null || rightTree == null) {
            return;
        }
        TupleExpr result = new BushyHashJoin(leftTree, rightTree, best.cutVar);
        if (!best.rest.isEmpty()) {
            final Set<String> bound = new HashSet<>();
            bound.add(best.cutVar);
            for (final Pat p : best.left) {
                bound.addAll(p.vars);
            }
            for (final Pat p : best.right) {
                bound.addAll(p.vars);
            }
            final List<Pat> restOrder = orderConnected(best.rest, bound);
            if (restOrder == null) {
                return;
            }
            for (final Pat p : restOrder) {
                p.sp.setParentNode(null);
                result = new Join(result, p.sp);
            }
        }
        root.replaceWith(result);
    }

    /** Partitions {@code pats} into connected components when edges through {@code cutVar} are removed. */
    private static List<List<Pat>> componentsWithout(final List<Pat> pats, final String cutVar) {
        final int n = pats.size();
        final Map<String, List<Integer>> adjVar = new HashMap<>();
        for (int i = 0; i < n; i++) {
            for (final String v : pats.get(i).vars) {
                if (!v.equals(cutVar)) {
                    adjVar.computeIfAbsent(v, k -> new ArrayList<>()).add(i);
                }
            }
        }
        final boolean[] visited = new boolean[n];
        final List<List<Pat>> components = new ArrayList<>();
        final Deque<Integer> queue = new ArrayDeque<>();
        for (int i = 0; i < n; i++) {
            if (visited[i]) {
                continue;
            }
            final List<Pat> comp = new ArrayList<>();
            visited[i] = true;
            queue.add(i);
            while (!queue.isEmpty()) {
                final int cur = queue.poll();
                final Pat p = pats.get(cur);
                comp.add(p);
                for (final String v : p.vars) {
                    if (v.equals(cutVar)) {
                        continue;
                    }
                    final List<Integer> neighbors = adjVar.get(v);
                    if (neighbors != null) {
                        for (final int nb : neighbors) {
                            if (!visited[nb]) {
                                visited[nb] = true;
                                queue.add(nb);
                            }
                        }
                    }
                }
            }
            components.add(comp);
        }
        return components;
    }

    /**
     * Connected greedy left-deep ordering of {@code pats}. When {@code initialBound} is {@code null},
     * starts from the smallest-cardinality pattern; otherwise starts with {@code initialBound} already bound.
     */
    private static List<Pat> orderConnected(final List<Pat> pats, final Set<String> initialBound) {
        final int m = pats.size();
        final boolean[] used = new boolean[m];
        final List<Pat> order = new ArrayList<>(m);
        final Set<String> bound = new LinkedHashSet<>();

        if (initialBound == null) {
            int seedIdx = 0;
            for (int i = 1; i < m; i++) {
                if (pats.get(i).card < pats.get(seedIdx).card) {
                    seedIdx = i;
                }
            }
            used[seedIdx] = true;
            final Pat seed = pats.get(seedIdx);
            order.add(seed);
            bound.addAll(seed.vars);
        } else {
            bound.addAll(initialBound);
        }

        while (order.size() < m) {
            int bestIdx = -1;
            int bestPriority = Integer.MAX_VALUE;
            double bestCard = Double.POSITIVE_INFINITY;
            for (int i = 0; i < m; i++) {
                if (used[i]) {
                    continue;
                }
                final Pat p = pats.get(i);
                int bCount = 0;
                int uCount = 0;
                for (final String v : p.vars) {
                    if (bound.contains(v)) {
                        bCount++;
                    } else {
                        uCount++;
                    }
                }
                if (bCount == 0) {
                    continue;
                }
                // Priority 0: all vars bound (filter); 1: subject-bound forward lookup; 2: reverse lookup.
                final int prio = uCount == 0 ? 0 : (p.subjVar != null && bound.contains(p.subjVar) ? 1 : 2);
                if (prio < bestPriority || (prio == bestPriority && p.card < bestCard)) {
                    bestIdx = i;
                    bestPriority = prio;
                    bestCard = p.card;
                }
            }
            if (bestIdx < 0) {
                return null;
            }
            used[bestIdx] = true;
            final Pat picked = pats.get(bestIdx);
            order.add(picked);
            bound.addAll(picked.vars);
        }
        return order;
    }

    /**
     * Orders all {@link StatementPattern}s in a plain conjunctive {@code leftArg} connected from
     * {@code joinVar} (used by {@link RyaEvaluationStrategy} to build the {@code O58b} reverse-probe
     * plan from the build side's distinct join keys), or returns {@code null} if not plain/connected.
     */
    static List<StatementPattern> orderPatternsFromBound(final TupleExpr expr, final String joinVar) {
        final List<StatementPattern> raw = new ArrayList<>();
        if (!collectPatterns(expr, raw) || raw.isEmpty()) {
            return null;
        }
        final List<Pat> pats = new ArrayList<>(raw.size());
        for (int i = 0; i < raw.size(); i++) {
            final StatementPattern sp = raw.get(i);
            final double card = sp.isCardinalitySet() && Double.isFinite(sp.getCardinality())
                    ? Math.max(1.0, sp.getCardinality()) : 1_000_000.0;
            pats.add(new Pat(i, sp, card, varsOf(sp), varName(sp.getSubjectVar())));
        }
        final List<Pat> ordered = orderConnected(pats, Set.of(joinVar));
        if (ordered == null) {
            return null;
        }
        final List<StatementPattern> out = new ArrayList<>(ordered.size());
        for (final Pat p : ordered) {
            out.add(p.sp);
        }
        return out;
    }

    private static TupleExpr buildLeftDeep(final List<Pat> order) {
        if (order == null || order.isEmpty()) {
            return null;
        }
        TupleExpr cur = order.get(0).sp;
        cur.setParentNode(null);
        for (int i = 1; i < order.size(); i++) {
            final StatementPattern next = order.get(i).sp;
            next.setParentNode(null);
            cur = new Join(cur, next);
        }
        return cur;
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

    private record Pat(int idx, StatementPattern sp, double card, Set<String> vars, String subjVar) {
    }

    private record BranchInfo(List<Pat> patterns, double anchorCard, double bridgeCard, double ratio) {
    }

    private record Split(String cutVar, List<Pat> left, List<Pat> right, List<Pat> rest, double score) {
    }
}
