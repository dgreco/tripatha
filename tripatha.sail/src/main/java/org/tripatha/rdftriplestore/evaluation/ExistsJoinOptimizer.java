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

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.Dataset;
import org.eclipse.rdf4j.query.algebra.BindingSetAssignment;
import org.eclipse.rdf4j.query.algebra.Exists;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.LeftJoin;
import org.eclipse.rdf4j.query.algebra.QueryRoot;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryOptimizer;
import org.eclipse.rdf4j.query.algebra.evaluation.TripleSource;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.algebra.evaluation.optimizer.QueryJoinOptimizer;
import org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor;

/**
 * Re-runs {@link QueryJoinOptimizer} on {@code EXISTS} / {@code NOT EXISTS} subqueries with the
 * enclosing {@link Filter}'s assured bindings visible as bound variables.
 *
 * <p>RDF4J's {@code QueryJoinOptimizer} propagates bound variables into {@link LeftJoin} and
 * {@code Lateral} right-hand sides, but not into {@link Filter} conditions. As a result, a
 * correlated {@code FILTER [NOT] EXISTS} join starts from whichever pattern has the lowest
 * unanchored cardinality rather than the pattern anchored by the outer row's bound variables —
 * scanning tens of thousands of rows per outer row instead of a handful of lookups.
 */
public final class ExistsJoinOptimizer implements QueryOptimizer {
    private final EvaluationStatistics statistics;
    private final boolean trackResultSize;
    private final TripleSource tripleSource;

    public ExistsJoinOptimizer(final EvaluationStatistics statistics, final boolean trackResultSize,
            final TripleSource tripleSource) {
        this.statistics = statistics;
        this.trackResultSize = trackResultSize;
        this.tripleSource = tripleSource;
    }

    @Override
    public void optimize(final TupleExpr tupleExpr, final Dataset dataset, final BindingSet bindings) {
        final QueryJoinOptimizer joinOptimizer = tripleSource == null
                ? new QueryJoinOptimizer(statistics, trackResultSize)
                : new QueryJoinOptimizer(statistics, trackResultSize, tripleSource);
        final Set<String> initial = bindings == null ? Set.of() : bindings.getBindingNames();
        visit(tupleExpr, initial, joinOptimizer, dataset, bindings);
    }

    private void visit(final TupleExpr root, final Set<String> inheritedBound, final QueryJoinOptimizer joinOptimizer,
            final Dataset dataset, final BindingSet bindings) {
        root.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            private Set<String> outerBound = inheritedBound;

            @Override
            public void meet(final Filter filter) {
                filter.getArg().visit(this);
                final Set<String> prev = outerBound;
                final Set<String> next = new HashSet<>(prev);
                next.addAll(filter.getArg().getAssuredBindingNames());
                outerBound = next;
                try {
                    filter.getCondition().visit(this);
                } finally {
                    outerBound = prev;
                }
            }

            @Override
            public void meet(final Exists exists) {
                final TupleExpr sub = exists.getSubQuery();
                if (sub != null && !outerBound.isEmpty() && containsJoin(sub)
                        && !Collections.disjoint(outerBound, sub.getBindingNames())) {
                    final BindingSetAssignment anchor = new BindingSetAssignment();
                    anchor.setBindingNames(Set.copyOf(outerBound));
                    final LeftJoin wrapper = new LeftJoin(anchor, sub);
                    final QueryRoot synthetic = new QueryRoot(wrapper);
                    joinOptimizer.optimize(synthetic, dataset, bindings);
                    final TupleExpr reordered = wrapper.getRightArg();
                    exists.setSubQuery(reordered);
                }
                if (exists.getSubQuery() != null) {
                    exists.getSubQuery().visit(this);
                }
            }
        });
    }

    private static boolean containsJoin(final TupleExpr expr) {
        final boolean[] found = { false };
        expr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final Join node) {
                found[0] = true;
            }
        });
        return found[0];
    }
}
