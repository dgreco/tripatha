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

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.algebra.Exists;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.Not;
import org.eclipse.rdf4j.query.algebra.QueryRoot;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.algebra.evaluation.optimizer.QueryJoinOptimizer;
import org.eclipse.rdf4j.query.impl.EmptyBindingSet;
import org.junit.jupiter.api.Test;

/** Verifies that {@link ExistsJoinOptimizer} anchors correlated {@code EXISTS} joins on outer-bound variables. */
class ExistsJoinOptimizerTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final IRI PRODUCT = VF.createIRI("urn:product");
    private static final IRI VENDOR = VF.createIRI("urn:vendor");
    private static final IRI COUNTRY = VF.createIRI("urn:country");
    private static final IRI JP = VF.createIRI("urn:JP");
    private static final IRI TYPE = VF.createIRI("urn:type");
    private static final IRI ITEM = VF.createIRI("urn:Item");

    @Test
    void correlatedNotExistsStartsFromOuterBoundVariable() {
        final EvaluationStatistics stats = new EvaluationStatistics() {
            private final Map<IRI, Double> cards = Map.of(
                    TYPE, 1_000.0,
                    COUNTRY, 1_500.0,
                    VENDOR, 570_000.0,
                    PRODUCT, 570_000.0);

            @Override
            protected CardinalityCalculator createCardinalityCalculator() {
                return new CardinalityCalculator() {
                    @Override
                    protected double getCardinality(final StatementPattern sp) {
                        return cards.getOrDefault(sp.getPredicateVar().getValue(), 100.0);
                    }
                };
            }
        };

        // Outer query binds ?product. Inside NOT EXISTS, ?vendor country <JP> has much lower
        // unanchored cardinality (1,500) than ?offer product ?product (570,000), so plain
        // QueryJoinOptimizer starts from ?vendor country <JP>. With ?product known bound,
        // ExistsJoinOptimizer must put ?offer product ?product first.
        final StatementPattern outer = new StatementPattern(Var.of("product"), Var.of("p0", TYPE, true, true), Var.of("o0", ITEM, true, true));
        final StatementPattern byCountry = new StatementPattern(Var.of("vendor"), Var.of("p1", COUNTRY, true, true), Var.of("o1", JP, true, true));
        final StatementPattern byVendor = new StatementPattern(Var.of("offer"), Var.of("p2", VENDOR, true, true), Var.of("vendor"));
        final StatementPattern byProduct = new StatementPattern(Var.of("offer"), Var.of("p3", PRODUCT, true, true), Var.of("product"));

        final Exists exists = new Exists(new Join(new Join(byCountry, byVendor), byProduct));
        final QueryRoot root = new QueryRoot(new Filter(outer, new Not(exists)));

        new QueryJoinOptimizer(stats).optimize(root, null, EmptyBindingSet.getInstance());
        assertEquals(COUNTRY, leftmostPredicate(exists.getSubQuery()), "plain QueryJoinOptimizer ignores outer ?product");

        new ExistsJoinOptimizer(stats, false, null).optimize(root, null, EmptyBindingSet.getInstance());
        assertEquals(PRODUCT, leftmostPredicate(exists.getSubQuery()), "ExistsJoinOptimizer anchors on outer ?product");
    }

    private static IRI leftmostPredicate(final TupleExpr expr) {
        TupleExpr cur = expr;
        while (cur instanceof Join j) {
            cur = j.getLeftArg();
        }
        return (IRI) ((StatementPattern) cur).getPredicateVar().getValue();
    }
}
