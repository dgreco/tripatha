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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.Map;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.FN;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.FunctionCall;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.QueryRoot;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.ValueConstant;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.algebra.evaluation.optimizer.QueryJoinOptimizer;
import org.eclipse.rdf4j.query.impl.EmptyBindingSet;
import org.junit.jupiter.api.Test;

/** Verifies {@link SelectiveFilterOrderOptimizer} pushes single-pattern string filters before join ordering. */
class SelectiveFilterOrderOptimizerTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final IRI PRODUCT = VF.createIRI("urn:Product");

    @Test
    void pushesContainsOntoLabelPatternSoJoinOrderingDrivesFromIt() {
        final EvaluationStatistics stats = new EvaluationStatistics() {
            private final Map<IRI, Double> cards = Map.of(RDFS.LABEL, 49_000.0, RDF.TYPE, 28_500.0);

            @Override
            public double getCardinality(final org.eclipse.rdf4j.query.algebra.TupleExpr expr) {
                if (expr instanceof Filter f) {
                    return super.getCardinality(f.getArg()) / 10.0;
                }
                return super.getCardinality(expr);
            }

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

        final StatementPattern label = new StatementPattern(Var.of("p"), Var.of("p1", RDFS.LABEL, true, true), Var.of("label"));
        final StatementPattern type = new StatementPattern(Var.of("p"), Var.of("p2", RDF.TYPE, true, true), Var.of("o2", PRODUCT, true, true));
        final FunctionCall contains = new FunctionCall(FN.CONTAINS.stringValue(), Var.of("label"), new ValueConstant(VF.createLiteral("needle")));
        final QueryRoot root = new QueryRoot(new Filter(new Join(label, type), contains));

        new SelectiveFilterOrderOptimizer().optimize(root, null, EmptyBindingSet.getInstance());
        new QueryJoinOptimizer(stats).optimize(root, null, EmptyBindingSet.getInstance());

        final Join join = assertInstanceOf(Join.class, root.getArg());
        final Filter left = assertInstanceOf(Filter.class, join.getLeftArg());
        final StatementPattern driver = assertInstanceOf(StatementPattern.class, left.getArg());
        assertEquals(RDFS.LABEL, driver.getPredicateVar().getValue());
    }
}
