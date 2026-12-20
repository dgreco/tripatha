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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.algebra.evaluation.optimizer.QueryJoinOptimizer;
import org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor;
import org.eclipse.rdf4j.query.parser.sparql.SPARQLParser;
import org.junit.jupiter.api.Test;
import org.tripatha.api.RdfCloudTripleStoreConfiguration;

/**
 * Unit tests for {@link JoinSeedOptimizer} (O48c) and per-scope {@link CountedPatternOptimizer}.
 */
class JoinSeedOptimizerTest {

    @Test
    void reSeedsAwayFromLowSelectivityHubAnchor() {
        final String sparql = """
                PREFIX bsbm: <urn:bsbm:>
                PREFIX rev: <urn:rev:>
                SELECT ?pt (COUNT(?review) AS ?n) WHERE {
                  ?pt a bsbm:ProductType .
                  ?product a ?pt .
                  ?product bsbm:producer ?producer .
                  ?producer bsbm:country <urn:JP> .
                  ?review bsbm:reviewFor ?product .
                  ?review rev:reviewer ?reviewer .
                  ?reviewer bsbm:country <urn:JP> .
                } GROUP BY ?pt
                """;
        final TupleExpr expr = new SPARQLParser().parseQuery(sparql, "http://example.org/").getTupleExpr();
        final EvaluationStatistics stats = statsByPredicate(Map.of(
                "http://www.w3.org/1999/02/22-rdf-syntax-ns#type|urn:bsbm:ProductType", 585.0,
                "http://www.w3.org/1999/02/22-rdf-syntax-ns#type|*", 1_000_000.0,
                "urn:bsbm:producer|*", 28_500.0,
                "urn:bsbm:country|urn:JP", 1_529.0,
                "urn:bsbm:reviewFor|*", 285_000.0,
                "urn:rev:reviewer|*", 285_000.0));

        // 1-step greedy QueryJoinOptimizer starts at ?pt a bsbm:ProductType (585).
        new QueryJoinOptimizer(stats).optimize(expr, null, null);
        final List<StatementPattern> before = leavesInOrder(expr);
        assertEquals("pt", before.get(0).getSubjectVar().getName());

        // JoinSeedOptimizer re-seeds away from ?pt a bsbm:ProductType (585 -> 1M) onto a country anchor.
        new JoinSeedOptimizer(stats).optimize(expr, null, null);
        final List<StatementPattern> after = leavesInOrder(expr);
        assertEquals("urn:bsbm:country", after.get(0).getPredicateVar().getValue().stringValue());
    }

    @Test
    void prefersSmallerCountryAnchorOnAsymmetricTwoCountryJoin() {
        final String sparql = """
                PREFIX bsbm: <urn:bsbm:>
                PREFIX rev: <urn:rev:>
                SELECT ?pt (COUNT(?review) AS ?n) WHERE {
                  ?pt a bsbm:ProductType .
                  ?product a ?pt .
                  ?product bsbm:producer ?producer .
                  ?producer bsbm:country <urn:US> .
                  ?review bsbm:reviewFor ?product .
                  ?review rev:reviewer ?reviewer .
                  ?reviewer bsbm:country <urn:CN> .
                } GROUP BY ?pt
                """;
        final TupleExpr expr = new SPARQLParser().parseQuery(sparql, "http://example.org/").getTupleExpr();
        final EvaluationStatistics stats = statsByPredicate(Map.of(
                "http://www.w3.org/1999/02/22-rdf-syntax-ns#type|urn:bsbm:ProductType", 585.0,
                "http://www.w3.org/1999/02/22-rdf-syntax-ns#type|*", 1_000_000.0,
                "urn:bsbm:producer|*", 28_500.0,
                "urn:bsbm:country|urn:US", 6_080.0,
                "urn:bsbm:country|urn:CN", 1_500.0,
                "urn:bsbm:reviewFor|*", 285_000.0,
                "urn:rev:reviewer|*", 285_000.0));

        new QueryJoinOptimizer(stats).optimize(expr, null, null);
        new JoinSeedOptimizer(stats).optimize(expr, null, null);
        final List<StatementPattern> after = leavesInOrder(expr);
        assertEquals("reviewer", after.get(0).getSubjectVar().getName());
        assertEquals("urn:CN", after.get(0).getObjectVar().getValue().stringValue());
    }

    @Test
    void reSeedsWhenAnchorIsUpTo25xSmallestPattern() {
        final String sparql = """
                PREFIX bsbm: <urn:bsbm:>
                PREFIX rev: <urn:rev:>
                SELECT ?pt (COUNT(?review) AS ?n) WHERE {
                  ?pt a bsbm:ProductType .
                  ?product a ?pt .
                  ?product bsbm:producer ?producer .
                  ?producer bsbm:country <urn:US> .
                  ?review bsbm:reviewFor ?product .
                  ?review rev:reviewer ?reviewer .
                  ?reviewer bsbm:country <urn:US> .
                } GROUP BY ?pt
                """;
        final TupleExpr expr = new SPARQLParser().parseQuery(sparql, "http://example.org/").getTupleExpr();
        final EvaluationStatistics stats = statsByPredicate(Map.of(
                "http://www.w3.org/1999/02/22-rdf-syntax-ns#type|urn:bsbm:ProductType", 585.0,
                "http://www.w3.org/1999/02/22-rdf-syntax-ns#type|*", 1_000_000.0,
                "urn:bsbm:producer|*", 28_500.0,
                "urn:bsbm:country|urn:US", 6_080.0,
                "urn:bsbm:reviewFor|*", 285_000.0,
                "urn:rev:reviewer|*", 285_000.0));

        new QueryJoinOptimizer(stats).optimize(expr, null, null);
        new JoinSeedOptimizer(stats).optimize(expr, null, null);
        final List<StatementPattern> after = leavesInOrder(expr);
        assertEquals("producer", after.get(0).getSubjectVar().getName());
        assertEquals("urn:bsbm:country", after.get(0).getPredicateVar().getValue().stringValue());
    }

    @Test
    void leavesSelectiveStarQueryUnchanged() {
        final String sparql = """
                PREFIX ex: <urn:ex:>
                SELECT ?x ?a ?b ?c WHERE {
                  ?x a ex:Rare .
                  ?x ex:p1 ?a .
                  ?x ex:p2 ?b .
                  ?x ex:p3 ?c .
                }
                """;
        final TupleExpr expr = new SPARQLParser().parseQuery(sparql, "http://example.org/").getTupleExpr();
        final EvaluationStatistics stats = statsByPredicate(Map.of(
                "http://www.w3.org/1999/02/22-rdf-syntax-ns#type|urn:ex:Rare", 50.0,
                "urn:ex:p1|*", 50_000.0,
                "urn:ex:p2|*", 200_000.0,
                "urn:ex:p3|*", 1_000_000.0));

        new QueryJoinOptimizer(stats).optimize(expr, null, null);
        new JoinSeedOptimizer(stats).optimize(expr, null, null);
        final List<StatementPattern> after = leavesInOrder(expr);
        assertEquals("http://www.w3.org/1999/02/22-rdf-syntax-ns#type", after.get(0).getPredicateVar().getValue().stringValue());
    }

    @Test
    void countsUnusedObjectVariablePrivateToSubquery() {
        final String sparql = """
                PREFIX ex: <urn:ex:>
                SELECT ?vendor ?avgPrice WHERE {
                  ?offer ex:vendor ?vendor .
                  ?offer ex:product ?product .
                  {
                    SELECT ?product (AVG(?price) AS ?avgPrice) WHERE {
                      ?product a ex:Prod .
                      ?offer ex:product ?product .
                      ?offer ex:vendor ?vendor .
                      ?offer ex:price ?price .
                    } GROUP BY ?product
                  }
                }
                """;
        final TupleExpr expr = new SPARQLParser().parseQuery(sparql, "http://example.org/").getTupleExpr();
        final RdfCloudTripleStoreConfiguration conf = new RdfCloudTripleStoreConfiguration() {
            @Override
            public RdfCloudTripleStoreConfiguration clone() {
                return this;
            }
        };
        new LeftDeepJoinOptimizer().optimize(expr, null, null);
        new CountedPatternOptimizer(conf).optimize(expr, null, null);

        final List<CountedPattern> counted = new ArrayList<>();
        expr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final StatementPattern sp) {
                if (sp instanceof CountedPattern cp) {
                    counted.add(cp);
                }
            }
        });
        assertEquals(1, counted.size(), "only subquery-private ?offer ex:vendor ?vendor should be counted");
        assertTrue(counted.get(0).getPredicateVar().getValue().stringValue().equals("urn:ex:vendor"));
    }

    private static EvaluationStatistics statsByPredicate(final Map<String, Double> map) {
        return new EvaluationStatistics() {
            @Override
            protected CardinalityCalculator createCardinalityCalculator() {
                return new CardinalityCalculator() {
                    @Override
                    protected double getCardinality(final StatementPattern sp) {
                        final String p = sp.getPredicateVar().hasValue() ? sp.getPredicateVar().getValue().stringValue() : "*";
                        final String o = sp.getObjectVar().hasValue() ? sp.getObjectVar().getValue().stringValue() : "*";
                        return map.getOrDefault(p + "|" + o, map.getOrDefault(p + "|*", 10_000.0));
                    }
                };
            }
        };
    }

    private static List<StatementPattern> leavesInOrder(final TupleExpr expr) {
        final List<StatementPattern> out = new ArrayList<>();
        expr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final Join j) {
                j.getLeftArg().visit(this);
                j.getRightArg().visit(this);
            }

            @Override
            public void meet(final StatementPattern sp) {
                out.add(sp);
            }
        });
        return out;
    }
}
