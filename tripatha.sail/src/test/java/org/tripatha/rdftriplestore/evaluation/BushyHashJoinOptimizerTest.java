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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.eclipse.rdf4j.common.iteration.CloseableIteratorIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.QueryRoot;
import org.eclipse.rdf4j.query.algebra.Slice;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor;
import org.eclipse.rdf4j.query.impl.EmptyBindingSet;
import org.eclipse.rdf4j.query.impl.MapBindingSet;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link BushyHashJoinOptimizer} and {@link BushyHashJoinStep} (O58). */
class BushyHashJoinOptimizerTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private static StatementPattern sp(final String s, final IRI p, final String o) {
        return new StatementPattern(Var.of(s), Var.of("p_" + p.getLocalName(), p, true, true), Var.of(o));
    }

    private static StatementPattern spConstObj(final String s, final IRI p, final IRI o) {
        return new StatementPattern(Var.of(s), Var.of("p_" + p.getLocalName(), p, true, true),
                Var.of("o_" + o.getLocalName(), o, true, true));
    }

    private static TupleExpr joinAll(final List<StatementPattern> pats) {
        TupleExpr cur = pats.get(0);
        for (int i = 1; i < pats.size(); i++) {
            cur = new Join(cur, pats.get(i));
        }
        return cur;
    }

    private static BushyHashJoin findBushy(final TupleExpr root) {
        final BushyHashJoin[] found = new BushyHashJoin[1];
        root.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meetOther(final org.eclipse.rdf4j.query.algebra.QueryModelNode node) {
                if (node instanceof BushyHashJoin bhj) {
                    found[0] = bhj;
                }
                super.meetOther(node);
            }
        });
        return found[0];
    }

    @Test
    void rewritesMultiStarBridgeQueryIntoBushyHashJoin() {
        final IRI legalName = VF.createIRI("urn:p:legalName");
        final IRI offers = VF.createIRI("urn:p:offers");
        final IRI eligibleRegion = VF.createIRI("urn:p:eligibleRegion");
        final IRI includes = VF.createIRI("urn:p:includes");
        final IRI jobTitle = VF.createIRI("urn:p:jobTitle");
        final IRI homepage = VF.createIRI("urn:p:homepage");
        final IRI makesPurchase = VF.createIRI("urn:p:makesPurchase");
        final IRI purchaseFor = VF.createIRI("urn:p:purchaseFor");
        final IRI hasReview = VF.createIRI("urn:p:hasReview");
        final IRI totalVotes = VF.createIRI("urn:p:totalVotes");
        final IRI country5 = VF.createIRI("urn:c:Country5");

        final Map<IRI, Double> cards = Map.of(
                legalName, 128.0,
                offers, 141_200.0,
                eligibleRegion, 10_000.0,
                includes, 90_000.0,
                jobTitle, 5_060.0,
                homepage, 11_265.0,
                makesPurchase, 150_000.0,
                purchaseFor, 150_000.0,
                hasReview, 148_100.0,
                totalVotes, 7_365.0);

        final EvaluationStatistics stats = new EvaluationStatistics() {
            @Override
            public double getCardinality(final TupleExpr expr) {
                return expr instanceof StatementPattern sp
                        ? cards.getOrDefault((IRI) sp.getPredicateVar().getValue(), 1_000_000.0)
                        : super.getCardinality(expr);
            }
        };

        final QueryRoot root = new QueryRoot(joinAll(List.of(
                sp("v0", legalName, "v1"),
                sp("v0", offers, "v2"),
                spConstObj("v2", eligibleRegion, country5),
                sp("v2", includes, "v3"),
                sp("v4", jobTitle, "v5"),
                sp("v4", homepage, "v6"),
                sp("v4", makesPurchase, "v7"),
                sp("v7", purchaseFor, "v3"),
                sp("v3", hasReview, "v8"),
                sp("v8", totalVotes, "v9"))));

        new BushyHashJoinOptimizer(stats).optimize(root, null, EmptyBindingSet.getInstance());
        final BushyHashJoin bushy = findBushy(root);
        assertNotNull(bushy, "Expected C2-like multi-star bridge query to rewrite to BushyHashJoin");
        assertEquals("v3", bushy.getJoinVar());
    }

    @Test
    void doesNotRewriteUnderLimit() {
        final IRI legalName = VF.createIRI("urn:p:legalName");
        final IRI offers = VF.createIRI("urn:p:offers");
        final IRI includes = VF.createIRI("urn:p:includes");
        final IRI jobTitle = VF.createIRI("urn:p:jobTitle");
        final IRI makesPurchase = VF.createIRI("urn:p:makesPurchase");
        final IRI purchaseFor = VF.createIRI("urn:p:purchaseFor");

        final Map<IRI, Double> cards = Map.of(
                legalName, 100.0, offers, 100_000.0, includes, 90_000.0,
                jobTitle, 500.0, makesPurchase, 150_000.0, purchaseFor, 150_000.0);
        final EvaluationStatistics stats = new EvaluationStatistics() {
            @Override
            public double getCardinality(final TupleExpr expr) {
                return expr instanceof StatementPattern sp
                        ? cards.getOrDefault((IRI) sp.getPredicateVar().getValue(), 1_000_000.0)
                        : super.getCardinality(expr);
            }
        };

        final QueryRoot root = new QueryRoot(new Slice(joinAll(List.of(
                sp("v0", legalName, "v1"),
                sp("v0", offers, "v2"),
                sp("v2", includes, "v3"),
                sp("v4", jobTitle, "v5"),
                sp("v4", makesPurchase, "v7"),
                sp("v7", purchaseFor, "v3"))), 0, 10));

        new BushyHashJoinOptimizer(stats).optimize(root, null, EmptyBindingSet.getInstance());
        assertNull(findBushy(root), "Must not rewrite to BushyHashJoin under a LIMIT");
    }

    @Test
    void bushyHashJoinStepPreservesMultiplicityAndMergesBindings() {
        final IRI k1 = VF.createIRI("urn:k:1");
        final IRI k2 = VF.createIRI("urn:k:2");
        final IRI a1 = VF.createIRI("urn:a:1");
        final IRI a2 = VF.createIRI("urn:a:2");
        final IRI b1 = VF.createIRI("urn:b:1");
        final IRI b2 = VF.createIRI("urn:b:2");

        final List<BindingSet> leftRows = List.of(
                row("v3", k1, "v0", a1),
                row("v3", k1, "v0", a2),
                row("v3", k2, "v0", a1));
        final List<BindingSet> rightRows = List.of(
                row("v3", k1, "v4", b1),
                row("v3", k1, "v4", b2));

        final QueryEvaluationStep left = b -> new CloseableIteratorIteration<>(leftRows.iterator());
        final QueryEvaluationStep right = b -> new CloseableIteratorIteration<>(rightRows.iterator());
        final QueryEvaluationContext ctx = new QueryEvaluationContext.Minimal(null, VF, null);

        final List<BindingSet> out = new ArrayList<>();
        try (var it = new BushyHashJoinStep(left, right, "v3", ctx).evaluate(EmptyBindingSet.getInstance())) {
            while (it.hasNext()) {
                out.add(it.next());
            }
        }
        assertEquals(4, out.size(), "2 left rows × 2 right rows on k1 = 4 merged rows");
    }

    @Test
    void bushyHashJoinStepUsesReverseProbeWhenBuildSideIsBounded() {
        final IRI k1 = VF.createIRI("urn:k:1");
        final IRI a1 = VF.createIRI("urn:a:1");
        final IRI b1 = VF.createIRI("urn:b:1");
        final ThreadLocal<List<BindingSet>> revKeys = new ThreadLocal<>();

        final QueryEvaluationStep leftFull = b -> {
            throw new AssertionError("Full left scan should not run when reverseProbe covers build keys");
        };
        final QueryEvaluationStep right = b -> new CloseableIteratorIteration<>(List.of(row("v3", k1, "v4", b1)).iterator());
        final QueryEvaluationStep leftReverse = b -> {
            final List<BindingSet> keys = revKeys.get();
            assertNotNull(keys);
            assertEquals(1, keys.size());
            assertEquals(k1, keys.get(0).getValue("v3"));
            return new CloseableIteratorIteration<>(List.of(row("v3", k1, "v0", a1)).iterator());
        };
        final QueryEvaluationContext ctx = new QueryEvaluationContext.Minimal(null, VF, null);

        final List<BindingSet> out = new ArrayList<>();
        try (var it = new BushyHashJoinStep(leftFull, right, leftReverse, revKeys, "v3", ctx)
                .evaluate(EmptyBindingSet.getInstance())) {
            while (it.hasNext()) {
                out.add(it.next());
            }
        }
        assertEquals(1, out.size());
        assertEquals(a1, out.get(0).getValue("v0"));
        assertEquals(b1, out.get(0).getValue("v4"));
    }

    private static BindingSet row(final String k1, final IRI v1, final String k2, final IRI v2) {
        final MapBindingSet bs = new MapBindingSet();
        bs.addBinding(k1, v1);
        bs.addBinding(k2, v2);
        return bs;
    }
}
