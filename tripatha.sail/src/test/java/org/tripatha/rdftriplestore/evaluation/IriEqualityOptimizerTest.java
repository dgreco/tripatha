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

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.algebra.Compare;
import org.eclipse.rdf4j.query.algebra.Compare.CompareOp;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.Not;
import org.eclipse.rdf4j.query.algebra.QueryRoot;
import org.eclipse.rdf4j.query.algebra.SameTerm;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.impl.EmptyBindingSet;
import org.junit.jupiter.api.Test;
import org.tripatha.api.domain.RyaValueRange;

/** Verifies {@link IriEqualityOptimizer} rewrites only sound IRI-guaranteed top-level equalities. */
class IriEqualityOptimizerTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final IRI FEATURE = VF.createIRI("urn:feature");
    private static final IRI MIXED = VF.createIRI("urn:mixed");
    private static final IRI P1 = VF.createIRI("urn:p1");

    private static ValueRangeOptimizer.Store storeOf(final Map<IRI, Set<String>> markers) {
        return new ValueRangeOptimizer.Store() {
            @Override
            public Optional<Set<String>> datatypes(final IRI predicate) {
                return Optional.ofNullable(markers.get(predicate));
            }

            @Override
            public long count(final IRI predicate, final List<RyaValueRange> ranges, final long cap) {
                return 0;
            }
        };
    }

    @Test
    void rewritesEqualityWhenPredicateMarkersAreAnyUriOnly() {
        final StatementPattern a = new StatementPattern(Var.of("s1", P1, true, true), Var.of("p1", FEATURE, true, true), Var.of("f1"));
        final StatementPattern b = new StatementPattern(Var.of("s2"), Var.of("p2", FEATURE, true, true), Var.of("f2"));
        final Filter filter = new Filter(new Join(a, b), new Compare(Var.of("f1"), Var.of("f2"), CompareOp.EQ));
        final QueryRoot root = new QueryRoot(filter);

        new IriEqualityOptimizer(storeOf(Map.of(FEATURE, Set.of(XSD.ANYURI.stringValue()))))
                .optimize(root, null, EmptyBindingSet.getInstance());

        assertInstanceOf(SameTerm.class, filter.getCondition());
    }

    @Test
    void doesNotRewriteWhenPredicateCanHoldLiterals() {
        final StatementPattern a = new StatementPattern(Var.of("s1", P1, true, true), Var.of("p1", MIXED, true, true), Var.of("v1"));
        final StatementPattern b = new StatementPattern(Var.of("s2"), Var.of("p2", MIXED, true, true), Var.of("v2"));
        final Filter filter = new Filter(new Join(a, b), new Compare(Var.of("v1"), Var.of("v2"), CompareOp.EQ));
        final QueryRoot root = new QueryRoot(filter);

        new IriEqualityOptimizer(storeOf(Map.of(MIXED, Set.of(XSD.ANYURI.stringValue(), XSD.INT.stringValue()))))
                .optimize(root, null, EmptyBindingSet.getInstance());

        assertInstanceOf(Compare.class, filter.getCondition());
    }

    @Test
    void rewritesSubjectPositionWithoutStoreAndSkipsNegatedEquality() {
        final StatementPattern a = new StatementPattern(Var.of("x"), Var.of("p1", MIXED, true, true), Var.of("v1"));
        final StatementPattern b = new StatementPattern(Var.of("y"), Var.of("p2", MIXED, true, true), Var.of("v2"));
        final Filter positive = new Filter(new Join(a, b), new Compare(Var.of("x"), Var.of("v2"), CompareOp.EQ));
        new IriEqualityOptimizer(null).optimize(new QueryRoot(positive), null, EmptyBindingSet.getInstance());
        assertInstanceOf(SameTerm.class, positive.getCondition());

        final StatementPattern a2 = new StatementPattern(Var.of("x"), Var.of("p1", MIXED, true, true), Var.of("v1"));
        final StatementPattern b2 = new StatementPattern(Var.of("y"), Var.of("p2", MIXED, true, true), Var.of("v2"));
        final Filter negated = new Filter(new Join(a2, b2), new Not(new Compare(Var.of("x"), Var.of("v2"), CompareOp.EQ)));
        new IriEqualityOptimizer(null).optimize(new QueryRoot(negated), null, EmptyBindingSet.getInstance());
        assertInstanceOf(Not.class, negated.getCondition());
        assertInstanceOf(Compare.class, ((Not) negated.getCondition()).getArg());
    }
}
