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
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.EmptyIteration;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.BooleanLiteral;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.algebra.IRIFunction;
import org.eclipse.rdf4j.query.algebra.IsBNode;
import org.eclipse.rdf4j.query.algebra.IsURI;
import org.eclipse.rdf4j.query.algebra.LocalName;
import org.eclipse.rdf4j.query.algebra.Namespace;
import org.eclipse.rdf4j.query.algebra.Str;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryBindingSet;
import org.eclipse.rdf4j.query.algebra.evaluation.TripleSource;
import org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.junit.jupiter.api.Test;
import org.tripatha.api.domain.RyaSchema;

/**
 * Verifies that {@link RyaEvaluationStrategy} evaluates SPARQL term-type and conversion expressions
 * against Tripatha's internal {@link RyaSchema#BNODE_NAMESPACE} IRI representation as blank nodes.
 */
class BlankNodeExpressionTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private static final TripleSource EMPTY_SOURCE = new TripleSource() {
        @Override
        public CloseableIteration<? extends Statement> getStatements(final Resource subj, final IRI pred,
                final Value obj, final Resource... contexts) {
            return new EmptyIteration<>();
        }

        @Override
        public ValueFactory getValueFactory() {
            return VF;
        }
    };

    private final RyaEvaluationStrategy strategy =
            new RyaEvaluationStrategy(EMPTY_SOURCE, null, null, new EvaluationStatistics());

    @Test
    void internalBNodeEvaluatesAsBlankNodeNotIri() {
        final IRI internalBNode = VF.createIRI(RyaSchema.BNODE_NAMESPACE + "node123");
        final BNode realBNode = VF.createBNode("node456");
        final IRI normalIri = VF.createIRI("http://example.org/alice");
        final Literal lit = VF.createLiteral("hello");

        assertEquals(BooleanLiteral.TRUE, eval(new IsBNode(Var.of("x")), internalBNode));
        assertEquals(BooleanLiteral.TRUE, eval(new IsBNode(Var.of("x")), realBNode));
        assertEquals(BooleanLiteral.FALSE, eval(new IsBNode(Var.of("x")), normalIri));
        assertEquals(BooleanLiteral.FALSE, eval(new IsBNode(Var.of("x")), lit));

        assertEquals(BooleanLiteral.FALSE, eval(new IsURI(Var.of("x")), internalBNode));
        assertEquals(BooleanLiteral.FALSE, eval(new IsURI(Var.of("x")), realBNode));
        assertEquals(BooleanLiteral.TRUE, eval(new IsURI(Var.of("x")), normalIri));
        assertEquals(BooleanLiteral.FALSE, eval(new IsURI(Var.of("x")), lit));
    }

    @Test
    void strIriNamespaceAndLocalNameRejectInternalBNode() {
        final IRI internalBNode = VF.createIRI(RyaSchema.BNODE_NAMESPACE + "node123");
        final IRI normalIri = VF.createIRI("http://example.org/alice");

        assertThrows(ValueExprEvaluationException.class, () -> eval(new Str(Var.of("x")), internalBNode));
        assertEquals(VF.createLiteral("http://example.org/alice"), eval(new Str(Var.of("x")), normalIri));

        assertThrows(ValueExprEvaluationException.class, () -> eval(new IRIFunction(Var.of("x")), internalBNode));
        assertEquals(normalIri, eval(new IRIFunction(Var.of("x")), normalIri));

        assertThrows(ValueExprEvaluationException.class, () -> eval(new Namespace(Var.of("x")), internalBNode));
        assertEquals(VF.createIRI("http://example.org/"), eval(new Namespace(Var.of("x")), normalIri));

        assertThrows(ValueExprEvaluationException.class, () -> eval(new LocalName(Var.of("x")), internalBNode));
        assertEquals(VF.createLiteral("alice"), eval(new LocalName(Var.of("x")), normalIri));
    }

    private Value eval(final org.eclipse.rdf4j.query.algebra.ValueExpr expr, final Value x) {
        final QueryBindingSet bs = new QueryBindingSet();
        bs.addBinding("x", x);
        return strategy.evaluate(expr, bs);
    }
}
