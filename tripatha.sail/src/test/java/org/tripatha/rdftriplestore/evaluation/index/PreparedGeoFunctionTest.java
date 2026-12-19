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
package org.tripatha.rdftriplestore.evaluation.index;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.GEO;
import org.eclipse.rdf4j.model.vocabulary.GEOF;
import org.eclipse.rdf4j.query.algebra.FunctionCall;
import org.eclipse.rdf4j.query.algebra.ValueConstant;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryBindingSet;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryValueEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.function.Function;
import org.eclipse.rdf4j.query.algebra.evaluation.function.FunctionRegistry;
import org.junit.jupiter.api.Test;

class PreparedGeoFunctionTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private static Literal wkt(final String s) {
        return VF.createLiteral(s, GEO.WKT_LITERAL);
    }

    @Test
    void matchesStockRdf4jFunctionsAcrossRelationsAndEdgeCases() {
        final List<String> uris = List.of(
                GEOF.SF_WITHIN.stringValue(),
                GEOF.SF_CONTAINS.stringValue(),
                GEOF.SF_INTERSECTS.stringValue(),
                GEOF.SF_DISJOINT.stringValue());
        final List<Literal> constants = List.of(
                wkt("POLYGON((12.3 41.7, 12.7 41.7, 12.7 42.1, 12.3 42.1, 12.3 41.7))"),
                wkt("POLYGON((179 -19, -179 -19, -179 -16, 179 -16, 179 -19))"),
                wkt("POINT(12.4964 41.9028)"));
        final List<Literal> candidates = List.of(
                wkt("POINT(12.4964 41.9028)"),
                wkt("POINT(12.3 41.7)"),
                wkt("POINT(12.5 41.7)"),
                wkt("POINT(12.2858 41.7550)"),
                wkt("POINT(179.9 -17.8)"),
                wkt("POINT(-179.9 -17.9)"),
                wkt("POINT(-180 0)"),
                wkt("POINT(180 0)"),
                wkt("POINT(0 90)"),
                wkt("LINESTRING(12.40 41.70, 12.48 41.90, 12.52 42.10)"),
                wkt("POLYGON((11.4 40.8, 14.0 40.8, 14.0 42.9, 11.4 42.9, 11.4 40.8))"),
                wkt("POLYGON((12.4 41.8, 12.6 41.8, 12.6 42.0, 12.4 42.0, 12.4 41.8))"));

        for (final String uri : uris) {
            final Function stock = FunctionRegistry.getInstance().get(uri).orElseThrow();
            for (final Literal constant : constants) {
                for (final boolean constFirst : new boolean[] { false, true }) {
                    final FunctionCall call = constFirst
                            ? new FunctionCall(uri, new ValueConstant(constant), Var.of("w"))
                            : new FunctionCall(uri, Var.of("w"), new ValueConstant(constant));
                    final QueryValueEvaluationStep prepared = PreparedGeoFunction.prepare(call, VF,
                            expr -> bindings -> bindings.getValue(((Var) expr).getName()));
                    assertNotNull(prepared, uri);
                    for (final Literal cand : candidates) {
                        final QueryBindingSet b = new QueryBindingSet();
                        b.addBinding("w", cand);
                        final Value expected = constFirst
                                ? stock.evaluate(VF, constant, cand)
                                : stock.evaluate(VF, cand, constant);
                        final Value actual = prepared.evaluate(b);
                        assertEquals(expected, actual,
                                () -> uri + " constFirst=" + constFirst + " const=" + constant + " cand=" + cand);
                    }
                    // Invalid WKT and plain strings throw ValueExprEvaluationException, just like RDF4J.
                    for (final Value bad : List.of(wkt("POINT(abc)"), VF.createLiteral("POINT(12.5 41.9)"))) {
                        final QueryBindingSet b = new QueryBindingSet();
                        b.addBinding("w", bad);
                        assertThrows(ValueExprEvaluationException.class, () -> prepared.evaluate(b));
                    }
                }
            }
        }
    }
}
