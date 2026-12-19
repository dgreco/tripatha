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

import java.util.List;

import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.vocabulary.GEOF;
import org.eclipse.rdf4j.query.algebra.FunctionCall;
import org.eclipse.rdf4j.query.algebra.ValueExpr;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryValueEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.function.geosparql.JtsSpatialAlgebra;
import org.eclipse.rdf4j.query.algebra.evaluation.function.geosparql.SpatialSupport;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.prep.PreparedGeometry;
import org.locationtech.jts.geom.prep.PreparedGeometryFactory;
import org.locationtech.spatial4j.context.jts.JtsSpatialContext;
import org.locationtech.spatial4j.shape.Shape;

import org.tripatha.store.index.geo.GeoSupport;

/**
 * Evaluates two-argument GeoSPARQL relations ({@code sfWithin}, {@code sfContains},
 * {@code sfIntersects}, {@code sfDisjoint}) when one argument is a constant WKT literal
 * (ARCH.md 20.3.11, O43).
 * <p>
 * RDF4J's stock {@code GeometricRelationFunction} re-parses the constant WKT string and builds a
 * fresh JTS {@code RelateOp} graph on every candidate row. Preparing the constant geometry once
 * per query with {@link PreparedGeometryFactory} and fast-parsing plain {@code POINT(x y)} literals
 * keeps the exact semantics of RDF4J's {@link JtsSpatialAlgebra} while cutting filter CPU by an
 * order of magnitude on broad geo queries.
 */
public final class PreparedGeoFunction {
    private enum Relation {
        CONTAINS, WITHIN, INTERSECTS, DISJOINT
    }

    private PreparedGeoFunction() {
    }

    /**
     * Returns a prepared evaluation step when {@code call} is a supported GeoSPARQL relation with
     * one constant valid {@code geo:wktLiteral} argument and one variable argument; {@code null}
     * otherwise so RDF4J's standard evaluator runs.
     */
    public static QueryValueEvaluationStep prepare(final FunctionCall call, final ValueFactory vf,
            final java.util.function.Function<ValueExpr, QueryValueEvaluationStep> compileArg) {
        final List<ValueExpr> args = call.getArgs();
        if (args.size() != 2
                || !(SpatialSupport.getSpatialContext() instanceof JtsSpatialContext ctx)
                || !(SpatialSupport.getSpatialAlgebra() instanceof JtsSpatialAlgebra)) {
            return null;
        }
        final Value c0 = TextQueryValidator.constant(args.get(0));
        final Value c1 = TextQueryValidator.constant(args.get(1));
        if ((c0 == null) == (c1 == null)) {
            return null;
        }
        final boolean constFirst = c0 != null;
        final Value constVal = constFirst ? c0 : c1;
        if (!(constVal instanceof Literal lit) || !GeoSupport.isWkt(lit.getDatatype())) {
            return null;
        }
        final Relation rel = relation(call.getURI(), constFirst);
        if (rel == null) {
            return null;
        }
        final Geometry constGeom;
        try {
            final Shape shape = ctx.getFormats().getWktReader().read(lit.getLabel());
            if (shape == null) {
                return null;
            }
            constGeom = ctx.getShapeFactory().getGeometryFrom(shape);
        } catch (final Exception e) {
            return null;
        }
        final PreparedGeometry prepared = PreparedGeometryFactory.prepare(constGeom);
        final QueryValueEvaluationStep varStep = compileArg.apply(constFirst ? args.get(1) : args.get(0));
        final Value trueLit = vf.createLiteral(true);
        final Value falseLit = vf.createLiteral(false);
        return bindings -> {
            final Value v = varStep.evaluate(bindings);
            if (!(v instanceof Literal wkt) || !GeoSupport.isWkt(wkt.getDatatype())) {
                throw new ValueExprEvaluationException("Invalid argument: " + v);
            }
            final Geometry g = parseWkt(wkt.getLabel(), ctx);
            try {
                final boolean hit = switch (rel) {
                    case CONTAINS -> prepared.contains(g);
                    case WITHIN -> prepared.within(g);
                    case INTERSECTS -> prepared.intersects(g);
                    case DISJOINT -> prepared.disjoint(g);
                };
                return hit ? trueLit : falseLit;
            } catch (final RuntimeException e) {
                throw new ValueExprEvaluationException("error evaluating geospatial relation", e);
            }
        };
    }

    /** Relation of {@code prepared(const)} to {@code var}. */
    private static Relation relation(final String uri, final boolean constFirst) {
        if (GEOF.SF_WITHIN.stringValue().equals(uri)) {
            // sfWithin(a, b) == b.contains(a) == a.within(b)
            return constFirst ? Relation.WITHIN : Relation.CONTAINS;
        }
        if (GEOF.SF_CONTAINS.stringValue().equals(uri)) {
            // sfContains(a, b) == a.contains(b) == b.within(a)
            return constFirst ? Relation.CONTAINS : Relation.WITHIN;
        }
        if (GEOF.SF_INTERSECTS.stringValue().equals(uri)) {
            return Relation.INTERSECTS;
        }
        if (GEOF.SF_DISJOINT.stringValue().equals(uri)) {
            return Relation.DISJOINT;
        }
        return null;
    }

    /**
     * Parses a WKT literal into a JTS {@link Geometry}: fast path for plain {@code POINT(lon lat)}
     * inside strict geographic bounds, falling back to Spatial4j's WKT reader for every other
     * geometry or edge case.
     */
    static Geometry parseWkt(final String wkt, final JtsSpatialContext ctx) {
        final Geometry fast = tryParsePoint(wkt, ctx);
        if (fast != null) {
            return fast;
        }
        try {
            final Shape shape = ctx.getFormats().getWktReader().read(wkt);
            return ctx.getShapeFactory().getGeometryFrom(shape);
        } catch (final Exception e) {
            throw new ValueExprEvaluationException("Invalid WKT: " + wkt, e);
        }
    }

    private static Geometry tryParsePoint(final String wkt, final JtsSpatialContext ctx) {
        final int len = wkt.length();
        int i = 0;
        while (i < len && wkt.charAt(i) <= ' ') {
            i++;
        }
        if (len - i < 10 || !wkt.regionMatches(i, "POINT", 0, 5)) {
            return null;
        }
        i += 5;
        while (i < len && wkt.charAt(i) <= ' ') {
            i++;
        }
        if (i >= len || wkt.charAt(i) != '(') {
            return null;
        }
        i++;
        while (i < len && wkt.charAt(i) <= ' ') {
            i++;
        }
        final int xStart = i;
        while (i < len && wkt.charAt(i) > ' ' && wkt.charAt(i) != ')') {
            i++;
        }
        final int xEnd = i;
        if (xEnd == xStart || i >= len || wkt.charAt(i) > ' ') {
            return null;
        }
        while (i < len && wkt.charAt(i) <= ' ') {
            i++;
        }
        final int yStart = i;
        while (i < len && wkt.charAt(i) > ' ' && wkt.charAt(i) != ')') {
            i++;
        }
        final int yEnd = i;
        if (yEnd == yStart) {
            return null;
        }
        while (i < len && wkt.charAt(i) <= ' ') {
            i++;
        }
        if (i >= len || wkt.charAt(i) != ')') {
            return null;
        }
        i++;
        while (i < len && wkt.charAt(i) <= ' ') {
            i++;
        }
        if (i != len) {
            return null;
        }
        final double x;
        final double y;
        try {
            x = Double.parseDouble(wkt.substring(xStart, xEnd));
            y = Double.parseDouble(wkt.substring(yStart, yEnd));
        } catch (final NumberFormatException e) {
            return null;
        }
        // Keep exact bounds strictly inside (-180, 180) so dateline wrapping stays with Spatial4j.
        if (!Double.isFinite(x) || !Double.isFinite(y) || x <= -180.0 || x >= 180.0 || y < -90.0 || y > 90.0) {
            return null;
        }
        return ctx.getShapeFactory().getGeometryFactory().createPoint(new Coordinate(x, y));
    }
}
