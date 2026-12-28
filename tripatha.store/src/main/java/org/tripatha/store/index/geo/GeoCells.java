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
package org.tripatha.store.index.geo;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.locationtech.spatial4j.context.SpatialContext;
import org.locationtech.spatial4j.shape.Circle;
import org.locationtech.spatial4j.shape.Point;
import org.locationtech.spatial4j.shape.Rectangle;
import org.locationtech.spatial4j.shape.Shape;
import org.locationtech.spatial4j.shape.SpatialRelation;
import org.locationtech.spatial4j.shape.jts.JtsGeometry;

import com.google.common.geometry.R1Interval;
import com.google.common.geometry.S1Angle;
import com.google.common.geometry.S1Interval;
import com.google.common.geometry.S2Cap;
import com.google.common.geometry.S2Cell;
import com.google.common.geometry.S2CellId;
import com.google.common.geometry.S2CellUnion;
import com.google.common.geometry.S2LatLng;
import com.google.common.geometry.S2LatLngRect;
import com.google.common.geometry.S2Region;
import com.google.common.geometry.S2RegionCoverer;

/**
 * Covers a geometry with Google S2 spherical Hilbert-curve cells ({@code geo/2;s2}).
 *
 * <p>Each {@link S2CellId} at level {@code L} is encoded as a prefix-preserving ASCII token of
 * length {@code 1 + L}: cube face ({@code '0'..'5'}) followed by the {@code L} Hilbert child
 * positions ({@code '0'..'3'}). Lexicographical byte order equals S2 Hilbert order, every
 * descendant of cell {@code C} shares prefix {@code token(C)}, and every ancestor of {@code C} is
 * a proper prefix of {@code token(C)}.
 *
 * <p>A point gets one cell at level {@value #MAX_LEVEL} (~0.88 cm); circles use an exact spherical
 * {@link S2Cap}; rectangles and polygons use {@link S2RegionCoverer} over a padded
 * {@link S2LatLngRect} (natively handling the antimeridian and poles) with disjoint cells pruned
 * against the JTS geometry. The rules are part of the stored index definition ({@link #DEFINITION}):
 * changing them automatically flags a rebuild.
 */
public final class GeoCells {
    /** Finest S2 cell level (~0.88 cm edge length). Points are stored at this level. */
    public static final int MAX_LEVEL = 20;
    /** Most cells stored for one geometry. */
    public static final int K_STORE = 32;
    /** Most cells used to look up one query region. */
    public static final int K_QUERY = 64;
    /** How much each bounding region / cell is grown, in degrees, before intersection checks. */
    public static final double EPS = 1e-9;
    /** Part of the stored index definition. */
    public static final String DEFINITION = "geo/3;s2;covering;k=" + K_STORE + ";lvl=" + MAX_LEVEL + ";eps=" + EPS;

    private GeoCells() {
    }

    /** Encodes a geographic point (latitude, longitude in degrees) as its finest S2 Hilbert token. */
    public static String encodePoint(final double latDeg, final double lonDeg) {
        final S2CellId cell = S2CellId.fromLatLng(S2LatLng.fromDegrees(latDeg, lonDeg)).parent(MAX_LEVEL);
        return toToken(cell);
    }

    /** Encodes an {@link S2CellId} as a Hilbert-ordered, prefix-closed ASCII token ({@code [0-5][0-3]*}). */
    public static String toToken(final S2CellId cell) {
        final int level = cell.level();
        final char[] chars = new char[1 + level];
        chars[0] = (char) ('0' + cell.face());
        for (int l = 1; l <= level; l++) {
            chars[l] = (char) ('0' + cell.childPosition(l));
        }
        return new String(chars);
    }

    /** Decodes a Hilbert token produced by {@link #toToken(S2CellId)} back into an {@link S2CellId}. */
    public static S2CellId fromToken(final String token) {
        S2CellId id = S2CellId.fromFace(token.charAt(0) - '0');
        for (int i = 1; i < token.length(); i++) {
            id = id.child(token.charAt(i) - '0');
        }
        return id;
    }

    /** The cells a stored geometry is indexed under. */
    public static List<String> store(final Shape shape) {
        return cover(shape, K_STORE);
    }

    /**
     * Covers {@code shape} with at most {@code maxCells} S2 cells (more only if the shape needs
     * more top-level cube faces than that). The result is deterministic and sorted in Hilbert order.
     */
    public static List<String> cover(final Shape shape, final int maxCells) {
        if (shape.isEmpty()) {
            return List.of();
        }
        if (shape instanceof Point p) {
            return List.of(encodePoint(p.getY(), p.getX()));
        }
        if (shape instanceof JtsGeometry g) {
            g.index();
        }

        final S2Region region = toS2Region(shape);
        final S2RegionCoverer coverer = S2RegionCoverer.builder()
                .setMinLevel(0)
                .setMaxLevel(MAX_LEVEL)
                .setMaxCells(maxCells)
                .build();
        final S2CellUnion union = coverer.getCovering(region);

        final SpatialContext ctx = GeoSupport.context();
        final boolean filterJts = shape instanceof JtsGeometry;
        final List<String> tokens = new ArrayList<>(union.size());
        for (int i = 0; i < union.size(); i++) {
            final S2CellId cellId = union.cellId(i);
            if (filterJts && shape.relate(grownBoundary(cellId, ctx)) == SpatialRelation.DISJOINT) {
                continue;
            }
            tokens.add(toToken(cellId));
        }
        if (tokens.isEmpty() && union.size() > 0) {
            // Fallback for degenerate geometries where JTS bounding checks disagree with S2 padding.
            for (int i = 0; i < union.size(); i++) {
                tokens.add(toToken(union.cellId(i)));
            }
        }
        tokens.sort(Comparator.naturalOrder());
        return List.copyOf(tokens);
    }

    private static S2Region toS2Region(final Shape shape) {
        if (shape instanceof Circle c) {
            final Point center = c.getCenter();
            final S2LatLng ll = S2LatLng.fromDegrees(center.getY(), center.getX());
            final double radiusDeg = Math.min(180.0, c.getRadius() + EPS);
            return S2Cap.fromAxisAngle(ll.toPoint(), S1Angle.degrees(radiusDeg));
        }
        final Rectangle box = shape.getBoundingBox();
        final double minLat = Math.max(-90.0, box.getMinY() - EPS);
        final double maxLat = Math.min(90.0, box.getMaxY() + EPS);
        final R1Interval lat = new R1Interval(Math.toRadians(minLat), Math.toRadians(maxLat));
        final S1Interval lng;
        if (box.getWidth() + 2 * EPS >= 360.0) {
            lng = S1Interval.full();
        } else {
            final double lo = normalizeLonDeg(box.getMinX() - EPS);
            final double hi = normalizeLonDeg(box.getMaxX() + EPS);
            lng = new S1Interval(Math.toRadians(lo), Math.toRadians(hi));
        }
        return new S2LatLngRect(lat, lng);
    }

    private static double normalizeLonDeg(final double lon) {
        double v = lon;
        while (v < -180.0) {
            v += 360.0;
        }
        while (v > 180.0) {
            v -= 360.0;
        }
        return v;
    }

    /** The S2 cell's lat/lon bounding rectangle grown by {@link #EPS} on every side (clamped to the world). */
    static Rectangle grownBoundary(final S2CellId cellId, final SpatialContext ctx) {
        final S2LatLngRect rect = new S2Cell(cellId).getRectBound();
        final double minLat = Math.max(-90.0, rect.latLo().degrees() - EPS);
        final double maxLat = Math.min(90.0, rect.latHi().degrees() + EPS);
        if (rect.lng().isFull() || rect.lng().getLength() + Math.toRadians(2 * EPS) >= 2.0 * Math.PI) {
            return ctx.makeRectangle(-180.0, 180.0, minLat, maxLat);
        }
        final double minLon = normalizeLonDeg(rect.lngLo().degrees() - EPS);
        final double maxLon = normalizeLonDeg(rect.lngHi().degrees() + EPS);
        return ctx.makeRectangle(minLon, maxLon, minLat, maxLat);
    }

    /** Convenience overload for tests decoding a Hilbert token. */
    static Rectangle grownBoundary(final String token, final SpatialContext ctx) {
        return grownBoundary(fromToken(token), ctx);
    }
}
