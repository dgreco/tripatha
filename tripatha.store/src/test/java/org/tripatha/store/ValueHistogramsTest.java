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
package org.tripatha.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.SplittableRandom;
import java.util.TreeMap;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.junit.jupiter.api.Test;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.store.spi.RowMutation;

/**
 * Unit tests for {@link ValueHistograms} (ARCH.md 20.3.10, O36): bucket ordering, HBase/RocksDB
 * qualifier invariants, accuracy on continuous/integer/point-mass/NaN/dateTime distributions,
 * and batch summing.
 */
public class ValueHistogramsTest {

    @Test
    public void numericBucketsSortInValueOrderWithSpecialEnds() {
        final double[] ordered = {
                Double.NEGATIVE_INFINITY, -1e100, -100.0, -4.0, -1.0, -1e-100,
                0.0, 1e-100, 1.0, 4.0, 60.0, 100.0, 1e100, Double.POSITIVE_INFINITY, Double.NaN
        };
        assertEquals(ValueHistograms.numericBucket(0.0), ValueHistograms.numericBucket(-0.0),
                "-0.0 and +0.0 share a bucket");
        String prev = null;
        for (final double v : ordered) {
            final String b = ValueHistograms.numericBucket(v);
            assertEquals(4, b.length(), b);
            if (prev != null) {
                assertTrue(prev.compareTo(b) < 0, prev + " must sort before " + b + " for " + v);
            }
            prev = b;
        }
    }

    @Test
    public void dateTimeBucketsSortChronologicallyAndContainNoZeroByte() {
        final String[] dates = {
                "0001-01-01T00:00:00Z",
                "1969-12-31T23:59:59Z",
                "1970-01-01T00:00:00Z",
                "2024-06-15T12:30:00Z",
                "2026-11-27T00:00:00Z",
                "9999-12-31T23:59:59Z"
        };
        String prev = null;
        for (final String d : dates) {
            final String q = ValueHistograms.qualifier(new RyaType(XMLSchema.DATETIME, d));
            assertNotNull(q);
            assertEquals(-1, q.indexOf('\u0000'), "qualifiers must never contain 0x00");
            final String b = ValueHistograms.bucketKey(XMLSchema.DATETIME, d);
            assertNotNull(b);
            assertEquals(8, b.length());
            if (prev != null) {
                assertTrue(prev.compareTo(b) < 0, prev + " must sort before " + b + " for " + d);
            }
            prev = b;
        }
        assertNull(ValueHistograms.qualifier(new RyaType(XMLSchema.STRING, "hello")));
        assertNull(ValueHistograms.qualifier(new RyaType(XMLSchema.BYTE, "7")));
    }

    @Test
    public void continuousNumericEstimateIsWithinOnePercent() {
        final SplittableRandom rng = new SplittableRandom(42);
        final NavigableMap<String, Long> buckets = new TreeMap<>();
        final int n = 100_000;
        long exactGt60 = 0;
        long exactGt40 = 0;
        long exactGt0 = 0;
        long exactLtNeg10 = 0;
        for (int i = 0; i < n; i++) {
            final double v = rng.nextDouble(-50.0, 100.0);
            buckets.merge(ValueHistograms.numericBucket(v), 1L, Long::sum);
            if (v > 60.0) {
                exactGt60++;
            }
            if (v > 40.0) {
                exactGt40++;
            }
            if (v > 0.0) {
                exactGt0++;
            }
            if (v < -10.0) {
                exactLtNeg10++;
            }
        }
        final String dt = XMLSchema.DOUBLE.stringValue();
        final ValueHistograms.PredicateHistogram h = new ValueHistograms.PredicateHistogram(Map.of(dt, buckets));
        assertWithin(exactGt60, h.estimateNumeric(dt, false, 60.0, false, null, true), 0.015, "> 60");
        assertWithin(exactGt40, h.estimateNumeric(dt, false, 40.0, false, null, true), 0.015, "> 40");
        assertWithin(exactGt0, h.estimateNumeric(dt, false, 0.0, false, null, true), 0.015, "> 0");
        assertWithin(exactLtNeg10, h.estimateNumeric(dt, false, null, true, -10.0, false), 0.015, "< -10");
    }

    @Test
    public void nanAndInfinitiesFollowRdf4jOrder() {
        final NavigableMap<String, Long> buckets = new TreeMap<>();
        buckets.merge(ValueHistograms.numericBucket(Double.NEGATIVE_INFINITY), 10L, Long::sum);
        buckets.merge(ValueHistograms.numericBucket(50.0), 100L, Long::sum);
        buckets.merge(ValueHistograms.numericBucket(Double.POSITIVE_INFINITY), 20L, Long::sum);
        buckets.merge(ValueHistograms.numericBucket(Double.NaN), 30L, Long::sum);
        final String dt = XMLSchema.DOUBLE.stringValue();
        final ValueHistograms.PredicateHistogram h = new ValueHistograms.PredicateHistogram(Map.of(dt, buckets));
        // > 60 includes +INF (20) and NaN (30), excludes 50 and -INF.
        assertEquals(50.0, h.estimateNumeric(dt, false, 60.0, false, null, true), 0.01);
        // < 60 includes -INF (10) and 50 (100), excludes +INF and NaN.
        assertEquals(110.0, h.estimateNumeric(dt, false, null, true, 60.0, false), 0.01);
        // [0, 100] includes only 50 (100).
        assertEquals(100.0, h.estimateNumeric(dt, false, 0.0, true, 100.0, true), 0.01);
    }

    @Test
    public void integerPointMassesAreExact() {
        final NavigableMap<String, Long> buckets = new TreeMap<>();
        for (int rating = 1; rating <= 5; rating++) {
            buckets.merge(ValueHistograms.numericBucket(rating), 1000L * rating, Long::sum);
        }
        final String dt = XMLSchema.INT.stringValue();
        final ValueHistograms.PredicateHistogram h = new ValueHistograms.PredicateHistogram(Map.of(dt, buckets));
        // rating > 4 matches only 5 (5000).
        assertEquals(5000.0, h.estimateNumeric(dt, true, 4.0, false, null, true), 0.001);
        // rating >= 4 matches 4 (4000) and 5 (5000).
        assertEquals(9000.0, h.estimateNumeric(dt, true, 4.0, true, null, true), 0.001);
        // rating < 3 matches 1 (1000) and 2 (2000).
        assertEquals(3000.0, h.estimateNumeric(dt, true, null, true, 3.0, false), 0.001);
    }

    @Test
    public void dateTimeOneHourWindowEstimate() {
        final long dayStart = 1_700_000_000_000L - (1_700_000_000_000L % 86_400_000L);
        final NavigableMap<String, Long> buckets = new TreeMap<>();
        // 120 events uniformly spread over 1 day -> 5 per hour.
        buckets.put(ValueHistograms.dateTimeBucket(dayStart), 120L);
        final String dt = XMLSchema.DATETIME.stringValue();
        final ValueHistograms.PredicateHistogram h = new ValueHistograms.PredicateHistogram(Map.of(dt, buckets));
        final double est = h.estimateDateTime(dt, dayStart + 3_600_000L, true, dayStart + 7_200_000L, false);
        assertEquals(5.0, est, 0.01);
    }

    @Test
    public void batchSumsAddsAndDeletesAndDropsZeros() {
        final ValueHistograms.Batch batch = new ValueHistograms.Batch();
        final RyaStatement a = new RyaStatement(new RyaIRI("urn:s1"), new RyaIRI("urn:p"),
                new RyaType(XMLSchema.INT, "42"));
        final RyaStatement b = new RyaStatement(new RyaIRI("urn:s2"), new RyaIRI("urn:p"),
                new RyaType(XMLSchema.INT, "42"));
        final RyaStatement c = new RyaStatement(new RyaIRI("urn:s3"), new RyaIRI("urn:p"),
                new RyaType(XMLSchema.INT, "99"));
        batch.add(a, 1);
        batch.add(b, 1);
        batch.add(a, -1);
        batch.add(c, 1);
        batch.add(c, -1); // net zero -> dropped
        final List<RowMutation> out = batch.drain();
        assertTrue(batch.isEmpty());
        assertEquals(1, out.size());
        assertEquals(1, out.get(0).updates().size());
        assertEquals(1L, out.get(0).updates().get(0).delta());
        assertEquals(ValueHistograms.FAMILY, new String(out.get(0).updates().get(0).family(), StandardCharsets.UTF_8));
        assertFalse(new String(out.get(0).updates().get(0).qualifier(), StandardCharsets.UTF_8).contains("\u0000"));
    }

    private static void assertWithin(final long exact, final double estimate, final double relTol, final String label) {
        final double rel = Math.abs(estimate - exact) / Math.max(1.0, exact);
        assertTrue(rel <= relTol, label + ": exact=" + exact + " estimate=" + estimate + " rel=" + rel);
    }
}
