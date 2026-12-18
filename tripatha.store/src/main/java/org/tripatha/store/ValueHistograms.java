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

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.datatypes.XMLDatatypeUtil;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.joda.time.DateTime;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.resolver.impl.DateTimeRyaTypeResolver;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.TableWriter;

/**
 * Per-predicate, per-datatype value histograms kept in the {@code eval} counter table (ARCH.md
 * 20.3.10, O36) so value-range selectivity estimates stay constant-time at 10^12 triples.
 *
 * <p>Each cell is stored in {@code eval} with:
 * <ul>
 *   <li>row = predicate IRI (UTF-8), the same row as {@link DatatypeMarkers};</li>
 *   <li>family = {@value #FAMILY};</li>
 *   <li>qualifier = {@code <datatypeIRI> 0x01 <sortableBucketKey>} (uses {@code 0x01} because HBase
 *       and RocksDB forbid {@code 0x00} inside column qualifiers);</li>
 *   <li>visibility = the statement's visibility label;</li>
 *   <li>value = counter delta (+1 on add, -1 on delete).</li>
 * </ul>
 *
 * <p>Buckets are computed from the stored value alone so deletes recompute the exact same bucket:
 * <ul>
 *   <li><b>Numbers</b> ({@code xsd:int}, {@code xsd:short}, {@code xsd:long}, {@code xsd:integer},
 *       {@code xsd:double}, {@code xsd:float}): top 16 bits of the order-preserving IEEE 754 double
 *       bits (sign + 11-bit exponent + 4-bit mantissa = 16 buckets per octave; {@code -INF},
 *       {@code +INF} and {@code NaN} get dedicated buckets at the ends), formatted as 4 hex digits.</li>
 *   <li><b>Date-times</b> ({@code xsd:dateTime}): UTC epoch day offset by {@code Integer.MIN_VALUE},
 *       formatted as 8 hex digits.</li>
 * </ul>
 */
public final class ValueHistograms {
    /** The eval column family of the histogram cells. */
    public static final String FAMILY = "h";
    /** The ns column family holding the histogram definition when complete for a store. */
    public static final String FLAG_CF = "valueranges.histograms";
    /** The bucket scheme version; changing it requires a backfill. */
    public static final String DEFINITION = "v1:double16,datetime-day";
    /** Separator between datatype IRI and bucket key inside the column qualifier (never 0x00). */
    public static final char SEP = '\u0001';

    static final byte[] FAMILY_BYTES = FAMILY.getBytes(StandardCharsets.UTF_8);

    static final int NEG_INF_BUCKET = 0x000F;
    static final int POS_INF_BUCKET = 0xFFF0;
    static final int NAN_BUCKET = 0xFFF8;
    private static final long MILLIS_PER_DAY = 86_400_000L;
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private ValueHistograms() {
    }

    /** Whether {@code datatype} is one of the 7 XSD datatypes tracked in histograms. */
    public static boolean isTrackedDatatype(final String datatype) {
        return datatype != null && (XMLSchema.INT.stringValue().equals(datatype)
                || XMLSchema.SHORT.stringValue().equals(datatype)
                || XMLSchema.LONG.stringValue().equals(datatype)
                || XMLSchema.INTEGER.stringValue().equals(datatype)
                || XMLSchema.DOUBLE.stringValue().equals(datatype)
                || XMLSchema.FLOAT.stringValue().equals(datatype)
                || XMLSchema.DATETIME.stringValue().equals(datatype));
    }

    /**
     * Computes the histogram qualifier ({@code <datatypeIRI> 0x01 <bucketKey>}) for {@code object},
     * or {@code null} when the object's datatype is not histogrammed or its lexical form is ill-typed.
     */
    public static String qualifier(final RyaType object) {
        if (object == null || object.getDataType() == null || object.getData() == null) {
            return null;
        }
        final String bucket = bucketKey(object.getDataType(), object.getData());
        return bucket == null ? null : object.getDataType().stringValue() + SEP + bucket;
    }

    /** Computes the sortable bucket key for a typed literal, or {@code null} if not tracked or invalid. */
    public static String bucketKey(final IRI datatype, final String data) {
        if (datatype == null || data == null) {
            return null;
        }
        try {
            if (XMLSchema.DOUBLE.equals(datatype)) {
                return numericBucket(XMLDatatypeUtil.parseDouble(data.trim()));
            }
            if (XMLSchema.FLOAT.equals(datatype)) {
                return numericBucket((double) XMLDatatypeUtil.parseFloat(data.trim()));
            }
            if (XMLSchema.INT.equals(datatype) || XMLSchema.SHORT.equals(datatype)) {
                return numericBucket((double) Integer.parseInt(data.trim()));
            }
            if (XMLSchema.LONG.equals(datatype)) {
                return numericBucket((double) Long.parseLong(data.trim()));
            }
            if (XMLSchema.INTEGER.equals(datatype)) {
                return numericBucket(new BigInteger(data.trim()).doubleValue());
            }
            if (XMLSchema.DATETIME.equals(datatype)) {
                final long millis = DateTime.parse(data, DateTimeRyaTypeResolver.XMLDATETIME_PARSER).getMillis();
                return dateTimeBucket(millis);
            }
        } catch (final RuntimeException ignored) {
            return null;
        }
        return null;
    }

    /** Sortable 4-hex-digit bucket key for a numeric value (top 16 bits of sortable IEEE 754 double bits). */
    public static String numericBucket(final double value) {
        final long bits = Double.doubleToLongBits(value == 0.0 ? 0.0 : value);
        final long sortable = bits < 0 ? ~bits : (bits ^ Long.MIN_VALUE);
        return hex4((int) (sortable >>> 48));
    }

    /** Sortable 8-hex-digit bucket key for a UTC timestamp in milliseconds (UTC epoch day). */
    public static String dateTimeBucket(final long millis) {
        final long day = Math.floorDiv(millis, MILLIS_PER_DAY);
        if (day < Integer.MIN_VALUE || day > Integer.MAX_VALUE) {
            return null;
        }
        return hex8((int) day ^ Integer.MIN_VALUE);
    }

    static double bucketLow(final int top16) {
        return fromSortableBits(((long) top16) << 48);
    }

    static double bucketHigh(final int top16) {
        return fromSortableBits((((long) top16) << 48) | 0x0000_FFFF_FFFF_FFFFL);
    }

    private static double fromSortableBits(final long sortable) {
        final long bits = sortable < 0 ? (sortable ^ Long.MIN_VALUE) : ~sortable;
        return Double.longBitsToDouble(bits);
    }

    private static String hex4(final int v) {
        return new String(new char[] {
                HEX[(v >>> 12) & 0xF],
                HEX[(v >>> 8) & 0xF],
                HEX[(v >>> 4) & 0xF],
                HEX[v & 0xF]
        });
    }

    private static String hex8(final int v) {
        return new String(new char[] {
                HEX[(v >>> 28) & 0xF],
                HEX[(v >>> 24) & 0xF],
                HEX[(v >>> 20) & 0xF],
                HEX[(v >>> 16) & 0xF],
                HEX[(v >>> 12) & 0xF],
                HEX[(v >>> 8) & 0xF],
                HEX[(v >>> 4) & 0xF],
                HEX[v & 0xF]
        });
    }

    /** One pending histogram cell: predicate row, qualifier ({@code datatype 0x01 bucket}) and visibility. */
    public record Key(String predicate, String qualifier, String visibility) {
        /** @return the key for {@code stmt}, or {@code null} if its object is not histogrammed */
        public static Key of(final RyaStatement stmt) {
            final String q = ValueHistograms.qualifier(stmt.getObject());
            if (q == null) {
                return null;
            }
            final byte[] cv = stmt.getColumnVisibility();
            return new Key(stmt.getPredicate().getData(), q,
                    cv == null ? "" : new String(cv, StandardCharsets.ISO_8859_1));
        }
    }

    /**
     * Sums histogram deltas in memory for a write call (add or delete) and emits one counter
     * mutation per predicate row. Not thread-safe: use one per writer.
     */
    public static final class Batch {
        private final Map<Key, long[]> counts = new HashMap<>();

        public void add(final RyaStatement stmt, final long delta) {
            final Key key = Key.of(stmt);
            if (key != null) {
                counts.computeIfAbsent(key, k -> new long[1])[0] += delta;
            }
        }

        public int size() {
            return counts.size();
        }

        public boolean isEmpty() {
            return counts.isEmpty();
        }

        void writeTo(final TableWriter writer) {
            final List<RowMutation> mutations = drain();
            if (!mutations.isEmpty()) {
                writer.write(mutations);
            }
        }

        /** @return the pending non-zero deltas grouped by predicate row, clearing the batch */
        public List<RowMutation> drain() {
            if (counts.isEmpty()) {
                return List.of();
            }
            final Map<String, RowMutation> byRow = new HashMap<>();
            for (final Map.Entry<Key, long[]> e : counts.entrySet()) {
                final long sum = e.getValue()[0];
                if (sum == 0) {
                    continue;
                }
                final Key k = e.getKey();
                byRow.computeIfAbsent(k.predicate(), p -> new RowMutation(p.getBytes(StandardCharsets.UTF_8)))
                        .addToCounter(FAMILY_BYTES, k.qualifier().getBytes(StandardCharsets.UTF_8),
                                k.visibility().getBytes(StandardCharsets.ISO_8859_1), sum);
            }
            counts.clear();
            return new ArrayList<>(byRow.values());
        }
    }

    /**
     * Interpolated histogram estimate together with its strict upper bound ({@code maxCells},
     * counting 100 % of every overlapping bucket).
     */
    public record Estimate(double cells, long maxCells) {
    }

    /**
     * The histogram of one predicate, read under a query's visibility labels: maps each datatype
     * IRI to its sorted {@code bucketKey -> positiveCount} map.
     */
    public static final class PredicateHistogram {
        private final Map<String, NavigableMap<String, Long>> byDatatype;

        public PredicateHistogram(final Map<String, NavigableMap<String, Long>> byDatatype) {
            this.byDatatype = byDatatype;
        }

        /** @return all positive bucket counts for {@code datatype}, or empty map */
        public NavigableMap<String, Long> buckets(final String datatype) {
            return byDatatype.getOrDefault(datatype, new TreeMap<>());
        }

        /**
         * Estimates how many statements of {@code datatype} fall in the numeric interval
         * {@code [low, high]} (either bound may be {@code null} for unbounded).
         *
         * @param integerType true for {@code xsd:int}, {@code xsd:short}, {@code xsd:long},
         *        {@code xsd:integer} (spreads each partial bucket over its whole numbers)
         */
        public double estimateNumeric(final String datatype, final boolean integerType, final Double low,
                final boolean lowInclusive, final Double high, final boolean highInclusive) {
            return estimateNumericBounds(datatype, integerType, low, lowInclusive, high, highInclusive).cells();
        }

        /**
         * Estimates how many statements of {@code datatype} fall in the numeric interval
         * {@code [low, high]}, returning both the interpolated estimate and the sum of every
         * overlapping bucket ({@link Estimate#maxCells()}).
         */
        public Estimate estimateNumericBounds(final String datatype, final boolean integerType, final Double low,
                final boolean lowInclusive, final Double high, final boolean highInclusive) {
            final NavigableMap<String, Long> buckets = byDatatype.get(datatype);
            if (buckets == null || buckets.isEmpty()) {
                return new Estimate(0.0, 0L);
            }
            double total = 0.0;
            long max = 0L;
            for (final Map.Entry<String, Long> e : buckets.entrySet()) {
                final long count = e.getValue();
                if (count <= 0) {
                    continue;
                }
                final int code;
                try {
                    code = Integer.parseInt(e.getKey(), 16);
                } catch (final NumberFormatException ignored) {
                    continue;
                }
                final double overlap = numericOverlap(code, integerType, low, lowInclusive, high, highInclusive);
                if (overlap > 0.0) {
                    total += count * overlap;
                    max += count;
                }
            }
            return new Estimate(total, max);
        }

        /**
         * Estimates how many statements of {@code xsd:dateTime} fall in the UTC millisecond
         * interval {@code [lowMs, highMs]} (either bound may be {@code null} for unbounded).
         */
        public double estimateDateTime(final String datatype, final Long lowMs, final boolean lowInclusive,
                final Long highMs, final boolean highInclusive) {
            return estimateDateTimeBounds(datatype, lowMs, lowInclusive, highMs, highInclusive).cells();
        }

        /**
         * Estimates how many statements of {@code xsd:dateTime} fall in {@code [lowMs, highMs]},
         * returning both the interpolated estimate and the sum of every overlapping day bucket.
         */
        public Estimate estimateDateTimeBounds(final String datatype, final Long lowMs, final boolean lowInclusive,
                final Long highMs, final boolean highInclusive) {
            final NavigableMap<String, Long> buckets = byDatatype.get(datatype);
            if (buckets == null || buckets.isEmpty()) {
                return new Estimate(0.0, 0L);
            }
            double total = 0.0;
            long max = 0L;
            for (final Map.Entry<String, Long> e : buckets.entrySet()) {
                final long count = e.getValue();
                if (count <= 0) {
                    continue;
                }
                final long day;
                try {
                    day = (int) (Long.parseLong(e.getKey(), 16) ^ Integer.MIN_VALUE);
                } catch (final NumberFormatException ignored) {
                    continue;
                }
                final double overlap = dateTimeOverlap(day, lowMs, lowInclusive, highMs, highInclusive);
                if (overlap > 0.0) {
                    total += count * overlap;
                    max += count;
                }
            }
            return new Estimate(total, max);
        }
    }

    static double numericOverlap(final int code, final boolean integerType, final Double low,
            final boolean lowInclusive, final Double high, final boolean highInclusive) {
        if (code == NEG_INF_BUCKET) {
            return low == null ? 1.0 : 0.0;
        }
        if (code == POS_INF_BUCKET) {
            return high == null ? 1.0 : 0.0;
        }
        if (code == NAN_BUCKET) {
            // RDF4J's Double.compare puts NaN above every number: kept when there is no upper bound.
            return high == null ? 1.0 : 0.0;
        }
        final double bLo = bucketLow(code);
        final double bHi = bucketHigh(code);
        if (low != null && (low > bHi || (!lowInclusive && low == bHi))) {
            return 0.0;
        }
        if (high != null && (high < bLo || (!highInclusive && high == bLo))) {
            return 0.0;
        }
        final boolean coversLow = low == null || low < bLo || (lowInclusive && low == bLo);
        final boolean coversHigh = high == null || high > bHi || (highInclusive && high == bHi);
        if (coversLow && coversHigh) {
            return 1.0;
        }
        if (integerType) {
            final double intLo = Math.ceil(bLo);
            final double intHi = Math.floor(bHi);
            if (intLo > intHi) {
                return 0.0;
            }
            final double qIntLo = low == null ? intLo
                    : Math.max(intLo, lowInclusive ? Math.ceil(low) : Math.floor(low) + 1.0);
            final double qIntHi = high == null ? intHi
                    : Math.min(intHi, highInclusive ? Math.floor(high) : Math.ceil(high) - 1.0);
            if (qIntLo > qIntHi) {
                return 0.0;
            }
            final double span = intHi - intLo + 1.0;
            final double match = qIntHi - qIntLo + 1.0;
            return Math.min(1.0, Math.max(0.0, match / span));
        }
        final double effLo = low == null ? bLo : Math.max(bLo, low);
        final double effHi = high == null ? bHi : Math.min(bHi, high);
        if (effLo > effHi) {
            return 0.0;
        }
        final double width = bHi - bLo;
        if (width <= 0.0 || !Double.isFinite(width)) {
            return 1.0;
        }
        return Math.min(1.0, Math.max(0.0, (effHi - effLo) / width));
    }

    static double dateTimeOverlap(final long day, final Long lowMs, final boolean lowInclusive, final Long highMs,
            final boolean highInclusive) {
        final long bLo = day * MILLIS_PER_DAY;
        final long bHi = (day + 1L) * MILLIS_PER_DAY;
        final Long qLo = lowMs == null ? null : (lowInclusive ? lowMs : lowMs + 1L);
        final Long qHi = highMs == null ? null : (highInclusive ? highMs : highMs - 1L);
        if (qLo != null && qLo >= bHi) {
            return 0.0;
        }
        if (qHi != null && qHi < bLo) {
            return 0.0;
        }
        if ((qLo == null || qLo <= bLo) && (qHi == null || qHi >= bHi - 1L)) {
            return 1.0;
        }
        final long effLo = qLo == null ? bLo : Math.max(bLo, qLo);
        final long effHi = qHi == null ? bHi : Math.min(bHi, qHi + 1L);
        return effLo >= effHi ? 0.0 : Math.min(1.0, (double) (effHi - effLo) / (double) MILLIS_PER_DAY);
    }
}
