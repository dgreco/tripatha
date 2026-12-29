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
package org.tripatha.loader;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.SortedSet;

import org.apache.hadoop.io.Text;

import org.tripatha.store.spi.RowMutation;
import org.junit.jupiter.api.Test;

import org.tripatha.store.EvalStatsMutations;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.RyaTableMutationsFactory;
import org.tripatha.api.RdfCloudTripleStoreConstants.TABLE_LAYOUT;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.resolver.RyaTripleContext;
import org.tripatha.loader.gen.EntityGenerator;
import org.tripatha.loader.gen.GenConfig;

class SplitPlannerTest {

    private static byte[] b(final String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void aTableIsSplitForItsSizeOnDiskWithAFloorPerServer() {
        final Map<String, List<byte[]>> rows = new java.util.LinkedHashMap<>();
        rows.put("t_spo", List.of());
        rows.put("t_geo", List.of());
        rows.put("t_text", List.of());
        // 1,000 sampled entities wrote 70 MB to spo: 70 KB each, 10 KB on disk at a compression of 7.
        final SplitPlanner.Sample sample = new SplitPlanner.Sample(rows,
                Map.of("t_spo", 70_000_000L, "t_geo", 0L, "t_text", 7_000L), 1_000);
        final long gib = 1L << 30;
        // 10M entities: about 100 GB of spo, so 10 tablets of 10 GB.
        final Map<String, Integer> splits = SplitPlanner.splitsBySize(sample, 10_000_000, 7, 10 * gib, 3, "t_geo");
        assertEquals(9, splits.get("t_spo"));
        assertEquals(3, splits.get("t_text"), "a small table gets the floor");
        assertEquals(1, splits.get("t_geo"), "geo gets half the floor, as before");
        assertEquals(1, SplitPlanner.splitsBySize(sample, 10_000_000, 7, 100 * gib, 1, "t_geo").get("t_spo"));
    }

    @Test
    void aTrillionTriplesPlanAboutTheTabletsOfTheSizingModel() {
        final LoaderOptions o = LoaderOptions.parse(new String[] {"prepare", "--table-prefix", "t_", "--triples", "1T"}, Map.of());
        assertEquals(1e12, o.genConfig().entities() * LoaderOptions.triplesPerEntity(o.genConfig()), 1e10);
        final StoreRdfConfiguration conf = o.rdfConf();
        final SplitPlanner.Sample sample = SplitPlanner.sample(new EntityGenerator(o.genConfig()), conf, o.statsOnes(), 5_000);
        final Map<String, Integer> splits = SplitPlanner.splitsBySize(sample, o.genConfig().entities(), o.compression(),
                o.tabletSize(), 0, conf.getTableLayoutStrategy().getGeo());
        // ARCH.md 20.6.3: about 21 B per triple on disk for each statement table, so about 2,100 tablets of 10 GB.
        for (final String t : List.of("t_spo", "t_po", "t_osp")) {
            assertTrue(splits.get(t) > 1_200 && splits.get(t) < 3_000, t + ": " + splits.get(t));
        }
    }

    @Test
    void separatorIsTheShortestPrefixAfterThePreviousRow() {
        assertArrayEquals(b("ab"), SplitPlanner.separator(b("aa"), b("abc")));
        assertArrayEquals(b("b"), SplitPlanner.separator(b("a"), b("b")));
        assertArrayEquals(b("ab"), SplitPlanner.separator(b("a"), b("ab")));
        assertArrayEquals(b("abc"), SplitPlanner.separator(b("abc"), b("abc")));
    }

    @Test
    void quantilesFallBetweenNeighbouringRows() {
        final Random random = new Random(3);
        for (int round = 0; round < 50; round++) {
            final List<byte[]> rows = new ArrayList<>();
            final int n = 2 + random.nextInt(500);
            for (int i = 0; i < n; i++) {
                final byte[] row = new byte[1 + random.nextInt(6)];
                for (int j = 0; j < row.length; j++) {
                    row[j] = (byte) random.nextInt(4); // few symbols: many shared prefixes and duplicates
                }
                rows.add(row);
            }
            final int wanted = 1 + random.nextInt(20);
            final SortedSet<Text> points = SplitPlanner.quantiles(rows, wanted);
            assertTrue(points.size() <= wanted);
            final byte[][] sorted = rows.toArray(new byte[0][]);
            Arrays.sort(sorted, Arrays::compareUnsigned);
            for (final Text p : points) {
                final byte[] point = Arrays.copyOf(p.getBytes(), p.getLength());
                // Some row sorts before the point and the point is a prefix of (or equal to) a row: a useful split.
                assertTrue(Arrays.compareUnsigned(sorted[0], point) < 0 || Arrays.equals(sorted[0], point));
                assertTrue(Arrays.stream(sorted).anyMatch(r -> Arrays.compareUnsigned(r, point) >= 0
                        && Arrays.equals(Arrays.copyOf(r, Math.min(r.length, point.length)), point)));
            }
        }
    }

    @Test
    void planSplitsEveryTableAndBalancesTheMainOnes() {
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix("t_");
        conf.setTextIndex(true);
        conf.setGeoIndex(true);
        final EntityGenerator generator = new EntityGenerator(GenConfig.defaults(42, 1_000_000));
        final int splits = 15;
        final Map<String, SortedSet<Text>> plan = SplitPlanner.plan(generator, conf, splits, EvalStatsMutations.CounterPolicy.SKIP_SUBJECT_ONES);
        assertEquals(List.of("t_spo", "t_po", "t_osp", "t_eval", "t_text", "t_geo"), List.copyOf(plan.keySet()));
        assertEquals(splits, plan.get("t_spo").size());
        assertTrue(plan.get("t_geo").size() <= splits / 2);

        // Rows of other entities than the planner sampled spread evenly over the planned tablets.
        final RyaTableMutationsFactory factory = new RyaTableMutationsFactory(RyaTripleContext.getInstance(conf));
        for (final TABLE_LAYOUT layout : List.of(TABLE_LAYOUT.SPO, TABLE_LAYOUT.PO, TABLE_LAYOUT.OSP)) {
            final String table = "t_" + layout.name().toLowerCase(java.util.Locale.ROOT);
            final List<Text> points = List.copyOf(plan.get(table));
            final int[] perTablet = new int[points.size() + 1];
            int total = 0;
            for (long e = 500_000; e < 505_000; e++) {
                for (final RyaStatement st : generator.generate(e)) {
                    final RowMutation m;
                    try {
                        m = factory.serialize(st).get(layout);
                    } catch (final Exception ex) {
                        throw new IllegalStateException(ex);
                    }
                    perTablet[tablet(points, new Text(m.row()))]++;
                    total++;
                }
            }
            final double fair = (double) total / perTablet.length;
            for (int t = 0; t < perTablet.length; t++) {
                assertTrue(perTablet[t] < 2.5 * fair, table + " tablet " + t + " holds " + perTablet[t] + " of " + total
                        + " rows: " + Arrays.toString(perTablet));
            }
        }
    }

    @Test
    void hotPredicatesInPoGetInternalSplits() {
        final List<byte[]> poRows = new ArrayList<>();
        // 2% hotA (rows 0..199) and 2% hotB (rows 200..399) both fall before the first 1/17 quantile (~589),
        // so neither gets a global split; 95.8% huge gets all global splits; 0.2% tiny stays below 1%.
        for (int i = 0; i < 200; i++) {
            poRows.add(b(String.format("urn:hotA\u0000obj%05d\u0000s%05d", i, i)));
            poRows.add(b(String.format("urn:hotB\u0000obj%05d\u0000s%05d", i, i)));
        }
        for (int i = 0; i < 9580; i++) {
            poRows.add(b(String.format("urn:huge\u0000obj%05d\u0000s%05d", i, i)));
        }
        for (int i = 0; i < 20; i++) {
            poRows.add(b(String.format("urn:tiny\u0000obj%05d\u0000s%05d", i, i)));
        }
        final int baseSplits = 16;
        SortedSet<Text> points = SplitPlanner.quantiles(poRows, baseSplits);
        final int before = points.size();
        assertEquals(0, countInternalSplits(points, "urn:hotA"));
        assertEquals(0, countInternalSplits(points, "urn:hotB"));
        final int hugeBefore = countInternalSplits(points, "urn:huge");
        assertTrue(hugeBefore > 0);
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix("t_");
        points = SplitPlanner.tableSplits(conf, "t_po", poRows, baseSplits);
        assertTrue(points.size() > before, "expected internal splits for hot predicates");
        assertTrue(points.size() <= before + Math.max(4, baseSplits / 2), "extra splits must respect budget");
        assertEquals(2, countInternalSplits(points, "urn:hotA"), "hotA should get min(3, 16/8)=2 internal splits");
        assertEquals(2, countInternalSplits(points, "urn:hotB"), "hotB should get min(3, 16/8)=2 internal splits");
        assertEquals(hugeBefore, countInternalSplits(points, "urn:huge"), "already-split predicate is untouched");
        assertEquals(0, countInternalSplits(points, "urn:tiny"), "tiny (<1%) must not be sub-split");
    }

    @Test
    void textSplitsGroupByTermAndPredicateAndRespectTheBudget() {
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix("t_");
        final List<byte[]> rows = new ArrayList<>();
        for (int i = 0; i < 10_000; i++) {
            // The first four hot groups compete for two extra splits each. The two
            // smaller groups sharing the word "a" are individually below 0.5%.
            final String pair = i < 40 ? "a\0p" : i < 80 ? "a\0q" : i < 400 ? "b\0p" + i % 4
                    : i < 460 ? "c\0p" : "z\0p";
            rows.add(b(pair + "\0s" + i));
        }
        final SortedSet<Text> plan = SplitPlanner.tableSplits(conf, "t_text", rows, 16);
        assertEquals(24, plan.size());
        assertEquals(0, countInternalSplits(plan, "a"));
        assertEquals(0, countInternalSplits(plan, "c"));
        for (int i = 0; i < 4; i++) {
            assertEquals(2, countInternalSplits(plan, "b\0p" + i));
        }
        assertEquals(SplitPlanner.quantiles(rows, 3), SplitPlanner.tableSplits(conf, "t_text", rows, 3));
        assertEquals(SplitPlanner.quantiles(rows, 16), SplitPlanner.tableSplits(conf, "t_spo", rows, 16));
        conf.setPrefixRowsWithHash(true);
        assertEquals(SplitPlanner.quantiles(rows, 16), SplitPlanner.tableSplits(conf, "t_text", rows, 16));
    }

    private static int countInternalSplits(final SortedSet<Text> points, final String predicate) {
        final byte[] start = b(predicate + "\u0000");
        final byte[] stop = b(predicate + "\u0001");
        int count = 0;
        for (final Text p : points) {
            final byte[] pb = Arrays.copyOf(p.getBytes(), p.getLength());
            if (Arrays.compareUnsigned(pb, start) > 0 && Arrays.compareUnsigned(pb, stop) < 0) {
                count++;
            }
        }
        return count;
    }

    /** The tablet a row lands in: tablet i holds rows in (split[i-1], split[i]]. */
    private static int tablet(final List<Text> splits, final Text row) {
        int t = 0;
        while (t < splits.size() && row.compareTo(splits.get(t)) > 0) {
            t++;
        }
        return t;
    }
}
