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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.SortedSet;
import java.util.TreeSet;

import org.apache.hadoop.io.Text;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.EvalStatsMutations;
import org.tripatha.store.RyaTableMutationsFactory;
import org.tripatha.store.spi.BulkImport;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.index.GeoIndex;
import org.tripatha.store.index.SecondaryIndex;
import org.tripatha.store.index.TextIndex;
import org.tripatha.api.RdfCloudTripleStoreConstants.TABLE_LAYOUT;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.layout.TableLayoutStrategy;
import org.tripatha.api.resolver.RyaTripleContext;
import org.tripatha.loader.gen.EntityGenerator;
import org.tripatha.loader.gen.SplitMix64;

/**
 * Pre-splits the tables before a load, so writes spread over every tablet server from the start
 * instead of hitting one tablet per table until Accumulo splits it at about 1 GB.
 * <p>
 * Split points are quantiles of the rows a random sample of entities would write, computed with
 * the same code as the store (so they follow the real key distribution of every table), each
 * shortened to the shortest prefix that still separates it from the row before.
 */
public final class SplitPlanner {
    private static final Logger log = LoggerFactory.getLogger(SplitPlanner.class);
    private static final long SPLIT_SALT = 0x5EED_5917L;
    /** Minimum share of {@code po} rows for a predicate to qualify for hot-predicate sub-splitting. */
    static final double HOT_PREDICATE_SHARE = 0.01;
    /** Text postings are more numerous than triples and spread over a larger vocabulary. */
    static final double HOT_TERM_SHARE = 0.005;
    /** Maximum internal splits per hot prefix (up to four tablets). */
    static final int HOT_MAX_SPLITS = 3;

    private SplitPlanner() {
    }

    /**
     * Split points per table name, the same number for every table but {@code geo}, which gets
     * half. Tables that get none are left out.
     *
     * @param counters the counters the load will write, so {@code eval}'s split points follow its rows
     */
    public static Map<String, SortedSet<Text>> plan(final EntityGenerator generator, final StoreRdfConfiguration conf,
            final int splits, final EvalStatsMutations.CounterPolicy counters) {
        final TableLayoutStrategy tables = conf.getTableLayoutStrategy();
        final Map<String, Integer> each = new LinkedHashMap<>();
        for (final String t : dataTables(tables)) {
            each.put(t, t.equals(tables.getGeo()) ? splits / 2 : splits);
        }
        return plan(generator, conf, each, counters);
    }

    /**
     * Split points per table name, as many for each table as {@code splits} asks. Tables that get
     * none are left out.
     */
    public static Map<String, SortedSet<Text>> plan(final EntityGenerator generator, final StoreRdfConfiguration conf,
            final Map<String, Integer> splits, final EvalStatsMutations.CounterPolicy counters) {
        final int most = splits.values().stream().mapToInt(Integer::intValue).max().orElse(0);
        final long n = generator.config().entities();
        final int entities = (int) Math.min(n, Math.max(5_000, Math.min(50_000, 300L * (most + 1))));
        final Sample sample = sample(generator, conf, counters, entities);
        final Map<String, SortedSet<Text>> plan = new LinkedHashMap<>();
        for (final Map.Entry<String, List<byte[]>> e : sample.rows().entrySet()) {
            final int wanted = splits.getOrDefault(e.getKey(), 0);
            final SortedSet<Text> points = tableSplits(conf, e.getKey(), e.getValue(), wanted);
            if (!points.isEmpty()) {
                plan.put(e.getKey(), points);
            }
        }
        return plan;
    }

    /** Shared tablet boundaries for generated loads and Spark file input. File cuts use plain quantiles. */
    public static SortedSet<Text> tableSplits(final StoreRdfConfiguration conf, final String table,
            final List<byte[]> rows, final int wanted) {
        final TableLayoutStrategy tables = conf.getTableLayoutStrategy();
        final boolean text = table.equals(tables.getText());
        if (wanted < 4 || Boolean.TRUE.equals(conf.isPrefixRowsWithHash()) || !(text || table.equals(tables.getPo()))) {
            return quantiles(rows, wanted);
        }
        final List<byte[]> sorted = new ArrayList<>(rows);
        sorted.sort(Arrays::compareUnsigned);
        final NavigableSet<Text> points = sortedQuantiles(sorted, wanted);
        final int minRows = Math.max(4, (int) Math.ceil(rows.size() * (text ? HOT_TERM_SHARE : HOT_PREDICATE_SHARE)));
        // Equal prefixes are contiguous. Retain only qualifying runs, even with millions of distinct words.
        final List<List<byte[]>> hot = new ArrayList<>();
        for (int i = 0; i < sorted.size();) {
            final byte[] first = sorted.get(i++);
            final int length = prefixLength(first, text ? 2 : 1);
            if (length == 0) {
                continue;
            }
            final int start = i - 1;
            while (i < sorted.size() && startsWith(sorted.get(i), first, length)) {
                i++;
            }
            if (i - start >= minRows && !Arrays.equals(first, sorted.get(i - 1))
                    && !hasInternalSplit(points, Arrays.copyOf(first, length))) {
                hot.add(sorted.subList(start, i));
            }
        }
        hot.sort((a, b) -> Integer.compare(b.size(), a.size()));
        final int perPrefix = Math.min(HOT_MAX_SPLITS, Math.max(1, wanted / 8));
        int budget = Math.max(4, wanted / 2);
        for (final List<byte[]> group : hot) {
            if (budget <= 0) {
                break;
            }
            final SortedSet<Text> sub = sortedQuantiles(group, Math.min(perPrefix, budget));
            points.addAll(sub);
            budget -= sub.size();
        }
        return points;
    }

    private static int prefixLength(final byte[] row, int separators) {
        for (int i = 0; i < row.length; i++) {
            if (row[i] == 0 && --separators == 0) {
                return i + 1;
            }
        }
        return 0;
    }

    private static boolean startsWith(final byte[] row, final byte[] prefix, final int length) {
        return row.length >= length && Arrays.equals(row, 0, length, prefix, 0, length);
    }

    static boolean hasInternalSplit(final NavigableSet<Text> points, final byte[] prefix) {
        final Text next = points.higher(new Text(prefix));
        return next != null && next.getLength() > prefix.length && startsWith(next.getBytes(), prefix, prefix.length);
    }

    static long sampleEntity(final EntityGenerator generator, final int sample, final int k) {
        final long n = generator.config().entities();
        final long seed = generator.config().seed() ^ SPLIT_SALT;
        // A stride would alias with the class layout (1000 interleaved slots).
        return sample == n ? k : Long.remainderUnsigned(SplitMix64.mix64(seed ^ k), n);
    }

    /**
     * The rows a sample of entities writes to each table, and the bytes of their cells (row,
     * column, label, timestamp and value, uncompressed).
     *
     * @param entities sampled entities: every one when the dataset has no more, otherwise drawn at random
     */
    public record Sample(Map<String, List<byte[]>> rows, Map<String, Long> bytes, long entities) {
        /** A table's estimated size on disk for the whole dataset: its sampled bytes, scaled, over the compression ratio. */
        public double diskBytes(final String table, final long datasetEntities, final double compression) {
            return bytes.getOrDefault(table, 0L) / (double) entities * datasetEntities / compression;
        }
    }

    public static Sample sample(final EntityGenerator generator, final StoreRdfConfiguration conf,
            final EvalStatsMutations.CounterPolicy counters, final int entities) {
        final TableLayoutStrategy tables = conf.getTableLayoutStrategy();
        final RyaTableMutationsFactory factory = new RyaTableMutationsFactory(RyaTripleContext.getInstance(conf));
        final SecondaryIndex text = conf.isTextIndex() ? new TextIndex(conf.getTextIndexPredicates()) : null;
        final SecondaryIndex geo = conf.isGeoIndex() ? new GeoIndex() : null;
        final Map<String, List<byte[]>> rows = new LinkedHashMap<>();
        final Map<String, long[]> bytes = new LinkedHashMap<>();
        for (final String t : dataTables(tables)) {
            rows.put(t, new ArrayList<>());
            bytes.put(t, new long[1]);
        }
        final long n = generator.config().entities();
        final int sample = (int) Math.min(n, entities);
        try {
            for (int k = 0; k < sample; k++) {
                final List<RyaStatement> statements = generator.generate(sampleEntity(generator, sample, k));
                final EvalStatsMutations.CounterBatch counts = new EvalStatsMutations.CounterBatch();
                for (final RyaStatement st : statements) {
                    final Map<TABLE_LAYOUT, RowMutation> m = factory.serialize(st);
                    add(rows, bytes, tables.getSpo(), List.of(m.get(TABLE_LAYOUT.SPO)));
                    add(rows, bytes, tables.getPo(), List.of(m.get(TABLE_LAYOUT.PO)));
                    add(rows, bytes, tables.getOsp(), List.of(m.get(TABLE_LAYOUT.OSP)));
                    if (text != null) {
                        add(rows, bytes, tables.getText(), text.puts(st));
                    }
                    if (geo != null) {
                        add(rows, bytes, tables.getGeo(), geo.puts(st));
                    }
                    counts.add(st, 1);
                }
                if (conf.isMaintainStats()) {
                    // Per entity, like a load's blocks: the entity's subject counters are final. Counters of
                    // values that repeat across entities are counted once per entity, so eval's size is an
                    // upper bound.
                    add(rows, bytes, tables.getEval(), counts.drain(counters));
                }
            }
        } catch (final Exception e) {
            throw new IllegalStateException("could not compute split points", e);
        }
        final Map<String, Long> totals = new LinkedHashMap<>();
        bytes.forEach((t, b) -> totals.put(t, b[0]));
        return new Sample(rows, totals, sample);
    }

    /**
     * Splits per table for tablets or regions of {@code tabletSize} bytes on disk, at least
     * {@code minimum} ({@code geo} half that): each table's estimated size over the target size,
     * minus one.
     */
    public static Map<String, Integer> splitsBySize(final Sample sample, final long datasetEntities, final double compression,
            final long tabletSize, final int minimum, final String geoTable) {
        final Map<String, Integer> splits = new LinkedHashMap<>();
        for (final String t : sample.rows().keySet()) {
            final double disk = sample.diskBytes(t, datasetEntities, compression);
            final long bySize = Math.max(0, (long) Math.ceil(disk / tabletSize) - 1);
            final int floor = t.equals(geoTable) ? minimum / 2 : minimum;
            splits.put(t, (int) Math.min(Integer.MAX_VALUE, Math.max(floor, bySize)));
        }
        return splits;
    }

    private static List<String> dataTables(final TableLayoutStrategy tables) {
        return List.of(tables.getSpo(), tables.getPo(), tables.getOsp(), tables.getEval(), tables.getText(), tables.getGeo());
    }

    private static void add(final Map<String, List<byte[]>> rows, final Map<String, long[]> bytes, final String table,
            final Collection<RowMutation> mutations) {
        addRows(rows.get(table), mutations);
        long b = 0;
        for (final RowMutation m : mutations) {
            for (final RowMutation.Update u : m.updates()) {
                b += m.row().length + length(u.family()) + length(u.qualifier()) + length(u.visibility()) + Long.BYTES
                        + (u.value() == null ? Long.BYTES : u.value().length);
            }
        }
        bytes.get(table)[0] += b;
    }

    private static int length(final byte[] b) {
        return b == null ? 0 : b.length;
    }

    private static void addRows(final List<byte[]> out, final Collection<RowMutation> mutations) {
        for (final RowMutation m : mutations) {
            out.add(m.row());
        }
    }

    /** Up to {@code n} distinct split points at the quantiles of the rows. */
    public static SortedSet<Text> quantiles(final List<byte[]> rows, final int n) {
        if (n <= 0 || rows.size() < 2) {
            return new TreeSet<>();
        }
        final List<byte[]> sorted = new ArrayList<>(rows);
        sorted.sort(Arrays::compareUnsigned);
        return sortedQuantiles(sorted, n);
    }

    private static NavigableSet<Text> sortedQuantiles(final List<byte[]> sorted, final int n) {
        final NavigableSet<Text> points = new TreeSet<>();
        final int count = Math.min(n, sorted.size() - 1);
        for (int j = 1; j <= count; j++) {
            final int i = (int) ((long) j * sorted.size() / (count + 1L));
            if (i > 0) {
                points.add(new Text(separator(sorted.get(i - 1), sorted.get(i))));
            }
        }
        return points;
    }

    /** The shortest prefix of {@code row} that sorts after {@code previous} (the row itself if they are equal). */
    static byte[] separator(final byte[] previous, final byte[] row) {
        final int common = Arrays.mismatch(previous, row);
        if (common < 0 || common >= row.length) {
            return row;
        }
        return Arrays.copyOf(row, common + 1);
    }

    /**
     * The split points that give each of the entity index's shards a tablet or region of its own
     * (a shard is one row). Where a split point ends its tablet (Accumulo), they are the shard rows
     * but the last; where it starts one (HBase), the shard rows but the first.
     */
    public static SortedSet<byte[]> shardSplits(final Store store, final List<byte[]> shardRows) {
        final List<byte[]> rows = new ArrayList<>(shardRows);
        rows.sort(Arrays::compareUnsigned);
        final SortedSet<byte[]> points = new TreeSet<>(Arrays::compareUnsigned);
        if (rows.size() > 1) {
            final boolean endsTablet = store.bulk().map(BulkImport::splitPointEndsTablet).orElse(false);
            points.addAll(endsTablet ? rows.subList(0, rows.size() - 1) : rows.subList(1, rows.size()));
        }
        return points;
    }

    /** Adds the planned splits to tables that have fewer than planned. */
    public static void apply(final Store store, final Map<String, SortedSet<Text>> plan) throws Exception {
        for (final Map.Entry<String, SortedSet<Text>> e : plan.entrySet()) {
            final String table = e.getKey();
            if (!store.tables().exists(table)) {
                continue;
            }
            final int existing = store.tables().splitCount(table);
            if (existing >= e.getValue().size()) {
                log.info("{}: already has {} splits", table, existing);
                continue;
            }
            final SortedSet<byte[]> points = new java.util.TreeSet<>(Arrays::compareUnsigned);
            for (final Text t : e.getValue()) {
                points.add(Arrays.copyOf(t.getBytes(), t.getLength()));
            }
            store.tables().addSplits(table, points);
            log.info("{}: added {} splits", table, e.getValue().size());
        }
    }
}
