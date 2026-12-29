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

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.NavigableSet;
import java.util.TreeSet;

import org.apache.hadoop.io.Text;
import org.tripatha.api.RdfCloudTripleStoreConstants.TABLE_LAYOUT;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.resolver.RyaTripleContext;
import org.tripatha.loader.gen.EntityGenerator;
import org.tripatha.store.RyaTableMutationsFactory;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.index.IndexKeys;
import org.tripatha.store.index.TextIndex;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.Store;

/** Plan a bounded change to one unsplit range of a prepared, generated Accumulo store. */
final class HotSplit {
    private HotSplit() {
    }

    static void run(final Store store, final LoaderOptions o, final PrintStream out) throws Exception {
        StoreCheck.forLoad(store, o);
        final StoreRdfConfiguration conf = o.rdfConf();
        final String predicate = o.hotPredicate();
        final String term = o.hotTerm();
        final String table = term == null ? conf.getTableLayoutStrategy().getPo() : conf.getTableLayoutStrategy().getText();
        final KeyRange range = term == null ? KeyRange.prefix((predicate + "\0").getBytes(StandardCharsets.UTF_8))
                : IndexKeys.termRange(term, predicate);
        out.printf("%s predicate=%s term=%s%n", table, predicate, term == null ? "-" : term);
        if (alreadySplit(store, table, range)) {
            out.println("Range already split. No changes.");
            return;
        }

        final EntityGenerator generator = new EntityGenerator(o.genConfig());
        final long entities = generator.config().entities();
        final int n = entities <= 40_000 ? (int) entities : 20_000;
        final List<byte[]> rows = sample(generator, conf, predicate, term, n, 0);
        if (rows.size() < 32) {
            throw new IllegalArgumentException("Only " + rows.size() + " sampled rows in range. Need at least 32.");
        }
        final int wanted = o.given("splits") ? o.splits() : SplitPlanner.HOT_MAX_SPLITS;
        final NavigableSet<byte[]> cuts = new TreeSet<>(Arrays::compareUnsigned);
        for (final Text split : SplitPlanner.quantiles(rows, wanted)) {
            final byte[] key = split.copyBytes();
            if (!range.containsRow(key) || key.length <= range.prefix().length) {
                throw new IllegalStateException("Split outside the requested range");
            }
            cuts.add(key);
        }
        // On larger stores evaluate boundaries against the next set of random draws.
        final List<byte[]> check = n == entities ? rows : sample(generator, conf, predicate, term, n, n);
        // In Accumulo a split row belongs to the tablet on its left.
        final int[] sizes = new int[cuts.size() + 1];
        for (final byte[] row : check) {
            sizes[cuts.headSet(row, false).size()]++;
        }
        if (cuts.isEmpty() || Arrays.stream(sizes).min().orElseThrow() == 0) {
            throw new IllegalArgumentException("Insufficient distinct rows for balanced splits");
        }
        out.printf("Planning rows: %d. Proposed splits: %d. %s rows: %d in one tablet, projected %s%n",
                rows.size(), cuts.size(), n == entities ? "Generated" : "Validation", check.size(), Arrays.toString(sizes));
        cuts.forEach(cut -> out.println("  " + HexFormat.of().formatHex(cut)));
        if (!o.given("confirm")) {
            out.println("Preview only. To apply, repeat with --confirm " + o.tablePrefix());
        } else if (alreadySplit(store, table, range)) {
            out.println("Range split during planning. No changes.");
        } else {
            store.tables().addSplits(table, cuts);
            out.printf("Added %d splits to %s%n", cuts.size(), table);
        }
    }

    private static boolean alreadySplit(final Store store, final String table, final KeyRange range) {
        final NavigableSet<Text> existing = new TreeSet<>();
        final int count = store.tables().splitCount(table);
        store.tables().splitRows(table, count + 1).forEach(row -> existing.add(new Text(row)));
        if (existing.size() != count) {
            throw new IllegalStateException("Could not read consistent split metadata for " + table);
        }
        return SplitPlanner.hasInternalSplit(existing, range.prefix());
    }

    /** Regenerate only matching keys. No live posting lists or statement ranges are scanned. */
    private static List<byte[]> sample(final EntityGenerator generator, final StoreRdfConfiguration conf,
            final String predicate, final String term, final int n, final int offset) throws IOException {
        final RyaTableMutationsFactory factory = new RyaTableMutationsFactory(RyaTripleContext.getInstance(conf));
        final TextIndex text = new TextIndex(conf.getTextIndexPredicates());
        final List<byte[]> rows = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            for (final RyaStatement st : generator.generate(SplitPlanner.sampleEntity(generator, n, offset + i))) {
                if (!predicate.equals(st.getPredicate().getData())) {
                    continue;
                }
                if (term == null) {
                    rows.add(factory.serialize(st).get(TABLE_LAYOUT.PO).row());
                } else if (text.terms(st).contains(term)) {
                    rows.add(IndexKeys.row(term, IndexKeys.docKey(st)).getBytes(StandardCharsets.UTF_8));
                }
            }
        }
        return rows;
    }
}
