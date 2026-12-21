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
package org.tripatha.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.layout.TableLayoutStrategy;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.bulk.FastNTriplesParser;
import org.tripatha.store.index.IndexType;
import org.tripatha.store.index.IndexVerifier;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;

/**
 * Verifies that {@link RocksBulkFileLoader} produces exact cell-for-cell parity with
 * {@link RyaStoreDAO} across {@code spo}, {@code po}, {@code osp}, {@code entity}, {@code graphs},
 * datatype markers, value histograms, and {@code eval} counters.
 */
class RocksBulkFileLoaderTest {
    @TempDir
    Path tempDir;

    @Test
    void matchesRyaStoreDaoAcrossAllTablesAndIndexes() throws Exception {
        final StringBuilder nq = new StringBuilder();
        for (int i = 0; i < 400; i++) {
            final String s = "<urn:entity:" + i + ">";
            nq.append(s).append(" <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:TypeA> .\n");
            nq.append(s).append(" <urn:score> \"").append(i * 10)
                    .append("\"^^<http://www.w3.org/2001/XMLSchema#integer> .\n");
            nq.append(s).append(" <urn:created> \"2026-01-01T00:00:00+02:00\"^^<http://www.w3.org/2001/XMLSchema#dateTime> <urn:g1> .\n");
            nq.append(s).append(" <urn:label> \"item-").append(i).append("\"@en--ltr <urn:g2> .\n");
            nq.append(s).append(" <urn:ctrl> \"a\\u0000b\" .\n");
        }
        // Duplicate statement to verify deduplication in SST output.
        nq.append("<urn:entity:0> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:TypeA> .\n");
        // Singleton rdf:type class: its po counter must be retained for GraphSizes.classSizes().
        nq.append("<urn:entity:0> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:UniqueClass> .\n");

        final Path gzFile = tempDir.resolve("sample.nq.gz");
        try (OutputStream out = new GZIPOutputStream(Files.newOutputStream(gzFile))) {
            out.write(nq.toString().getBytes(StandardCharsets.UTF_8));
        }

        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix("t_");
        conf.setEntityIndex(true);
        conf.setEntityIndexShards(8);
        conf.setMaintainStats(true);
        conf.setUseStats(true);

        // 1. Load via online RyaStoreDAO (reference)
        final Path onlineDir = tempDir.resolve("online");
        try (RocksStore onlineStore = RocksStore.open(onlineDir)) {
            final RyaStoreDAO dao = new RyaStoreDAO(onlineStore, new StoreRdfConfiguration(conf));
            dao.init();
            final List<RyaStatement> all = new ArrayList<>();
            FastNTriplesParser.parseChunk(nq.toString().getBytes(StandardCharsets.UTF_8), null, false,
                    "PUBLIC".getBytes(StandardCharsets.UTF_8), null, all::add);
            dao.add(all.iterator());
            dao.flush();
            dao.destroy();

            // 2. Load via RocksBulkFileLoader (under test)
            final Path bulkDir = tempDir.resolve("bulk");
            try (RocksStore bulkStore = RocksStore.open(bulkDir)) {
                final RocksBulkFileLoader.LoadStats stats = RocksBulkFileLoader.load(
                        bulkStore, new StoreRdfConfiguration(conf), gzFile, null, false, "PUBLIC", 4, null);
                assertEquals(2002L, stats.statements());

                final TableLayoutStrategy t = conf.getTableLayoutStrategy();
                for (final String table : List.of(t.getSpo(), t.getPo(), t.getOsp(), t.getEntity(), t.getGraphs())) {
                    assertEquals(keysOf(onlineStore, table), keysOf(bulkStore, table),
                            "Exact key parity mismatch in table " + table);
                }

                // Entity index verifier must report zero mismatches on the bulk-loaded store.
                final IndexVerifier.Report check = IndexVerifier.verify(bulkStore, conf, IndexType.ENTITY);
                assertTrue(check.isClean(), () -> "Entity index mismatch: " + check);

                // Eval table: datatype markers ('t'), value histograms ('h'), and counters match semantically.
                final Map<String, Long> onlineEval = evalMap(onlineStore, t.getEval());
                final Map<String, Long> bulkEval = evalMap(bulkStore, t.getEval());
                for (final Map.Entry<String, Long> e : onlineEval.entrySet()) {
                    final String k = e.getKey();
                    final long expected = e.getValue();
                    final long actual = bulkEval.getOrDefault(k, 1L);
                    if (k.contains("|t|") || k.contains("|h|")) {
                        assertTrue(bulkEval.containsKey(k), "Missing marker/histogram key: " + k);
                        if (k.contains("|h|")) {
                            assertEquals(expected, bulkEval.get(k), "Histogram mismatch for " + k);
                        }
                    } else {
                        assertEquals(expected, actual, "Counter mismatch for " + k);
                    }
                }
                // Singleton rdf:type po counter MUST be retained (GraphSizes scans po for rdf:type classes).
                assertEquals(1L,
                        bulkEval.get("http://www.w3.org/1999/02/22-rdf-syntax-ns#type\u0000urn:UniqueClass|po||PUBLIC"),
                        "Singleton rdf:type po counter must be kept for GraphSizes.classSizes");
                // Non-rdf:type singleton o and po counters are omitted (missing eval counter reads as 1).
                assertFalse(bulkEval.containsKey("urn:label\u0000item-0|po||PUBLIC"),
                        "Non-rdf:type singleton po counter should be omitted");
                assertFalse(bulkEval.containsKey("item-0|o||PUBLIC"),
                        "Singleton o counter should be omitted");
            }
        }
    }

    private static List<String> keysOf(final RocksStore store, final String table) {
        final List<String> keys = new ArrayList<>();
        try (CellScanner cells = store.scan(table, KeyRange.all(), ScanSpec.of(Auths.ALL_HELD))) {
            while (cells.hasNext()) {
                final Cell c = cells.next();
                keys.add(Arrays.toString(c.row()) + "|" + Arrays.toString(c.family()) + "|"
                        + Arrays.toString(c.qualifier()) + "|" + Arrays.toString(c.visibility()));
            }
        }
        return keys;
    }

    private static Map<String, Long> evalMap(final RocksStore store, final String evalTable) {
        final Map<String, Long> map = new LinkedHashMap<>();
        try (CellScanner cells = store.scan(evalTable, KeyRange.all(), ScanSpec.of(Auths.ALL_HELD))) {
            while (cells.hasNext()) {
                final Cell c = cells.next();
                final String key = new String(c.row(), StandardCharsets.UTF_8) + "|"
                        + new String(c.family(), StandardCharsets.UTF_8) + "|"
                        + new String(c.qualifier(), StandardCharsets.UTF_8) + "|"
                        + new String(c.visibility(), StandardCharsets.UTF_8);
                map.put(key, store.counterValue(c.value()));
            }
        }
        return map;
    }
}
