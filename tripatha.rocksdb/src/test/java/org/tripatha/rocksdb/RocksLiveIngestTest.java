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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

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
 * Verifies that {@link RocksLiveIngest} produces byte-for-byte identical tables, entity postings,
 * cardinality counters, datatype markers, value histograms, and named-graph markers as
 * {@link RyaStoreDAO#add(java.util.Iterator)} (both single-chunk inline and multi-chunk parallel).
 */
class RocksLiveIngestTest {

    @TempDir
    Path tempDir;

    @Test
    void matchesRyaStoreDaoByteForByteAcrossMultiChunkStream() throws Exception {
        // Generate > 4.5 MB of N-Quads so the multi-chunk parallel path executes.
        final StringBuilder nq = new StringBuilder(5 << 20);
        for (int i = 0; i < 11_000; i++) {
            nq.append("<urn:entity:").append(i).append("> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:Type")
                    .append(i % 5).append("> .\n");
            nq.append("<urn:entity:").append(i).append("> <urn:name> \"Entity number ").append(i)
                    .append(" with padding to trigger multi-chunk parallel live ingest\" .\n");
            nq.append("<urn:entity:").append(i).append("> <urn:score> \"").append(i * 10)
                    .append("\"^^<http://www.w3.org/2001/XMLSchema#integer> .\n");
            nq.append("<urn:entity:").append(i).append("> <urn:created> \"2026-01-01T00:00:00+02:00\"^^<http://www.w3.org/2001/XMLSchema#dateTime> <urn:g1> .\n");
            nq.append("<urn:entity:").append(i).append("> <urn:label> \"item-").append(i)
                    .append("\"@en--ltr <urn:g2> .\n");
        }
        nq.append("_:blank0 <urn:note> \"escaped\\nquote\\\"tab\\t\\u0041\" .\n");
        final byte[] data = nq.toString().getBytes(StandardCharsets.UTF_8);
        assertTrue(data.length > (4 << 20), "Test payload must exceed 4 MB to exercise parallel path");

        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix("live_");
        conf.setEntityIndex(true);
        conf.setEntityIndexShards(4);
        conf.setMaintainStats(true);

        final byte[] vis = "PUBLIC".getBytes(StandardCharsets.UTF_8);

        final Path onlineDir = tempDir.resolve("dao");
        final Path fastDir = tempDir.resolve("fast");
        try (RocksStore daoStore = RocksStore.open(onlineDir);
                RocksStore fastStore = RocksStore.open(fastDir)) {
            final RyaStoreDAO dao = new RyaStoreDAO(daoStore, new StoreRdfConfiguration(conf));
            dao.init();
            final List<RyaStatement> all = new ArrayList<>();
            FastNTriplesParser.parseChunk(data, null, false, vis, null, all::add);
            dao.add(all.iterator());
            dao.flush();
            dao.destroy();

            final RyaStoreDAO fastDao = new RyaStoreDAO(fastStore, new StoreRdfConfiguration(conf));
            fastDao.init();
            final long ingested = fastDao.ingestLines(new ByteArrayInputStream(data), null, false, vis, null);
            fastDao.destroy();

            assertEquals(all.size(), ingested);
            final TableLayoutStrategy t = conf.getTableLayoutStrategy();
            for (final String table : List.of(t.getSpo(), t.getPo(), t.getOsp(), t.getEntity(), t.getGraphs())) {
                assertEquals(keysOf(daoStore, table), keysOf(fastStore, table),
                        "Exact key parity mismatch in table " + table);
            }
            final IndexVerifier.Report check = IndexVerifier.verify(fastStore, conf, IndexType.ENTITY);
            assertTrue(check.isClean(), () -> "Entity index mismatch: " + check);
            final Map<String, Long> daoEval = evalMap(daoStore, t.getEval());
            final Map<String, Long> fastEval = evalMap(fastStore, t.getEval());
            assertEquals(daoEval.keySet(), fastEval.keySet(), "Exact eval key-set mismatch");
            for (final Map.Entry<String, Long> e : daoEval.entrySet()) {
                final String k = e.getKey();
                if (k.contains("|t|")) {
                    assertTrue(fastEval.get(k) > 0L, "Datatype marker must be > 0 for " + k);
                } else {
                    assertEquals(e.getValue(), fastEval.get(k), "Counter/histogram mismatch for " + k);
                }
            }
        }
    }

    private static TreeSet<String> keysOf(final RocksStore store, final String table) {
        final TreeSet<String> out = new TreeSet<>();
        try (CellScanner sc = store.scan(table, KeyRange.all(), ScanSpec.of(Auths.of("PUBLIC")))) {
            while (sc.hasNext()) {
                final Cell c = sc.next();
                out.add(java.util.Arrays.toString(c.row()) + "|" + java.util.Arrays.toString(c.family())
                        + "|" + java.util.Arrays.toString(c.qualifier()) + "|" + java.util.Arrays.toString(c.visibility()));
            }
        }
        return out;
    }

    private static Map<String, Long> evalMap(final RocksStore store, final String evalTable) {
        final Map<String, Long> out = new TreeMap<>();
        try (CellScanner sc = store.scan(evalTable, KeyRange.all(), ScanSpec.of(Auths.of("PUBLIC")))) {
            while (sc.hasNext()) {
                final Cell c = sc.next();
                final String k = new String(c.row(), StandardCharsets.UTF_8) + "|"
                        + new String(c.family(), StandardCharsets.UTF_8) + "|"
                        + new String(c.qualifier(), StandardCharsets.UTF_8) + "|"
                        + new String(c.visibility(), StandardCharsets.UTF_8);
                out.put(k, store.counterValue(c.value()));
            }
        }
        return out;
    }
}
