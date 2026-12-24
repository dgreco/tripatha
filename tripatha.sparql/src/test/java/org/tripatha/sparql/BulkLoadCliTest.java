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
package org.tripatha.sparql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.zip.GZIPOutputStream;

import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.Stores;

class BulkLoadCliTest {
    @TempDir
    Path tempDir;

    @Test
    void parsesFlagsInBothSpaceAndEqualsForms() {
        final BulkLoadCli.Options opts = BulkLoadCli.parse(new String[] {
            "--file=/tmp/data.nq.gz",
            "--rocksdb-path", "/tmp/store",
            "--table-prefix=custom_",
            "--entity-index",
            "--entity-shards=32",
            "--stats=false",
            "--graph", "urn:g:default",
            "--force-graph",
            "--visibility=PUBLIC",
            "--threads=4",
            "--buckets=128",
            "--temp-dir=/tmp/scratch",
            "--block-cache-mb=512"
        });
        assertEquals(Path.of("/tmp/data.nq.gz"), opts.file);
        assertEquals(Path.of("/tmp/store"), opts.rocksdbPath);
        assertEquals("custom_", opts.tablePrefix);
        assertTrue(opts.entityIndex);
        assertEquals(32, opts.entityShards);
        assertFalse(opts.stats);
        assertEquals("urn:g:default", opts.graph);
        assertTrue(opts.forceGraph);
        assertEquals("PUBLIC", opts.visibility);
        assertEquals(4, opts.threads);
        assertEquals(128, opts.buckets);
        assertEquals(Path.of("/tmp/scratch"), opts.tempDir);
        assertEquals(512, opts.blockCacheMb);
    }

    @Test
    void rejectsMissingRequiredOrInvalidOptions() {
        assertThrows(IllegalArgumentException.class, () -> BulkLoadCli.parse(new String[0]));
        assertThrows(IllegalArgumentException.class, () -> BulkLoadCli.parse(new String[] { "--file", "a.nt" }));
        assertThrows(IllegalArgumentException.class,
                () -> BulkLoadCli.parse(new String[] { "--file", "a.nt", "--rocksdb-path", "db", "--buckets", "0" }));
        assertThrows(IllegalArgumentException.class,
                () -> BulkLoadCli.parse(new String[] { "--file", "a.nt", "--rocksdb-path", "db", "--unknown" }));
        assertEquals(RDFFormat.NTRIPLES, BulkLoadCli.detectFormat(Path.of("a.nt.gz"), null));
        assertEquals(RDFFormat.NQUADS, BulkLoadCli.detectFormat(Path.of("a.nq.gz"), null));
        assertEquals(RDFFormat.NQUADS, BulkLoadCli.detectFormat(Path.of("a.txt"), "nquads"));
    }

    @Test
    void helpPrintsUsageAndReturnsZero() {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        final int code = BulkLoadCli.run(new String[] { "--help" },
                new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
        assertEquals(0, code);
        assertTrue(out.toString(StandardCharsets.UTF_8).contains("tripatha bulk-load"));
        assertTrue(err.toString(StandardCharsets.UTF_8).isEmpty());
    }

    @Test
    void bulkLoadsGzippedNQuadsIntoRocksDbWithCustomTempDirAndEntityIndex() throws Exception {
        final Path input = tempDir.resolve("sample.nq.gz");
        try (OutputStream raw = Files.newOutputStream(input);
                GZIPOutputStream gz = new GZIPOutputStream(raw)) {
            final String nq = """
                    <urn:ex:s1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:ex:Person> <urn:ex:g1> .
                    <urn:ex:s1> <urn:ex:name> "Alice"@en <urn:ex:g1> .
                    <urn:ex:s2> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:ex:Person> .
                    """;
            gz.write(nq.getBytes(StandardCharsets.UTF_8));
        }
        final Path storeDir = tempDir.resolve("rocksdb");
        final Path scratchDir = tempDir.resolve("scratch");

        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        final int code = BulkLoadCli.run(new String[] {
            "--file", input.toString(),
            "--rocksdb-path", storeDir.toString(),
            "--table-prefix", "cli_",
            "--entity-index",
            "--temp-dir", scratchDir.toString(),
            "--block-cache-mb", "32",
            "--threads", "2"
        }, new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8));

        assertEquals(0, code, () -> "stderr: " + err.toString(StandardCharsets.UTF_8));
        assertTrue(out.toString(StandardCharsets.UTF_8).contains("Loaded 3 statements"),
                () -> "stdout: " + out.toString(StandardCharsets.UTF_8));

        final Properties settings = new Properties();
        settings.setProperty("rocksdb.path", storeDir.toString());
        try (Store store = Stores.open("rocksdb", settings)) {
            assertTrue(store.tables().exists("cli_spo"));
            assertTrue(store.tables().exists("cli_entity"));
            int spoCount = 0;
            try (CellScanner cells = store.scan("cli_spo", KeyRange.all(), ScanSpec.of(Auths.ALL_HELD))) {
                while (cells.hasNext()) {
                    cells.next();
                    spoCount++;
                }
            }
            assertEquals(3, spoCount);
        }
    }
}
