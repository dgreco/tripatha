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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.zip.GZIPOutputStream;

import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.tripatha.rdftriplestore.RyaSailFactory;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.Stores;

/**
 * Verifies streamed Turtle / TriG / gzipped Turtle bulk loading via {@link BulkLoadCli} and
 * offline {@code backup} / {@code compact} maintenance via {@link StoreAdminCli}.
 */
class BulkLoadAndAdminCliTest {

    @Test
    void bulkLoadsTurtleAndSupportsBackupAndCompact(@TempDir final Path tmp) throws Exception {
        final Path ttl = tmp.resolve("sample.ttl.gz");
        final String content = "@prefix ex: <http://example.org/> .\n"
                + "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .\n"
                + "ex:Alice a ex:Person ; rdfs:label \"Alice\"@en , \"Alicia\"@es .\n"
                + "ex:Bob a ex:Person ; ex:knows ex:Alice .\n";
        try (GZIPOutputStream gz = new GZIPOutputStream(Files.newOutputStream(ttl))) {
            gz.write(content.getBytes(StandardCharsets.UTF_8));
        }

        final Path storeDir = tmp.resolve("store");
        final ByteArrayOutputStream outBuf = new ByteArrayOutputStream();
        final ByteArrayOutputStream errBuf = new ByteArrayOutputStream();
        final int rc = BulkLoadCli.run(new String[] {
                "--file", ttl.toString(),
                "--rocksdb-path", storeDir.toString(),
                "--table-prefix", "cli_",
                "--entity-index"
        }, new PrintStream(outBuf), new PrintStream(errBuf));
        assertEquals(0, rc, errBuf.toString());
        assertTrue(outBuf.toString().contains("Loaded 5 statements"), outBuf.toString());

        // Offline compact
        outBuf.reset();
        errBuf.reset();
        assertEquals(0, StoreAdminCli.runCompact(new String[] {
                "--rocksdb-path", storeDir.toString(),
                "--table-prefix", "cli_"
        }, new PrintStream(outBuf), new PrintStream(errBuf)), errBuf.toString());
        assertTrue(outBuf.toString().contains("Compacted"), outBuf.toString());

        // Offline checkpoint backup
        final Path backupDir = tmp.resolve("backup");
        outBuf.reset();
        errBuf.reset();
        assertEquals(0, StoreAdminCli.runBackup(new String[] {
                "--rocksdb-path", storeDir.toString(),
                "--to", backupDir.toString()
        }, new PrintStream(outBuf), new PrintStream(errBuf)), errBuf.toString());
        assertTrue(Files.isDirectory(backupDir));

        // Open the backup checkpoint and verify all 5 statements are readable
        final Properties props = new Properties();
        props.setProperty("rocksdb.path", backupDir.toString());
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix("cli_");
        conf.setEntityIndex(true);
        try (Store backupStore = Stores.open("rocksdb", props)) {
            final SailRepository repo = RyaSailFactory.createRepository(backupStore, conf);
            repo.init();
            try (RepositoryConnection conn = repo.getConnection();
                    TupleQueryResult res = conn.prepareTupleQuery("SELECT (COUNT(*) AS ?c) WHERE { ?s ?p ?o }").evaluate()) {
                assertTrue(res.hasNext());
                assertEquals(5L, Long.parseLong(res.next().getValue("c").stringValue()));
            } finally {
                repo.shutDown();
            }
        }

        // Dump the backup store to a gzipped N-Quads file and verify all 5 statements are exported
        final Path dumpGz = tmp.resolve("export.nq.gz");
        outBuf.reset();
        errBuf.reset();
        assertEquals(0, StoreAdminCli.runDump(new String[] {
                "--rocksdb-path", backupDir.toString(),
                "--table-prefix", "cli_",
                "--out", dumpGz.toString()
        }, new PrintStream(outBuf), new PrintStream(errBuf)), errBuf.toString());
        assertTrue(Files.isRegularFile(dumpGz));
        try (var gz = new java.util.zip.GZIPInputStream(Files.newInputStream(dumpGz));
                var reader = new java.io.BufferedReader(new java.io.InputStreamReader(gz, StandardCharsets.UTF_8))) {
            assertEquals(5L, reader.lines().filter(l -> !l.isBlank()).count());
        }
    }
}
