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
package org.tripatha.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.tripatha.hbase.HBaseStore;
import org.tripatha.loader.LoaderMain;
import org.tripatha.loader.StoreCheck;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.test.StoreITBase;
import org.tripatha.test.hbase.HBaseTestBackend;
import org.tripatha.test.hbase.MiniHBaseSingleton;

/**
 * The Spark build on HBase (HFiles with visibility tags and coprocessor counters): smoke,
 * generated dataset with all indexes and visibility labels compared against the loader's build,
 * and N-Quads files with visibility, {@code --distinct} and {@code --append}.
 */
class SparkBuildHBaseIT extends StoreITBase {
    private static final String[] AUTHS = {"A", "B"};
    private static JavaSparkContext sc;

    @TempDir
    Path dir;

    @BeforeAll
    static void startSpark() {
        sc = new JavaSparkContext(SparkBuild.configure(new SparkConf().setMaster("local[2]").setAppName("SparkBuildHBaseIT")
                .set("spark.ui.enabled", "false").set("spark.default.parallelism", "2")));
    }

    @AfterAll
    static void stopSpark() {
        if (sc != null) {
            sc.close();
        }
    }

    @BeforeEach
    void hbaseOnly() {
        assumeBackend("hbase");
        grantAuthorizations(AUTHS);
    }

    private Map<String, String> env() {
        final java.util.Properties settings = backend().storeSettings();
        final List<String> conf = new ArrayList<>();
        for (final String key : settings.stringPropertyNames()) {
            if (key.startsWith("hbase.conf.")) {
                conf.add(key.substring("hbase.conf.".length()) + "=" + settings.getProperty(key));
            }
        }
        return Map.of("TRIPATHA_BACKEND", "hbase",
                "TRIPATHA_HBASE_CONF", String.join(";", conf),
                "TRIPATHA_HBASE_USER", settings.getProperty("hbase.user"));
    }

    private String spark(final String command, final List<String> extra) throws Exception {
        final List<String> all = new ArrayList<>();
        all.add(command);
        all.addAll(extra);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        new SparkBuild(sc, getStore(), SparkBuild.Options.parse(all.toArray(new String[0]), env()),
                new PrintStream(out, true, StandardCharsets.UTF_8)).run();
        return out.toString(StandardCharsets.UTF_8);
    }

    private String loader(final String command, final List<String> extra) {
        final List<String> all = new ArrayList<>();
        all.add(command);
        all.addAll(extra);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final int code = LoaderMain.run(all.toArray(new String[0]), env(),
                new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(out, true, StandardCharsets.UTF_8));
        final String text = out.toString(StandardCharsets.UTF_8);
        assertEquals(0, code, text);
        return text;
    }

    private List<String> dataset(final String prefix, final String... extra) {
        final List<String> a = new ArrayList<>(List.of("--table-prefix", prefix, "--entities", "1000", "--seed", "7",
                "--labels", "A,B", "--labelled-fraction", "0.4", "--graphs", "3", "--rdf12-fraction", "0.3",
                "--text-index", "--geo-index", "--entity-index", "--entity-shards", "4", "--block-size", "25"));
        a.addAll(List.of(extra));
        return a;
    }

    @Test
    void smokeWritesHFilesAndReadsThemBack() throws Exception {
        final String out = spark("smoke", List.of("--table-prefix", getTablePrefix(),
                "--work-dir", dir.resolve("smoke").toUri().toString()));
        assertTrue(out.contains("Smoke test passed:"), out);
    }

    @Test
    void generateMatchesLoaderBuildAcrossTablesLabelsAndCounters() throws Exception {
        if (HBaseTestBackend.counterMode() == HBaseStore.CounterMode.INCREMENT) {
            final String inc = getTablePrefix();
            loader("prepare", dataset(inc, "--splits", "1", "--hbase-counters", "increment"));
            assertThrows(StoreCheck.Mismatch.class, () -> spark("generate",
                    dataset(inc, "--work-dir", dir.resolve("inc").toUri().toString(), "--hbase-counters", "increment")));
            return;
        }
        final String built = getTablePrefix() + "b_";
        final String sparked = getTablePrefix();
        for (final String prefix : List.of(built, sparked)) {
            loader("prepare", dataset(prefix, "--splits", "3"));
        }
        loader("build", dataset(built, "--threads", "2", "--work-dir", dir.resolve("build").toString()));

        final List<String> sparkArgs = dataset(sparked, "--work-dir", dir.resolve("spark").toUri().toString(),
                "--file-size", "0.05", "--tasks", "4");
        final String out = spark("generate", sparkArgs);
        assertTrue(out.contains("Import: "), out);

        for (final String table : List.of("spo", "po", "osp", "text", "geo", "entity", "graphs")) {
            for (final Auths auths : List.of(Auths.of(AUTHS), Auths.of("A"), Auths.NONE)) {
                assertEquals(plainCells(built + table, auths), plainCells(sparked + table, auths),
                        table + " under " + auths);
            }
        }
        for (final String table : List.of("eval", "textcount")) {
            for (final Auths auths : List.of(Auths.of(AUTHS), Auths.of("A"), Auths.NONE)) {
                assertEquals(counterSums(built + table, auths), counterSums(sparked + table, auths),
                        table + " under " + auths);
            }
        }

        // Idempotent import and guarded re-write.
        final List<String> reimport = new ArrayList<>(sparkArgs);
        reimport.addAll(List.of("--phase", "import"));
        assertTrue(spark("generate", reimport).contains("Import: done already."));
        final List<String> rewrite = new ArrayList<>(sparkArgs);
        rewrite.addAll(List.of("--phase", "write"));
        assertThrows(StoreCheck.Mismatch.class, () -> spark("generate", rewrite));
    }

    @Test
    void filesLoadsNQuadsWithVisibilityDistinctAndAppend() throws Exception {
        Assumptions.assumeTrue(HBaseTestBackend.counterMode() == HBaseStore.CounterMode.COPROCESSOR,
                "HBase bulk import of counters requires coprocessor mode");
        final Path nq1 = dir.resolve("part1.nq");
        Files.writeString(nq1, """
                <urn:s1> <http://www.w3.org/2000/01/rdf-schema#label> "Quick brown fox" <urn:g1> .
                <urn:s1> <http://www.w3.org/2000/01/rdf-schema#label> "Quick brown fox" <urn:g1> .
                <urn:s2> <http://www.opengis.net/ont/geosparql#asWKT> "POINT(12.5 41.9)"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .
                """);
        final String prefix = getTablePrefix();
        final String out1 = spark("files", List.of("--table-prefix", prefix,
                "--input", nq1.toUri().toString(),
                "--work-dir", dir.resolve("w1").toUri().toString(),
                "--visibility", "A&B", "--distinct", "--splits", "0",
                "--text-index", "--geo-index"));
        assertTrue(out1.contains("Import: "), out1);
        assertEquals(2, plainCells(prefix + "spo", Auths.of(AUTHS)).size());
        assertEquals(0, plainCells(prefix + "spo", Auths.of("A")).size());
        assertEquals(3, plainCells(prefix + "text", Auths.of(AUTHS)).size());
        assertEquals(1, plainCells(prefix + "geo", Auths.of(AUTHS)).size());

        final Path nq2 = dir.resolve("part2.nq");
        Files.writeString(nq2, "<urn:s3> <http://www.w3.org/2000/01/rdf-schema#label> \"Lazy dog\" .\n");
        final String out2 = spark("files", List.of("--table-prefix", prefix,
                "--input", nq2.toUri().toString(),
                "--work-dir", dir.resolve("w2").toUri().toString(),
                "--append", "--text-index", "--geo-index"));
        assertTrue(out2.contains("Import: "), out2);
        assertEquals(3, plainCells(prefix + "spo", Auths.of(AUTHS)).size());
        assertEquals(1, plainCells(prefix + "spo", Auths.NONE).size());
    }

    private Map<String, String> plainCells(final String table, final Auths auths) {
        final Map<String, String> out = new TreeMap<>();
        final HexFormat hex = HexFormat.of();
        try (CellScanner cells = getStore().scan(table, KeyRange.all(), ScanSpec.of(auths))) {
            while (cells.hasNext()) {
                final Cell c = cells.next();
                final String k = hex.formatHex(c.row()) + "|" + hex.formatHex(c.family()) + "|"
                        + hex.formatHex(c.qualifier()) + "|" + hex.formatHex(c.visibility());
                out.put(k, hex.formatHex(c.value()));
            }
        }
        return out;
    }

    private Map<String, Long> counterSums(final String table, final Auths auths) {
        final Map<String, Long> out = new LinkedHashMap<>();
        final HexFormat hex = HexFormat.of();
        try (CellScanner cells = getStore().scan(table, KeyRange.all(), ScanSpec.of(auths))) {
            while (cells.hasNext()) {
                final Cell c = cells.next();
                final String k = hex.formatHex(c.row()) + "|" + hex.formatHex(c.family()) + "|"
                        + hex.formatHex(c.qualifier());
                out.merge(k, getStore().counterValue(c.value()), Long::sum);
            }
        }
        return new TreeMap<>(out);
    }
}
