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
package org.tripatha.loader.bench;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

import org.eclipse.rdf4j.query.TupleQuery;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.layout.TableLayoutStrategy;
import org.tripatha.loader.Loader;
import org.tripatha.loader.LoaderOptions;
import org.tripatha.loader.Prepare;
import org.tripatha.loader.StoreCheck;
import org.tripatha.loader.StoreFactory;
import org.tripatha.loader.gen.EntityClass;
import org.tripatha.loader.gen.EntityGenerator;
import org.tripatha.loader.gen.GenConfig;
import org.tripatha.rdftriplestore.RyaSailFactory;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.TableKind;
import org.tripatha.store.spi.WriterOptions;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.test.TestBackend;
import org.tripatha.test.TestBackends;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordingFile;

/**
 * The local join benchmark (ARCH.md 20.1): a fixed query suite over a generated store, on
 * the backend named by {@code -Dtripatha.test.backend}, without a cluster.
 *
 * <p>It loads the loader's dataset once (a RocksDB store named by
 * {@code -Dtripatha.test.rocksdbPath} is kept and reused), then runs every query a few times to
 * warm up and a few more to time it, and once more traced: the trace says how many scans the
 * query made, how many cells they returned and how long they spent in storage calls. Each timed
 * run also measures the CPU time of the thread that ran the query and of the whole JVM, so the
 * report says how much of a query's time was its own work and how much was waiting. With
 * {@code --profile} it also records where the CPU time went (CPU samples only). {@code --variant}
 * runs every query under several settings, alternating, on the same store. The report goes to the
 * console and to {@code --out} as Markdown and CSV; {@code --baseline FILE.csv} adds the change
 * against an earlier report. Run it with {@code tripatha.loader/bench.sh}.
 */
public final class JoinBench {
    private static final String PREFIX = "bench_";
    /**
     * The table saying that the store holds the whole dataset: one cell, the dataset's fingerprint,
     * written after the load and its compaction. It is in the store, so it goes with it.
     */
    private static final String LOADED = PREFIX + "loaded";
    private static final byte[] LOADED_ROW = "loaded".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FINGERPRINT = "fingerprint".getBytes(StandardCharsets.UTF_8);
    private static final byte[] EMPTY = new byte[0];
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss", Locale.ROOT);

    private final Settings settings;
    private final PrintStream out;

    private JoinBench(final Settings settings, final PrintStream out) {
        this.settings = settings;
        this.out = out;
    }

    public static void main(final String[] args) throws Exception {
        if (Arrays.asList(args).contains("--help")) {
            System.out.println(Settings.USAGE);
            return;
        }
        final Settings settings;
        try {
            settings = Settings.parse(args);
        } catch (final IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.println(Settings.USAGE);
            System.exit(2);
            return;
        }
        try {
            new JoinBench(settings, System.out).run();
        } catch (final Exception e) {
            e.printStackTrace(System.err);
            System.exit(1);
        }
        // The test clusters keep non-daemon threads.
        System.exit(0);
    }

    private void run() throws Exception {
        final boolean external = settings.external();
        // An external store's connection may take its password from TRIPATHA_ACCUMULO_PASSWORD.
        final LoaderOptions dataset = LoaderOptions.parse(datasetArgs("load"), external ? System.getenv() : Map.of());
        final GenConfig gen = dataset.genConfig();
        if (settings.writeQueries != null) {
            writeQueries(suites(new EntityGenerator(gen)), settings.writeQueries);
            return;
        }
        // Validate the regression selection before opening or loading any store.
        final List<Query> regressionSuite = settings.regression ? selected(suites(new EntityGenerator(gen))) : List.of();
        Files.createDirectories(settings.out);
        final TestBackend backend = external ? null : TestBackends.current();
        try (Store store = external ? StoreFactory.open(dataset) : backend.openStore()) {
            final String where = external ? store.backend() + "-external" : backend.id();
            final Path directory = settings.regression
                    ? Files.createTempDirectory(settings.out, where + "-" + LocalDateTime.now().format(STAMP) + "-")
                    : settings.out;
            final RegressionRun regression = settings.regression ? new RegressionRun(settings, directory, gen.fingerprint()) : null;
            if (regression != null) {
                out.println("Regression artifacts: " + directory.toAbsolutePath());
            }
            out.printf(Locale.ROOT, "Join benchmark on %s%s: %,d entities (about %s triples), %d processors, %s.%n", where,
                    external ? " (" + settings.prefix + ")" : "", gen.entities(), settings.triples,
                    Runtime.getRuntime().availableProcessors(), Runtime.version());
            if (external) {
                // A store loaded elsewhere (on a cluster): never loaded or deleted here, only checked.
                try {
                    StoreCheck.forLoad(store, dataset);
                } catch (final StoreCheck.Mismatch e) {
                    throw new IllegalArgumentException(e.getMessage() + ". Load it with the dataset options this benchmark uses: "
                            + "prepare and load (or build, or tripatha.spark's generate) with --table-prefix " + settings.prefix
                            + " --triples " + settings.triples + " --text-index --geo-index" + (settings.entityIndex ? " --entity-index" : "")
                            + (settings.entityShards != null ? " --entity-shards " + settings.entityShards : ""),
                            e);
                }
            } else {
                ensureLoaded(backend, store, dataset);
            }
            tableSizes = tableSizes(store, dataset.rdfConf(), settings.prefix);
            out.println("Tables on disk: " + tableSizes + ".");
            if (settings.loadOnly) {
                return;
            }
            if (settings.scanRates) {
                // One client's scan rates on spo (ARCH.md 20.1).
                new ScanRates(store, dataset.rdfConf(), gen, settings.lookups, out).run(settings.out, where);
                return;
            }
            if (settings.fixedCost) {
                // The fixed cost (ARCH.md 20.2.6): where each query's time goes before and around its scans, on this backend.
                final StoreRdfConfiguration conf = dataset.rdfConf();
                conf.setInfer(false);
                settings.conf.forEach(conf::set);
                final SailRepository repo = RyaSailFactory.createRepository(store, conf);
                repo.init();
                try {
                    final Map<String, String> queries = new LinkedHashMap<>();
                    for (final Query q : suites(new EntityGenerator(gen))) {
                        if (settings.only.isEmpty() || settings.only.contains(q.name)) {
                            queries.put(q.name, q.sparql);
                        }
                    }
                    FixedCost.report(repo, queries, settings.warmup, settings.runs);
                } finally {
                    repo.shutDown();
                }
                return;
            }
            final List<Query> suite = settings.regression ? regressionSuite : selected(suites(new EntityGenerator(gen)));
            final Map<Variant, SailRepository> repos = new LinkedHashMap<>();
            try {
                for (final Variant v : settings.variants) {
                    final StoreRdfConfiguration conf = dataset.rdfConf();
                    conf.setInfer(false);
                    settings.conf.forEach(conf::set);
                    v.conf().forEach(conf::set);
                    final SailRepository repo = RyaSailFactory.createRepository(store, conf);
                    repo.init();
                    repos.put(v, repo);
                    if (regression != null) {
                        regression.strategy(v, conf);
                    }
                }
                if (settings.explain) {
                    explain(where, suite, repos);
                    return;
                }
                final List<Result> results = new ArrayList<>();
                for (final Query q : suite) {
                    results.addAll(measure(repos, q, regression));
                }
                report(where, gen, results, directory, regression);
                if (regression != null) {
                    regression.finish();
                }
            } finally {
                repos.values().forEach(SailRepository::shutDown);
            }
        } finally {
            // Some mini-cluster dependencies register shutdown hooks on their first use during stop.
            if (backend != null) {
                backend.stopCluster();
            }
        }
    }

    private List<Query> selected(final List<Query> suite) {
        if (settings.regression) {
            final List<String> names = suite.stream().map(Query::name).toList();
            for (final String requested : settings.only) {
                if (!names.contains(requested)) {
                    throw new IllegalArgumentException("Unknown query for --suite " + settings.suite + ": " + requested);
                }
            }
        }
        return suite.stream().filter(q -> settings.only.isEmpty() || settings.only.contains(q.name)).toList();
    }

    /**
     * Writes each query of the suite to {@code dir/NAME.rq}, the form CompareBench reads, without
     * opening a store: for driving an endpoint over this benchmark's store (loaded with
     * {@code --load-only} and the same {@code --triples}), such as the training run of the native
     * executable's profile-guided build.
     */
    private void writeQueries(final List<Query> suite, final Path dir) throws IOException {
        Files.createDirectories(dir);
        for (final Query q : suite) {
            if (settings.only.isEmpty() || settings.only.contains(q.name)) {
                Files.writeString(dir.resolve(q.name + ".rq"), q.sparql + "\n", StandardCharsets.UTF_8);
            }
        }
        out.printf(Locale.ROOT, "Wrote %d queries to %s.%n", settings.only.isEmpty() ? suite.size() : settings.only.size(), dir);
    }

    /** The tables' sizes on disk, as the store reports them after the load's compaction; for the report. */
    private String tableSizes = "";

    private static String tableSizes(final Store store, final StoreRdfConfiguration conf, final String prefix) {
        final TableLayoutStrategy t = conf.getTableLayoutStrategy();
        final List<String> parts = new ArrayList<>();
        long total = 0;
        for (final String table : List.of(t.getSpo(), t.getPo(), t.getOsp(), t.getEval(), t.getText(), t.getGeo(), t.getEntity(),
                t.getTextCount())) {
            final long bytes = store.tables().exists(table) ? store.tables().diskUsage(table) : -1;
            if (bytes >= 0) {
                parts.add(String.format(Locale.ROOT, "%s %.0f MB", table.substring(prefix.length()), bytes / 1e6));
                total += bytes;
            }
        }
        return parts.isEmpty() ? "not reported by this backend"
                : String.join(", ", parts) + String.format(Locale.ROOT, " (%.0f MB in all)", total / 1e6);
    }

    // ---- dataset ----

    private String[] datasetArgs(final String command) {
        final List<String> a = new ArrayList<>(List.of(command, "--table-prefix", settings.prefix, "--triples", settings.triples,
                "--text-index", "--geo-index", "--threads", Integer.toString(settings.loadThreads), "--report-interval", "30s"));
        if (!settings.external()) {
            a.addAll(List.of("--progress-file", progressFile().toString()));
        }
        if (settings.entityIndex) {
            a.add("--entity-index");
        }
        if (settings.entityShards != null) {
            a.addAll(List.of("--entity-shards", settings.entityShards));
        }
        // How an external store is reached: the loader's own connection options.
        a.addAll(settings.store);
        return a.toArray(new String[0]);
    }

    /** The load's progress file; the benchmark never resumes a load, so it is deleted once the load is done. */
    private Path progressFile() {
        return settings.out.resolve("load-" + TestBackends.id() + ".progress");
    }

    /** The fingerprint of the dataset the store was loaded with, or null if no load finished. */
    private static String loadedFingerprint(final Store store) {
        if (!store.tables().exists(LOADED)) {
            return null;
        }
        final ScanSpec spec = ScanSpec.builder(Auths.NONE).column(FINGERPRINT, EMPTY).build();
        try (CellScanner scanner = store.scan(LOADED, KeyRange.row(LOADED_ROW), spec)) {
            return scanner.hasNext() ? new String(scanner.next().value(), StandardCharsets.UTF_8) : null;
        }
    }

    private static void markLoaded(final Store store, final String fingerprint) {
        store.tables().create(LOADED, TableKind.METADATA);
        try (CellWriter writer = store.newWriter(WriterOptions.DEFAULT)) {
            writer.table(LOADED).write(new RowMutation(LOADED_ROW).put(FINGERPRINT, EMPTY, EMPTY,
                    fingerprint.getBytes(StandardCharsets.UTF_8)));
            writer.flush();
        }
    }

    /**
     * Loads the dataset unless the store already holds all of it (a kept RocksDB store): the
     * fingerprint prepare recorded and the one {@link #markLoaded} wrote after the load must both be
     * this dataset's. A new test cluster holds nothing, so it is always loaded.
     */
    private void ensureLoaded(final TestBackend backend, final Store store, final LoaderOptions dataset) throws Exception {
        final StoreRdfConfiguration conf = dataset.rdfConf();
        final String fingerprint = dataset.genConfig().fingerprint();
        final boolean exists = store.tables().exists(conf.getTableLayoutStrategy().getSpo());
        final String stored = exists ? StoreCheck.storedFingerprint(store, conf, dataset.genConfig()) : null;
        if (fingerprint.equals(stored) && fingerprint.equals(loadedFingerprint(store))) {
            out.println("Store already loaded; reusing it.");
            matchEntityIndex(store, conf);
            return;
        }
        if (store.tables().list().stream().anyMatch(t -> t.startsWith(settings.prefix))) {
            out.println(fingerprint.equals(stored) ? "Store holds the dataset but no record that its load finished: "
                    + "deleting its tables." : "Store holds another dataset: deleting its tables.");
            backend.deleteTables(settings.prefix);
        }
        Files.deleteIfExists(progressFile());
        final long t0 = System.nanoTime();
        final PrintStream quiet = new PrintStream(OutputStream.nullOutputStream());
        Prepare.run(store, LoaderOptions.parse(datasetArgs("prepare"), Map.of()), quiet);
        if (settings.bulk) {
            // The bulk build (O3) instead of load: sorted files, imported.
            final Path work = settings.out.resolve("build-" + TestBackends.id());
            deleteRecursively(work);
            final List<String> args = new ArrayList<>(List.of(datasetArgs("build")));
            args.addAll(List.of("--work-dir", work.toString()));
            if (!new org.tripatha.loader.BulkBuild(store, LoaderOptions.parse(args.toArray(new String[0]), Map.of()), out).run()) {
                throw new IllegalStateException("the build did not complete");
            }
            deleteRecursively(work);
        } else {
            final Loader.Result loaded = new Loader(store, dataset, out).run();
            if (!loaded.complete()) {
                throw new IllegalStateException("the load did not complete", loaded.failure());
            }
        }
        out.printf(Locale.ROOT, "%s in %.0f s. Compacting…%n", settings.bulk ? "Built" : "Loaded", (System.nanoTime() - t0) / 1e9);
        final TableLayoutStrategy t = conf.getTableLayoutStrategy();
        for (final String table : List.of(t.getSpo(), t.getPo(), t.getOsp(), t.getEval(), t.getGraphs(), t.getNs(), t.getText(),
                t.getGeo(), t.getEntity(), t.getTextCount())) {
            if (store.tables().exists(table)) {
                backend.compact(table);
            }
        }
        markLoaded(store, fingerprint);
        Files.deleteIfExists(progressFile());
        out.printf(Locale.ROOT, "Loaded and compacted in %.0f s.%n", (System.nanoTime() - t0) / 1e9);
    }

    private static void deleteRecursively(final Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (var paths = Files.walk(dir)) {
            for (final Path p : paths.sorted(java.util.Comparator.reverseOrder()).toList()) {
                Files.delete(p);
            }
        }
    }

    /**
     * Gives a kept store the entity index if this run wants it (built from spo), or drops it if
     * not: a store with the index can only be opened with it on.
     */
    private void matchEntityIndex(final Store store, final StoreRdfConfiguration conf) {
        final String table = conf.getTableLayoutStrategy().getEntity();
        if (!settings.entityIndex) {
            if (store.tables().exists(table)) {
                out.println("Dropping the entity index this run doesn't keep.");
                store.tables().delete(table);
            }
            return;
        }
        final StoreRdfConfiguration rebuild = new StoreRdfConfiguration(conf);
        rebuild.setRebuildIndexes(true);
        final long t0 = System.nanoTime();
        final org.tripatha.store.RyaStoreDAO dao = new org.tripatha.store.RyaStoreDAO(store, rebuild);
        dao.init();
        dao.destroy();
        out.printf(Locale.ROOT, "Entity index ready (%.0f s).%n", (System.nanoTime() - t0) / 1e9);
    }

    // ---- the suite ----

    /**
     * A named query; the text is completed with the standard prefixes. A selective query has a text
     * per run ({@code perRun}, its anchors drawn for that run); {@code sparql} is then run 0's.
     */
    record Query(String name, String purpose, String sparql, IntFunction<String> perRun) {
        Query(final String name, final String purpose, final String sparql) {
            this(name, purpose, sparql, null);
        }

        /** The text of the given run, counted from the first warm-up run. */
        String text(final int run) {
            return perRun == null ? sparql : perRun.apply(run);
        }

        /** Whether its runs read different anchors: its rows are then the total over the timed runs. */
        boolean varies() {
            return perRun != null;
        }
    }

    /** The suite, with constants picked from the generated data so that every query finds something. */
    private static List<Query> suite(final EntityGenerator generator, final boolean estimates) {
        final Constants c = Constants.pick(generator, 200_000);
        final List<Query> q = new ArrayList<>();
        q.add(new Query("lookup", "one subject, every statement: one range",
                "SELECT ?p ?o WHERE { <" + c.popularPerson + "> ?p ?o }"));
        q.add(new Query("star-in", "a bound object, then two attributes per row (entity prefetch)",
                "SELECT ?p ?n ?org WHERE { ?p o:knows <" + c.popularPerson + "> . ?p rdfs:label ?n . ?p o:worksFor ?org }"));
        q.add(new Query("star-optional", "attributes with OPTIONALs (entity prefetch)",
                "SELECT ?p ?n ?e ?b WHERE { ?p o:worksFor <" + c.popularEmployer + "> ; rdfs:label ?n "
                        + "OPTIONAL { ?p o:email ?e } OPTIONAL { ?p o:birthDate ?b } }"));
        q.add(new Query("chain", "two hops of incoming links, then attributes (batched joins)",
                "SELECT ?r ?prod ?x ?n WHERE { ?prod o:manufacturer <" + c.popularManufacturer + "> . ?r o:reviewOf ?prod . "
                        + "?r o:rating ?x . ?prod rdfs:label ?n }"));
        q.add(new Query("star-unused", "attributes whose values aren't returned: their lookups counted, not read (O26)",
                "SELECT ?p ?n WHERE { ?p o:worksFor <" + c.popularEmployer + "> ; rdfs:label ?n ; o:knows ?f ; o:email ?e }"));
        q.add(new Query("chain-unused", "chain, the rating's value not returned: its lookups counted (O26)",
                "SELECT ?r ?prod WHERE { ?prod o:manufacturer <" + c.popularManufacturer + "> . ?r o:reviewOf ?prod . "
                        + "?r o:rating ?x }"));
        q.add(new Query("chain-limit", "an unanchored two-hop join, first 10 rows only",
                "SELECT ?a ?b ?org WHERE { ?a o:knows ?b . ?b o:worksFor ?org } LIMIT 10"));
        q.add(new Query("type-limit", "a class, two hops, first 100 rows only",
                "SELECT ?p ?c ?pop WHERE { ?p a o:Person ; o:livesIn ?c . ?c o:population ?pop } LIMIT 100"));
        q.add(new Query("range-number", "a numeric comparison on a predicate's values (xsd:long)",
                "SELECT ?c ?pop WHERE { ?c o:population ?pop FILTER(?pop > " + c.populationThreshold + ") }"));
        q.add(new Query("range-date", "a one-hour window of xsd:dateTime values",
                "SELECT ?obs ?t WHERE { ?obs o:resultTime ?t FILTER(?t >= \"" + c.windowStart
                        + "\"^^xsd:dateTime && ?t < \"" + c.windowEnd + "\"^^xsd:dateTime) }"));
        q.add(new Query("range-double", "a comparison on xsd:double values",
                "SELECT ?obs ?v WHERE { ?obs o:hasResult ?v FILTER(?v > 60) }"));
        q.add(new Query("prefix", "STRSTARTS on a predicate's string values",
                "SELECT ?p ?s WHERE { ?p o:sku ?s FILTER(STRSTARTS(?s, \"" + c.skuPrefix + "\")) }"));
        q.add(new Query("text", "a text search (text index)",
                "SELECT ?d ?l WHERE { ?d rdfs:label ?l FILTER(text:matches(?l, \"" + c.word + "\")) }"));
        // O6: two words with more postings than a probe reads, the common one first; the counts let the rare one drive.
        q.add(new Query("text-and", "an AND of a common and a rarer word, the common one first",
                "SELECT ?d WHERE { ?d rdfs:comment ?c FILTER(text:matches(?c, \"" + c.commonWord + " " + c.rareWord + "\")) }"));
        q.add(new Query("geo", "points within a box (geo index)",
                "SELECT ?g ?w WHERE { ?g geo:asWKT ?w FILTER(geof:sfWithin(?w, \"" + c.box + "\"^^geo:wktLiteral)) }"));
        q.add(new Query("count-class", "the size of a class, counted",
                "SELECT (COUNT(*) AS ?n) WHERE { ?s a o:Sensor }"));
        // O8: the same size, approximate, from the class's counter.
        q.add(new Query("approx-class", "the size of a class, from the counters",
                "SELECT ?n WHERE { o:Sensor <urn:tripatha:stats#approxInstances> ?n }"));
        // O7a: a class on its own, a long list read as a merge of one list.
        q.add(new Query("class-scan", "a whole class, its members returned",
                "SELECT ?s WHERE { ?s a o:Sensor }"));
        q.add(new Query("class-label", "a whole class with each member's label: one lookup per member",
                "SELECT ?s ?l WHERE { ?s a o:Sensor ; rdfs:label ?l }"));
        // "All entities matching X" (ARCH.md 20.4): stars whose objects are constants.
        final String person = "?p o:worksFor <" + c.popularEmployer + "> ; o:nationality <" + c.topCountry + "> ";
        final String product = "?x a o:Product ; o:category <" + c.topCategory + "> ; o:inStock true ";
        q.add(new Query("class-2", "people of one nationality working for one employer: two constant lists",
                "SELECT ?p WHERE { " + person + "}"));
        q.add(new Query("class-3", "the same, of the class Person: one of the three lists is the whole class",
                "SELECT ?p WHERE { " + person + "; a o:Person }"));
        q.add(new Query("class-attrs", "class-3, with a label and an optional birth date per match",
                "SELECT ?p ?n ?b WHERE { " + person + "; a o:Person ; rdfs:label ?n OPTIONAL { ?p o:birthDate ?b } }"));
        q.add(new Query("class-large", "products of one category in stock: three long lists, a large answer",
                "SELECT ?x WHERE { " + product + "}"));
        q.add(new Query("class-count", "class-large, counted",
                "SELECT (COUNT(*) AS ?n) WHERE { " + product + "}"));
        q.add(new Query("class-3-count", "class-3, counted: a selective intersection of long lists",
                "SELECT (COUNT(*) AS ?n) WHERE { " + person + "; a o:Person }"));
        q.add(new Query("class-value", "observations of one property above a value (xsd:double)",
                "SELECT ?obs ?v WHERE { ?obs a o:Observation ; o:observedProperty <" + c.topProperty
                        + "> ; o:hasResult ?v FILTER(?v > 60) }"));
        q.add(new Query("class-value-int", "companies of one industry with at least 100 employees (xsd:integer)",
                "SELECT ?co ?n WHERE { ?co a o:Company ; o:industry <" + c.topIndustry
                        + "> ; o:numberOfEmployees ?n FILTER(?n >= 100) }"));
        // About 9 % of the results pass: some 22,000 values, more than the 10,000 cells a range is
        // counted to (O25), so the count sends it to the merge plan although the range would
        // still drive well. What the cap gives up.
        q.add(new Query("class-value-mid", "class-value with a condition one result in eleven passes (?v > 40)",
                "SELECT ?obs ?v WHERE { ?obs a o:Observation ; o:observedProperty <" + c.topProperty
                        + "> ; o:hasResult ?v FILTER(?v > 40) }"));
        // The value condition keeps nine values in ten: a value range is the wrong driver here,
        // and O14's fixed estimate (a tenth of the predicate) said otherwise. Its count (O25) doesn't.
        q.add(new Query("class-value-wide", "class-value with a condition most results pass (?v > 0)",
                "SELECT ?obs ?v WHERE { ?obs a o:Observation ; o:observedProperty <" + c.topProperty
                        + "> ; o:hasResult ?v FILTER(?v > 0) }"));
        if (estimates) {
            final List<String> joins = List.of("star-in", "star-optional", "class-2", "class-3",
                    "class-value", "class-value-mid", "class-value-wide", "range-double");
            q.removeIf(query -> !joins.contains(query.name));
            addProbes(q, c);
        }
        return withPrefixes(generator, q);
    }

    /** Independent counts for the inputs to the joins. Reading these adds no work to a traced user query. */
    private static void addProbes(final List<Query> queries, final Constants c) {
        final String employer = "?p o:worksFor <" + c.popularEmployer + ">";
        final String country = "?p o:nationality <" + c.topCountry + ">";
        final String member = "?p o:memberOf <" + c.popularEmployer + ">";
        queries.add(probe("employer", employer));
        queries.add(probe("country", country));
        queries.add(probe("people", "?p a o:Person"));
        queries.add(probe("incoming", "?p o:knows <" + c.popularPerson + ">"));
        queries.add(probe("employer-label", employer + " . ?p rdfs:label ?n"));
        queries.add(probe("with-email", employer + " . ?p o:email ?e"));
        queries.add(probe("optional-email", employer + " OPTIONAL { ?p o:email ?e }"));
        queries.add(probe("member", member));
        queries.add(probe("member-country", member + " . " + country));
        queries.add(probe("observations", "?obs a o:Observation"));
        queries.add(probe("property", "?obs o:observedProperty <" + c.topProperty + ">"));
        queries.add(probe("results", "?obs o:hasResult ?v"));
        queries.add(probe("range-mid", "?obs o:hasResult ?v FILTER(?v > 40)"));
        queries.add(probe("range-wide", "?obs o:hasResult ?v FILTER(?v > 0)"));
    }

    private static Query probe(final String name, final String pattern) {
        return new Query(name, "cardinality of " + name, "SELECT * WHERE { " + pattern + " }");
    }

    private static List<Query> withPrefixes(final EntityGenerator generator, final List<Query> q) {
        final String prefixes = "PREFIX o: <" + generator.config().ontology("") + ">\n"
                + "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>\n"
                + "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n"
                + "PREFIX text: <urn:tripatha:text#>\n"
                + "PREFIX geo: <http://www.opengis.net/ont/geosparql#>\n"
                + "PREFIX geof: <http://www.opengis.net/def/function/geosparql/>\n";
        return q.stream().map(x -> x.perRun == null ? new Query(x.name, x.purpose, prefixes + x.sparql)
                : new Query(x.name, x.purpose, prefixes + x.sparql, run -> prefixes + x.perRun.apply(run))).toList();
    }

    /** Keep the extra estimate probes out of the timed default and all suites. */
    private List<Query> suites(final EntityGenerator generator) {
        if (settings.suite.equals("estimates")) {
            return suite(generator, true);
        }
        final List<Query> q = new ArrayList<>();
        if (!settings.suite.equals("selective")) {
            q.addAll(suite(generator, false));
        }
        if (!settings.suite.equals("default")) {
            q.addAll(selective(generator, settings.anchors, settings.anchorRange, settings.sameAnchors));
        }
        return q;
    }

    // ---- the selective suite ----

    /**
     * The entities the selective suite starts from are among the dataset's first {@code --anchor-range}
     * (by default 10M, which every size from about 75M triples up holds, so 500M and 1B draw the same
     * ones, and a cold pass reads about 1 % of them): a person's, a review's or a product's own
     * statements don't depend on the dataset's size (EntityGeneratorTest), and their IRIs are hashes
     * of their index, so they lie anywhere in the store's key space.
     */
    static final long ANCHOR_RANGE = 10_000_000;

    /**
     * The selective suite (ARCH.md 20.8, M3): queries whose answers don't grow with the store, so
     * what grows between two sizes is the cost of reaching the same answer. Each starts from
     * {@code k} anchors among the first {@code range} entities: persons, a person's e-mail address,
     * or reviews, and follows only their
     * outgoing links. Their own statements are the same at every size, and the number of their
     * links too; a link's target changes, so the rows past a link stay about the same. Classes,
     * value ranges, text, geo and incoming links all grow with the store, so no query here reads
     * one, except {@code sel-class}, whose answer is constant only if the anchors drive it.
     *
     * <p>Each run draws its own anchors, from its index, so a run reads keys no earlier run read
     * (a cold read of each, as far as the store's caches go); {@code same} reuses run 0's on every
     * run (warm). The same run index, number of anchors and range draw the same anchors at every
     * size that holds the range.
     */
    private static List<Query> selective(final EntityGenerator generator, final int k, final long range, final boolean same) {
        final Anchors a = new Anchors(generator, k, range);
        final GenConfig c = generator.config();
        final String email = c.ontology("email");
        final String knows = c.ontology("knows");
        final String worksFor = c.ontology("worksFor");
        final String nationality = c.ontology("nationality");
        final java.util.function.Predicate<List<RyaStatement>> any = st -> true;
        final java.util.function.Predicate<List<RyaStatement>> hasEmail = st -> Anchors.has(st, email);
        final java.util.function.Predicate<List<RyaStatement>> hasFriend = st -> Anchors.has(st, knows);
        final java.util.function.Predicate<List<RyaStatement>> hasEmailAndEmployer = st -> Anchors.has(st, email)
                && Anchors.has(st, worksFor);
        // The most common nationality among the anchors' persons: its list is long, and must not drive.
        final String country = a.topObject(nationality);
        final List<Query> q = new ArrayList<>();
        q.add(a.query("sel-lookup", "anchored persons, every statement: one range each", same,
                run -> "SELECT ?s ?p ?o WHERE { VALUES ?s { " + a.iris(run, "lookup", EntityClass.PERSON, any) + " } ?s ?p ?o }"));
        q.add(a.query("sel-email", "persons by their e-mail address: one value each in po", same,
                run -> "SELECT ?p WHERE { VALUES ?e { " + a.values(run, "email", EntityClass.PERSON, hasEmail, email)
                        + " } ?p o:email ?e }"));
        q.add(a.query("sel-star", "anchored persons' names and optional birth date (entity prefetch)", same,
                run -> "SELECT ?p ?n ?f ?b WHERE { VALUES ?p { " + a.iris(run, "star", EntityClass.PERSON, any)
                        + " } ?p rdfs:label ?n ; o:familyName ?f OPTIONAL { ?p o:birthDate ?b } }"));
        q.add(a.query("sel-friends", "one outgoing hop, then the target's label", same,
                run -> "SELECT ?p ?f ?n WHERE { VALUES ?p { " + a.iris(run, "friends", EntityClass.PERSON, hasFriend)
                        + " } ?p o:knows ?f . ?f rdfs:label ?n }"));
        q.add(a.query("sel-chain", "two outgoing hops from reviews: product, manufacturer, its label", same,
                run -> "SELECT ?r ?x ?m ?l WHERE { VALUES ?r { " + a.iris(run, "chain", EntityClass.REVIEW, any)
                        + " } ?r o:reviewOf ?x . ?x o:manufacturer ?m . ?m rdfs:label ?l }"));
        q.add(a.query("sel-email-employer", "a person by e-mail address, then the employer's label", same,
                run -> "SELECT ?p ?org ?l WHERE { VALUES ?e { " + a.values(run, "employer", EntityClass.PERSON,
                        hasEmailAndEmployer, email) + " } ?p o:email ?e ; o:worksFor ?org . ?org rdfs:label ?l }"));
        q.add(a.query("sel-unused", "anchored persons' labels, their friends counted, not read (O26)", same,
                run -> "SELECT ?p ?n WHERE { VALUES ?p { " + a.iris(run, "unused", EntityClass.PERSON, hasFriend)
                        + " } ?p rdfs:label ?n ; o:knows ?f }"));
        q.add(a.query("sel-class", "anchored persons of the most common nationality: the class and country lists must not drive",
                same, run -> "SELECT ?p WHERE { VALUES ?p { " + a.iris(run, "class", EntityClass.PERSON, any)
                        + " } ?p a o:Person ; o:nationality <" + country + "> }"));
        return withPrefixes(generator, q);
    }

    /** The selective suite's anchors: {@code k} distinct entities per run and query, drawn from (seed, run, query). */
    private static final class Anchors {
        private final EntityGenerator generator;
        private final int k;
        private final long range;
        private final Map<String, List<Long>> drawn = new HashMap<>();

        Anchors(final EntityGenerator generator, final int k, final long range) {
            this.generator = generator;
            this.k = k;
            this.range = Math.min(range, generator.config().entities());
        }

        Query query(final String name, final String purpose, final boolean same, final IntFunction<String> text) {
            final IntFunction<String> perRun = same ? run -> text.apply(0) : text;
            return new Query(name, purpose, perRun.apply(0), perRun);
        }

        static boolean has(final List<RyaStatement> statements, final String predicate) {
            return statements.stream().anyMatch(st -> st.getPredicate().getData().equals(predicate));
        }

        /** The run's anchors for this query: entities of the class whose statements pass the test. */
        List<Long> entities(final int run, final String salt, final EntityClass c,
                final java.util.function.Predicate<List<RyaStatement>> wanted) {
            return drawn.computeIfAbsent(run + "/" + salt, key -> {
                // The number of anchors is in the seed too: a pass with 1 anchor doesn't reread the first of a pass with 100.
                final long seed = org.tripatha.loader.gen.SplitMix64.mix64(generator.config().seed() ^ salt.hashCode() * 0x9E3779B97F4A7C15L
                        ^ (run + 1L) * 0xC2B2AE3D27D4EB4FL ^ (long) k * 0x165667B19E3779F9L);
                final java.util.LinkedHashSet<Long> out = new java.util.LinkedHashSet<>();
                for (long attempt = 0; out.size() < k; attempt++) {
                    if (attempt > 1_000L * k + 10_000) {
                        throw new IllegalStateException("the dataset has too few " + c + " entities for " + k + " anchors");
                    }
                    final long e = Long.remainderUnsigned(org.tripatha.loader.gen.SplitMix64.mix64(seed + attempt), range);
                    if (generator.classOf(e) == c && !out.contains(e) && wanted.test(generator.generate(e))) {
                        out.add(e);
                    }
                }
                return List.copyOf(out);
            });
        }

        String iris(final int run, final String salt, final EntityClass c, final java.util.function.Predicate<List<RyaStatement>> wanted) {
            return entities(run, salt, c, wanted).stream().map(e -> "<" + generator.config().entity(e) + ">")
                    .collect(Collectors.joining(" "));
        }

        /** The anchors' values of a predicate, as literals (one per anchor: its first). */
        String values(final int run, final String salt, final EntityClass c, final java.util.function.Predicate<List<RyaStatement>> wanted,
                final String predicate) {
            return entities(run, salt, c, wanted).stream().map(e -> generator.generate(e).stream()
                    .filter(st -> st.getPredicate().getData().equals(predicate)).findFirst().orElseThrow())
                    .map(st -> "\"" + st.getObject().getData().replace("\\", "\\\\").replace("\"", "\\\"") + "\"")
                    .collect(Collectors.joining(" "));
        }

        /** The most common object of a predicate among the dataset's first persons. */
        String topObject(final String predicate) {
            final Map<String, Integer> counts = new HashMap<>();
            for (long e = 0; e < Math.min(range, 20_000); e++) {
                if (generator.classOf(e) == EntityClass.PERSON) {
                    for (final RyaStatement st : generator.generate(e)) {
                        if (st.getPredicate().getData().equals(predicate)) {
                            counts.merge(st.getObject().getData(), 1, Integer::sum);
                        }
                    }
                }
            }
            return counts.entrySet().stream().max(Map.Entry.<String, Integer>comparingByValue().thenComparing(Map.Entry.comparingByKey()))
                    .orElseThrow().getKey();
        }
    }

    /** Constants for the suite, from the first entities of the dataset. */
    private record Constants(String popularPerson, String popularEmployer, String popularManufacturer,
            long populationThreshold, String windowStart, String windowEnd, String skuPrefix, String word, String commonWord,
            String rareWord, String box,
            String topCountry, String topCategory, String topProperty, String topIndustry) {

        static Constants pick(final EntityGenerator generator, final long sample) {
            final GenConfig c = generator.config();
            final Map<String, Integer> knows = new HashMap<>();
            final Map<String, Integer> employers = new HashMap<>();
            final Map<String, Integer> manufacturers = new HashMap<>();
            final Map<String, Integer> countries = new HashMap<>();
            final Map<String, Integer> categories = new HashMap<>();
            final Map<String, Integer> properties = new HashMap<>();
            final Map<String, Integer> industries = new HashMap<>();
            final List<Long> populations = new ArrayList<>();
            final List<String> skus = new ArrayList<>();
            Instant time = null;
            String word = null;
            String point = null;
            final Map<String, Integer> commentWords = new HashMap<>();
            for (long e = 0; e < Math.min(sample, c.entities()); e++) {
                for (final RyaStatement st : generator.generate(e)) {
                    final String p = st.getPredicate().getData();
                    final String v = st.getObject().getData();
                    if (p.equals(c.ontology("knows"))) {
                        knows.merge(v, 1, Integer::sum);
                    } else if (p.equals(c.ontology("worksFor"))) {
                        employers.merge(v, 1, Integer::sum);
                    } else if (p.equals(c.ontology("manufacturer"))) {
                        manufacturers.merge(v, 1, Integer::sum);
                    } else if (p.equals(c.ontology("nationality"))) {
                        countries.merge(v, 1, Integer::sum);
                    } else if (p.equals(c.ontology("category"))) {
                        categories.merge(v, 1, Integer::sum);
                    } else if (p.equals(c.ontology("observedProperty"))) {
                        properties.merge(v, 1, Integer::sum);
                    } else if (p.equals(c.ontology("industry"))) {
                        industries.merge(v, 1, Integer::sum);
                    } else if (p.equals(c.ontology("population"))) {
                        populations.add(Long.parseLong(v));
                    } else if (p.equals(c.ontology("sku"))) {
                        skus.add(v);
                    } else if (time == null && p.equals(c.ontology("resultTime"))) {
                        time = Instant.parse(v);
                    } else if (word == null && p.equals(c.ontology("givenName")) && v.matches("[A-Za-z]{5,}")) {
                        word = v.toLowerCase(Locale.ROOT);
                    }
                    if (point == null && v.startsWith("POINT")) {
                        point = v;
                    }
                    if (p.equals(org.eclipse.rdf4j.model.vocabulary.RDFS.COMMENT.stringValue())) {
                        for (final String w : new java.util.HashSet<>(org.tripatha.store.index.text.TextAnalyzer.terms(v))) {
                            commentWords.merge(w, 1, Integer::sum);
                        }
                    }
                }
            }
            if (time == null || word == null || point == null || populations.isEmpty() || skus.isEmpty()) {
                throw new IllegalStateException("the dataset is too small for the suite");
            }
            populations.sort(null);
            final Instant start = time.truncatedTo(ChronoUnit.HOURS);
            final String[] lonLat = point.substring(point.indexOf('(') + 1, point.indexOf(')')).trim().split("\\s+");
            final double lon = Double.parseDouble(lonLat[0]);
            final double lat = Double.parseDouble(lonLat[1]);
            final String box = String.format(Locale.ROOT, "POLYGON((%f %f, %f %f, %f %f, %f %f, %f %f))", lon - 1, lat - 1, lon + 1,
                    lat - 1, lon + 1, lat + 1, lon - 1, lat + 1, lon - 1, lat - 1);
            // The most common comment word, and one about 20 times rarer that still has more postings than a probe reads
            // and shares comments with it (a comment is in one language: words of two languages never meet).
            final double scale = (double) c.entities() / Math.min(sample, c.entities());
            final String commonWord = top(commentWords);
            final int common = commentWords.get(commonWord);
            final Map<String, Integer> together = new HashMap<>();
            for (long e = 0; e < Math.min(sample, c.entities()); e++) {
                for (final RyaStatement st : generator.generate(e)) {
                    if (st.getPredicate().getData().equals(org.eclipse.rdf4j.model.vocabulary.RDFS.COMMENT.stringValue())) {
                        final java.util.Set<String> words = new java.util.HashSet<>(
                                org.tripatha.store.index.text.TextAnalyzer.terms(st.getObject().getData()));
                        if (words.contains(commonWord)) {
                            words.forEach(w -> together.merge(w, 1, Integer::sum));
                        }
                    }
                }
            }
            final String rareWord = commentWords.entrySet().stream()
                    .filter(e -> e.getKey().length() >= 4 && e.getValue() * scale > 2_000 && e.getValue() <= common / 20
                            && together.getOrDefault(e.getKey(), 0) >= 20)
                    .max(Map.Entry.<String, Integer>comparingByValue().thenComparing(Map.Entry.comparingByKey()))
                    .map(Map.Entry::getKey).orElse(commonWord);
            return new Constants(top(knows), top(employers), top(manufacturers),
                    populations.get((int) (populations.size() * 0.99)), start.toString(), start.plus(Duration.ofHours(1)).toString(),
                    skuPrefix(skus), word, commonWord, rareWord, box, top(countries), top(categories), top(properties), top(industries));
        }

        private static String top(final Map<String, Integer> counts) {
            return counts.entrySet().stream().max(Map.Entry.comparingByValue()).orElseThrow().getKey();
        }

        /** The shortest prefix of the first SKU shared by at most 0.5 % of the sample's SKUs. */
        private static String skuPrefix(final List<String> skus) {
            final String first = skus.get(0);
            for (int len = "SKU-".length() + 1; len < first.length(); len++) {
                final String prefix = first.substring(0, len);
                if (skus.stream().filter(s -> s.startsWith(prefix)).count() <= Math.max(2, skus.size() / 200)) {
                    return prefix;
                }
            }
            return first;
        }
    }

    // ---- measuring ----

    /** A named set of store settings the suite is run under, on top of {@code --conf}. */
    record Variant(String name, Map<String, String> conf) {
    }

    /**
     * One query under one variant: rows, and per timed run the wall time, the CPU time of the thread
     * that ran the query, and the CPU time of the whole JVM.
     */
    record Result(Query query, Variant variant, long rows, boolean rowsDiffer, double[] ms, double[] cpuMs, double[] jvmCpuMs,
            Traced traced, Profile profile) {
        double p50() {
            return percentile(ms, 0.5);
        }

        double p90() {
            return percentile(ms, 0.9);
        }

        double cpuP50() {
            return percentile(cpuMs, 0.5);
        }

        double jvmCpuP50() {
            return percentile(jvmCpuMs, 0.5);
        }

        private static double percentile(final double[] values, final double p) {
            final double[] sorted = values.clone();
            Arrays.sort(sorted);
            return sorted[Math.min(sorted.length - 1, (int) Math.ceil(p * sorted.length) - 1)];
        }
    }

    /** What one traced run did in storage. */
    record Traced(long scans, long ranges, long cells, double storageMs, double wallMs) {
    }

    private static final ThreadMXBean THREADS = ManagementFactory.getThreadMXBean();
    private static final com.sun.management.OperatingSystemMXBean OS =
            (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

    /**
     * Runs a query under every variant: the warm-up runs, then the timed runs alternating between
     * the variants (so drift in the machine's state affects them alike), then the profile and the
     * traced run of each.
     */
    private List<Result> measure(final Map<Variant, SailRepository> repos, final Query q, final RegressionRun regression)
            throws Exception {
        final List<Variant> variants = new ArrayList<>(repos.keySet());
        final int n = variants.size();
        final long[] rows = new long[n];
        // Runs are numbered from the first warm-up: a selective query draws its anchors from that number,
        // the same for every variant, so variants read the same anchors and their rows compare.
        for (int j = 0; j < n; j++) {
            for (int i = 0; i < settings.warmup; i++) {
                rows[j] = execute(repos.get(variants.get(j)), q.text(i));
            }
        }
        if (q.varies()) {
            Arrays.fill(rows, 0);
        }
        final double[][] ms = new double[n][settings.runs];
        final double[][] cpu = new double[n][settings.runs];
        final double[][] jvm = new double[n][settings.runs];
        final long[][] timedRows = regression == null ? null : new long[n][settings.runs];
        for (int i = 0; i < settings.runs; i++) {
            final String text = q.text(settings.warmup + i);
            for (int slot = 0; slot < n; slot++) {
                final int j = regression == null ? slot : (slot + i) % n;
                final long c0 = THREADS.getCurrentThreadCpuTime();
                final long p0 = OS.getProcessCpuTime();
                final long t0 = System.nanoTime();
                final long got = execute(repos.get(variants.get(j)), text);
                ms[j][i] = (System.nanoTime() - t0) / 1e6;
                cpu[j][i] = (THREADS.getCurrentThreadCpuTime() - c0) / 1e6;
                jvm[j][i] = (OS.getProcessCpuTime() - p0) / 1e6;
                rows[j] = q.varies() ? rows[j] + got : got;
                if (regression != null) {
                    timedRows[j][i] = got;
                }
            }
        }
        final List<Result> results = new ArrayList<>(n);
        for (int j = 0; j < n; j++) {
            final SailRepository repo = repos.get(variants.get(j));
            Profile profile = null;
            if (settings.profile) {
                final Recording recording = startRecording();
                try {
                    for (int i = 0; i < settings.runs; i++) {
                        execute(repo, q.text(settings.warmup + settings.runs + 1 + i));
                    }
                } finally {
                    recording.stop();
                }
                profile = Profile.of(recording, settings.out.resolve(q.name + "-" + j + ".jfr"));
            }
            final Traced traced = regression == null ? traced(repo, q)
                    : regression.verify(q, variants.get(j), timedRows[j], text -> signature(repo, text));
            final Result r = new Result(q, variants.get(j), rows[j], rows[j] != rows[0], ms[j], cpu[j], jvm[j], traced, profile);
            if (regression != null) {
                regression.samples(r, j, timedRows[j]);
            }
            results.add(r);
            out.printf(Locale.ROOT, "%-14s %-10s %,8d rows%s  p50 %9.1f ms  query CPU %8.1f ms  JVM CPU %8.1f ms  %,7d ranges  %,10d cells%n",
                    q.name, n == 1 ? "" : variants.get(j).name(), rows[j], r.rowsDiffer ? " (DIFFERENT)" : "", r.p50(), r.cpuP50(),
                    r.jvmCpuP50(), traced.ranges, traced.cells);
        }
        return results;
    }

    private void explain(final String backend, final List<Query> suite, final Map<Variant, SailRepository> repos)
            throws IOException {
        final Path path = settings.out.resolve(backend + "-" + LocalDateTime.now().format(STAMP) + "-plans.txt");
        try (var writer = Files.newBufferedWriter(path)) {
            writer.write("Backend " + backend + ", dataset " + settings.triples + ", suite " + settings.suite + "\n");
            for (final Query query : suite) {
                for (final var entry : repos.entrySet()) {
                    final String label = query.name + " [" + entry.getKey().name + "]";
                    final BenchmarkTrace report = new BenchmarkTrace();
                    final long rows;
                    try (StoreTrace.Scope scope = StoreTrace.start(report)) {
                        rows = execute(entry.getValue(), query.text(0));
                    }
                    writer.write("\n## " + label + "\n" + report.render(rows));
                    out.println(label + " rows=" + rows);
                }
            }
        }
        out.println("Plans: " + path);
    }

    private ResultSignature signature(final SailRepository repo, final String sparql) {
        try (RepositoryConnection conn = repo.getConnection();
                TupleQueryResult result = evaluate(conn, sparql)) {
            return ResultSignature.read(result);
        }
    }

    private TupleQueryResult evaluate(final RepositoryConnection conn, final String sparql) {
        final TupleQuery tq = conn.prepareTupleQuery(sparql);
        tq.setMaxExecutionTime(settings.timeoutSeconds);
        return tq.evaluate();
    }

    private long execute(final SailRepository repo, final String sparql) {
        try (RepositoryConnection conn = repo.getConnection();
                TupleQueryResult result = evaluate(conn, sparql)) {
            long n = 0;
            while (result.hasNext()) {
                result.next();
                n++;
            }
            return n;
        }
    }

    /** One more run, traced: a traced query runs exactly like an untraced one (QueryTraceIT). */
    private Traced traced(final SailRepository repo, final Query q) {
        final BenchmarkTrace trace = new BenchmarkTrace();
        // Its own anchors, the same whether or not the profile ran.
        final String text = q.text(settings.warmup + settings.runs);
        final long t0 = System.nanoTime();
        try (StoreTrace.Scope scope = StoreTrace.start(trace)) {
            execute(repo, text);
        } catch (final Exception e) {
            throw new IllegalStateException(q.name + ": " + e.getMessage(), e);
        }
        final double wall = (System.nanoTime() - t0) / 1e6;
        return trace.totals(wall);
    }

    // ---- profiling ----

    private static Recording startRecording() {
        final Recording r = new Recording();
        // CPU samples only: threads waiting on the network or a lock are not sampled.
        r.enable("jdk.ExecutionSample").withPeriod(Duration.ofMillis(1));
        r.start();
        return r;
    }

    /** Where the CPU time of the profiled runs went: by kind of code, and the busiest methods. */
    record Profile(int samples, Map<String, Integer> byArea, List<Map.Entry<String, Integer>> topOwn,
            List<Map.Entry<String, Integer>> topSelf) {

        static Profile of(final Recording recording, final Path file) throws IOException {
            recording.dump(file);
            recording.close();
            final Map<String, Integer> areas = new LinkedHashMap<>();
            final Map<String, Integer> own = new HashMap<>();
            final Map<String, Integer> self = new HashMap<>();
            int samples = 0;
            for (final RecordedEvent e : RecordingFile.readAllEvents(file)) {
                if (!e.getEventType().getName().equals("jdk.ExecutionSample") || e.getStackTrace() == null
                        || e.getStackTrace().getFrames().isEmpty()) {
                    continue;
                }
                final var thread = e.getThread("sampledThread");
                if (thread != null && thread.getJavaName() != null && thread.getJavaName().startsWith("JFR")) {
                    continue;
                }
                final List<RecordedFrame> frames = e.getStackTrace().getFrames();
                samples++;
                self.merge(method(frames.get(0)), 1, Integer::sum);
                final RecordedFrame first = firstOwn(frames);
                areas.merge(area(frames, first), 1, Integer::sum);
                if (first != null) {
                    own.merge(method(first), 1, Integer::sum);
                }
            }
            Files.deleteIfExists(file);
            return new Profile(samples, areas, top(own, 8), top(self, 8));
        }

        private static List<Map.Entry<String, Integer>> top(final Map<String, Integer> counts, final int n) {
            return counts.entrySet().stream().sorted(Map.Entry.<String, Integer>comparingByValue().reversed()).limit(n).toList();
        }

        private static String method(final RecordedFrame f) {
            final String type = f.getMethod().getType().getName();
            return type.substring(type.lastIndexOf('.') + 1) + "." + f.getMethod().getName();
        }

        /** The innermost frame that isn't the JDK or a general-purpose library: who asked for the work. */
        private static RecordedFrame firstOwn(final List<RecordedFrame> frames) {
            for (final RecordedFrame f : frames) {
                final String t = f.getMethod().getType().getName();
                if (!(t.startsWith("java.") || t.startsWith("javax.") || t.startsWith("jdk.") || t.startsWith("sun.")
                        || t.startsWith("com.sun.") || t.startsWith("com.google.common.") || t.startsWith("org.apache.commons."))) {
                    return f;
                }
            }
            return null;
        }

        private static String area(final List<RecordedFrame> frames, final RecordedFrame first) {
            for (final RecordedFrame f : frames) {
                final String t = f.getMethod().getType().getName();
                if (t.startsWith("org.apache.hadoop.hbase.regionserver") || t.startsWith("org.apache.accumulo.tserver")) {
                    return "storage server (in this JVM)";
                }
            }
            if (first == null) {
                return "JDK";
            }
            final String t = first.getMethod().getType().getName();
            if (t.startsWith("org.rocksdb.")) {
                return "storage: RocksDB";
            }
            if (t.startsWith("org.apache.accumulo.") || t.startsWith("org.apache.hadoop.hbase.") || t.startsWith("org.apache.thrift.")
                    || t.startsWith("org.apache.hadoop.")) {
                return "storage: client";
            }
            if (t.startsWith("org.tripatha.rocksdb.") || t.startsWith("org.tripatha.accumulo.") || t.startsWith("org.tripatha.hbase.")) {
                return "Tripatha: backend";
            }
            if (t.startsWith("org.tripatha.store.") || t.startsWith("org.tripatha.api.")) {
                return "Tripatha: store, decoding";
            }
            if (t.startsWith("org.tripatha.")) {
                return "Tripatha: query";
            }
            if (t.startsWith("org.eclipse.rdf4j.")) {
                return "RDF4J";
            }
            return "other";
        }
    }

    // ---- reporting ----

    private void report(final String backend, final GenConfig gen, final List<Result> results, final Path directory,
            final RegressionRun regression) throws IOException {
        final Map<String, Double> baseline = settings.baseline == null ? Map.of()
                : regression == null ? readBaseline(settings.baseline) : regression.baselineTimes();
        final boolean variants = regression != null || settings.variants.size() > 1;
        final Variant first = settings.variants.get(0);
        final StringBuilder md = new StringBuilder();
        md.append("# Join benchmark, ").append(backend).append("\n\n");
        if (regression != null) {
            md.append(regression.summary());
        }
        md.append(String.format(Locale.ROOT, "%s, %,d entities (about %s triples), %d warm-up and %d timed runs per query, "
                + "%d processors, Java %s.%s%s%n", LocalDateTime.now().truncatedTo(ChronoUnit.SECONDS), gen.entities(), settings.triples,
                settings.warmup, settings.runs, Runtime.getRuntime().availableProcessors(), Runtime.version(),
                settings.suite.equals("default") ? "" : settings.suite.equals("estimates") ? " Estimate probes."
                        : String.format(Locale.ROOT, " Suite: %s, %d anchors among the first %,d entities, %s.",
                        settings.suite, settings.anchors, Math.min(settings.anchorRange, gen.entities()),
                        settings.sameAnchors ? "the same on every run" : "new on every run"),
                settings.conf.isEmpty() ? "" : " Settings: " + settings.conf + "."));
        md.append("\nTables on disk: ").append(tableSizes).append(".\n");
        if (variants) {
            md.append("\n### Strategies\n\n").append(settings.variants.stream()
                    .map(v -> "`" + v.name() + "` " + (v.conf().isEmpty() ? "(no change)" : v.conf().toString()))
                    .collect(Collectors.joining(", "))).append(".\n");
        }
        md.append('\n');
        md.append("| Query |").append(variants ? " Variant |" : " What it exercises |").append(" Rows | p50 ms | p90 ms |")
                .append(variants ? " vs `" + first.name() + "` |" : "").append(baseline.isEmpty() ? "" : " p50 vs baseline |")
                .append(" Query CPU ms | JVM CPU ms | Scans | Ranges | Cells | Storage % |\n");
        md.append("|---|---|---|---|---|").append(variants ? "---|" : "").append(baseline.isEmpty() ? "" : "---|")
                .append("---|---|---|---|---|---|\n");
        final StringBuilder csv = new StringBuilder("query,variant,rows,p50_ms,p90_ms,cpu_ms,jvm_cpu_ms,scans,ranges,cells,storage_ms,wall_ms\n");
        final Map<String, Double> firstP50 = new HashMap<>();
        for (final Result r : results) {
            if (r.variant.equals(first)) {
                firstP50.put(r.query.name, r.p50());
            }
        }
        for (final Result r : results) {
            final Traced t = r.traced;
            md.append(String.format(Locale.ROOT, "| %s | %s | %,d%s | %.1f | %.1f |", r.query.name,
                    variants ? r.variant.name() : r.query.purpose, r.rows, r.rowsDiffer ? " ≠" : "", r.p50(), r.p90()));
            if (variants) {
                final Double f = firstP50.get(r.query.name);
                md.append(r.variant.equals(first) || f == null ? " — |" : String.format(Locale.ROOT, " %+.0f %% |", 100 * (r.p50() - f) / f));
            }
            if (!baseline.isEmpty()) {
                Double b = baseline.get(r.query.name + "|" + r.variant.name());
                if (b == null && regression == null) {
                    b = baseline.get(r.query.name);
                }
                md.append(b == null ? " — |" : String.format(Locale.ROOT, " %+.0f %% |", 100 * (r.p50() - b) / b));
            }
            md.append(String.format(Locale.ROOT, " %.1f | %.1f | %,d | %,d | %,d | %.0f |%n", r.cpuP50(), r.jvmCpuP50(), t.scans, t.ranges,
                    t.cells, t.wallMs == 0 ? 0 : Math.min(100, 100 * t.storageMs / t.wallMs)));
            csv.append(String.format(Locale.ROOT, "%s,%s,%d,%.3f,%.3f,%.3f,%.3f,%d,%d,%d,%.3f,%.3f%n", r.query.name, r.variant.name(), r.rows,
                    r.p50(), r.p90(), r.cpuP50(), r.jvmCpuP50(), t.scans, t.ranges, t.cells, t.storageMs, t.wallMs));
        }
        md.append("""

                - **Query CPU** is the CPU time of the thread that ran the query (median of the timed runs). It waited for the rest \
                of its wall time: on the store, or on scanner threads.
                - **JVM CPU** is the CPU time of the whole JVM over the same runs: scanner threads, and a store running in this \
                JVM (RocksDB, the HBase test cluster). The Accumulo test cluster's tablet server runs in another process, so its \
                work is not in it.
                - **Storage %** is the time the traced run spent in storage calls, summed over its scans, against its wall time. \
                It includes the client's work on every cell returned. Concurrent scans can add up to more than the wall time, so it \
                is capped at 100.
                """);
        if (results.stream().anyMatch(r -> r.query.varies())) {
            md.append(String.format(Locale.ROOT, "- **The selective queries** (`sel-`, ARCH.md 20.8) start from %d anchor%s each, %s. "
                    + "Their **Rows** are the total over the timed runs. The traced run reads %s. "
                    + "The same --warmup and --runs draw the same anchors at every size of the dataset.%n", settings.anchors,
                    settings.anchors == 1 ? "" : "s",
                    settings.sameAnchors ? "the same on every run (warm)" : "drawn afresh for every run (cold)",
                    regression == null ? "its own anchors" : "the first timed anchors"));
        }
        if (results.stream().anyMatch(r -> r.rowsDiffer)) {
            md.append("- **≠** marks variants that returned a different number of rows than the first.\n");
        }
        if (results.stream().anyMatch(r -> r.profile != null)) {
            md.append("\n## Where the CPU time goes\n\nCPU samples of extra runs (threads waiting on the network or a lock are not "
                    + "sampled), by the innermost frame that isn't the JDK (so a `HashMap.get` counts for the code that called it).\n");
            for (final Result r : results) {
                final Profile p = r.profile;
                if (p == null || p.samples == 0) {
                    continue;
                }
                md.append("\n### ").append(r.query.name).append(variants ? " (" + r.variant.name() + ")" : "").append(", ")
                        .append(p.samples).append(" samples\n\n");
                md.append(p.byArea.entrySet().stream().sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                        .map(e -> String.format(Locale.ROOT, "- %s: %.0f %%", e.getKey(), 100.0 * e.getValue() / p.samples))
                        .collect(Collectors.joining("\n")));
                md.append("\n\nBusiest own frames: ").append(p.topOwn.stream()
                        .map(e -> String.format(Locale.ROOT, "`%s` %.0f %%", e.getKey(), 100.0 * e.getValue() / p.samples))
                        .collect(Collectors.joining(", ")));
                md.append("\n\nBusiest methods: ").append(p.topSelf.stream()
                        .map(e -> String.format(Locale.ROOT, "`%s` %.0f %%", e.getKey(), 100.0 * e.getValue() / p.samples))
                        .collect(Collectors.joining(", "))).append('\n');
            }
        }
        final String name = backend + "-" + LocalDateTime.now().format(STAMP);
        final Path mdFile = directory.resolve(regression == null ? name + ".md" : "report.md");
        Files.writeString(mdFile, md, StandardCharsets.UTF_8);
        Files.writeString(directory.resolve(regression == null ? name + ".csv" : "results.csv"), csv, StandardCharsets.UTF_8);
        out.println();
        out.println(md);
        out.println("Report: " + mdFile.toAbsolutePath() + (regression == null
                ? " (and .csv; pass it as --baseline to compare a later run)" : " (pass its directory as --baseline)"));
    }

    /** p50 by query, and by query and variant when the report has variants (older reports have none). */
    static Map<String, Double> readBaseline(final Path csv) throws IOException {
        final Map<String, Double> m = new HashMap<>();
        final List<String> lines = Files.readAllLines(csv, StandardCharsets.UTF_8);
        final boolean withVariant = lines.get(0).startsWith("query,variant,");
        for (final String line : lines.subList(1, lines.size())) {
            final String[] f = line.split(",");
            if (withVariant) {
                m.put(f[0] + "|" + f[1], Double.parseDouble(f[3]));
                m.putIfAbsent(f[0], Double.parseDouble(f[3]));
            } else {
                m.put(f[0], Double.parseDouble(f[2]));
            }
        }
        return m;
    }

    // ---- settings ----

    record Settings(String triples, int warmup, int runs, int timeoutSeconds, int loadThreads, boolean profile, Path out,
            Path baseline, List<String> only, Map<String, String> conf, List<Variant> variants, boolean entityIndex,
            Path writeQueries, boolean loadOnly, boolean bulk, boolean fixedCost, String prefix, List<String> store,
            boolean scanRates, int lookups, String entityShards, String suite, int anchors, long anchorRange, boolean sameAnchors,
            boolean explain, boolean regression, Double maxSlowdownPct) {
        /** The loader's connection options that name an existing store, instead of a test cluster. */
        static final List<String> STORE_OPTIONS = List.of("--accumulo-properties", "--hbase-properties", "--hbase-site", "--hbase-conf",
                "--hbase-user", "--rocksdb-path", "--backend");
        /** Dataset/visibility options forwarded to {@link LoaderOptions} without marking the store external. */
        static final List<String> DATASET_OPTIONS = List.of("--labels", "--labelled-fraction", "--auths");

        /** Whether the store is an existing one, reached with the loader's connection options. */
        boolean external() {
            return store.stream().anyMatch(STORE_OPTIONS::contains);
        }

        static final String USAGE = """
                Usage: bench.sh [--backend rocksdb|accumulo|hbase] [options]
                  --triples 10M        dataset size (the loader's generator, both indexes on)
                  --warmup 3 --runs 10 runs per query, before and while timing
                  --timeout 120        seconds per query run
                  --profile            record where the CPU time of the timed runs goes (JFR)
                  --explain            one traced run per query and variant, writing plans and actual row counts instead of timings
                  --regression         rotate strategies, time, verify results and record plans. Defaults to six star queries
                                       under default and cost-based prefetch. Use --only and --variant to select others
                  --entity-index       keep the entity index too (O23): loaded with it, or built on a kept store
                  --entity-shards N    its shards (the loader's default by size otherwise), as the store was loaded
                  --only a,b           run only these queries
                  --suite default      which queries: default, selective (answers that don't grow with the
                                       store, for comparing two sizes: ARCH.md 20.8), all (both), or estimates (join probes)
                  --anchors 100        entities each selective query starts from
                  --anchor-range 10000000  drawn among the dataset's first N entities (capped at its size): the
                                       same N and --anchors draw the same anchors at every size that holds N
                  --same-anchors       the same anchors on every run (warm); by default each run draws its own (cold)
                  --conf key=value     a store configuration setting, for example query.join.batchsize=100
                  --variant NAME:k=v,k=v  run every query under this variant too, alternating with the others on the
                                       same store (repeat it; the first is the reference; NAME: alone changes nothing)
                  --baseline PATH      earlier CSV for timings, or a passing run directory for --regression
                  --max-slowdown-pct N fail a regression if any p50 increases by more than N percent against --baseline
                  --out DIR            where reports go (default tripatha.loader/target/bench); bench.sh reads
                                       this, --baseline and BENCH_ROCKSDB_PATH from the directory it is run in
                  --load-threads 8     writer threads for the one-time load
                  --write-queries DIR  write the default suite's queries to DIR/NAME.rq and stop: no store, no runs
                  --load-only          load the store (or keep a loaded one) and stop: no runs
                  --bulk               build the store with the bulk build (sorted files, imported) instead of load
                  --fixed-cost         instead of the suite's timings, where each query's time goes: open, parse, plan
                                       (and its scans), run (FixedCost), with --warmup and --runs
                  --scan-rates         instead of the suite, one client's scan rates on spo (ScanRates): a long scan,
                                       lookups one at a time, and batches of lookups
                  --lookups 1000       lookups per measurement of --scan-rates

                An existing store, loaded elsewhere (a cluster) with this benchmark's dataset options (--triples,
                --text-index --geo-index, --entity-index if given), instead of a test cluster: never loaded or deleted.
                  --table-prefix P     its prefix (default bench_)
                  --accumulo-properties FILE   Accumulo, as the loader connects (TRIPATHA_ACCUMULO_PASSWORD for the password)
                  --hbase-properties FILE      HBase (also --hbase-site, --hbase-conf, --hbase-user, as for the loader)
                  --rocksdb-path DIR           a RocksDB store (one process at a time)
                """;

        static Settings parse(final String[] args) {
            String triples = "10M";
            int warmup = 3;
            int runs = 10;
            int timeout = 120;
            int loadThreads = 8;
            boolean profile = false;
            boolean explain = false;
            boolean regression = false;
            Double maxSlowdownPct = null;
            boolean entityIndex = false;
            boolean loadOnly = false;
            boolean bulk = false;
            boolean fixedCost = false;
            boolean scanRates = false;
            int lookups = 1_000;
            String prefix = "bench_";
            String entityShards = null;
            String suite = "default";
            int anchors = 100;
            long anchorRange = ANCHOR_RANGE;
            boolean sameAnchors = false;
            final List<String> store = new ArrayList<>();
            Path out = Path.of("target", "bench");
            Path baseline = null;
            Path writeQueries = null;
            List<String> only = List.of();
            final Map<String, String> conf = new LinkedHashMap<>();
            final List<Variant> variants = new ArrayList<>();
            for (int i = 0; i < args.length; i++) {
                final String a = args[i];
                if (a.equals("--regression")) {
                    regression = true;
                    continue;
                }
                if (a.equals("--explain")) {
                    explain = true;
                    continue;
                }
                if (a.equals("--profile")) {
                    profile = true;
                    continue;
                }
                if (a.equals("--entity-index")) {
                    entityIndex = true;
                    continue;
                }
                if (a.equals("--load-only")) {
                    loadOnly = true;
                    continue;
                }
                if (a.equals("--bulk")) {
                    bulk = true;
                    continue;
                }
                if (a.equals("--fixed-cost")) {
                    fixedCost = true;
                    continue;
                }
                if (a.equals("--scan-rates")) {
                    scanRates = true;
                    continue;
                }
                if (a.equals("--same-anchors")) {
                    sameAnchors = true;
                    continue;
                }
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("missing value for " + a);
                }
                final String v = args[++i];
                switch (a) {
                    case "--triples" -> triples = v;
                    case "--warmup" -> warmup = Integer.parseInt(v);
                    case "--runs" -> runs = Math.max(1, Integer.parseInt(v));
                    case "--timeout" -> timeout = Integer.parseInt(v);
                    case "--load-threads" -> loadThreads = Integer.parseInt(v);
                    case "--out" -> out = Path.of(v);
                    case "--baseline" -> baseline = Path.of(v);
                    case "--max-slowdown-pct" -> maxSlowdownPct = Double.valueOf(v);
                    case "--write-queries" -> writeQueries = Path.of(v);
                    case "--only" -> only = List.of(v.split(","));
                    case "--conf" -> {
                        final int eq = v.indexOf('=');
                        if (eq <= 0) {
                            throw new IllegalArgumentException("--conf takes key=value (got '" + v + "')");
                        }
                        conf.put(v.substring(0, eq), v.substring(eq + 1));
                    }
                    case "--variant" -> variants.add(variant(v));
                    case "--lookups" -> lookups = Math.max(1, Integer.parseInt(v));
                    case "--table-prefix" -> prefix = v;
                    case "--entity-shards" -> entityShards = v;
                    case "--suite" -> {
                        if (!List.of("default", "selective", "all", "estimates").contains(v)) {
                            throw new IllegalArgumentException("--suite takes default, selective, all or estimates (got '" + v + "')");
                        }
                        suite = v;
                    }
                    case "--anchors" -> anchors = Math.max(1, Integer.parseInt(v));
                    case "--anchor-range" -> anchorRange = Math.max(1, Long.parseLong(v.replace("_", "")));
                    default -> {
                        if (!STORE_OPTIONS.contains(a) && !DATASET_OPTIONS.contains(a)) {
                            throw new IllegalArgumentException("unknown option " + a);
                        }
                        store.add(a);
                        store.add(v);
                    }
                }
            }
            if (maxSlowdownPct != null && (!regression || baseline == null || !Double.isFinite(maxSlowdownPct) || maxSlowdownPct < 0)) {
                throw new IllegalArgumentException("--max-slowdown-pct needs --regression, --baseline and a finite nonnegative percentage");
            }
            if (regression) {
                if (explain || profile || fixedCost || scanRates || loadOnly || writeQueries != null) {
                    throw new IllegalArgumentException("--regression runs timing, checks and plans as one mode");
                }
                if (warmup < 0 || timeout < 0) {
                    throw new IllegalArgumentException("--warmup and --timeout must be nonnegative");
                }
                if (only.isEmpty() && suite.equals("default")) {
                    only = List.of("class-2", "class-3", "class-attrs", "class-3-count", "star-in", "star-optional");
                }
                if (variants.isEmpty()) {
                    variants.add(new Variant("default", Map.of()));
                    variants.add(new Variant("cost", Map.of("query.join.costbasedprefetch", "true")));
                }
                RegressionRun.validate(variants, conf, baseline);
            } else if (variants.isEmpty()) {
                variants.add(new Variant("default", Map.of()));
            }
            if (explain && (profile || fixedCost || scanRates || loadOnly || writeQueries != null || baseline != null)) {
                throw new IllegalArgumentException("--explain is a separate mode from timing, loading only or exporting queries");
            }
            if (!store.isEmpty() && bulk) {
                throw new IllegalArgumentException("--bulk loads a test cluster: an existing store is never loaded here");
            }
            if (store.isEmpty() && !prefix.equals("bench_")) {
                throw new IllegalArgumentException("--table-prefix names an existing store's tables: give its connection too "
                        + "(--accumulo-properties, --hbase-properties or --rocksdb-path)");
            }
            return new Settings(triples, warmup, runs, timeout, loadThreads, profile, out, baseline, only, conf, List.copyOf(variants),
                    entityIndex, writeQueries, loadOnly, bulk, fixedCost, prefix, List.copyOf(store), scanRates, lookups, entityShards,
                    suite, anchors, anchorRange, sameAnchors, explain, regression, maxSlowdownPct);
        }

        private static Variant variant(final String v) {
            final int colon = v.indexOf(':');
            if (colon <= 0) {
                throw new IllegalArgumentException("--variant takes NAME:key=value,key=value (got '" + v + "')");
            }
            final Map<String, String> conf = new LinkedHashMap<>();
            for (final String kv : v.substring(colon + 1).split(",")) {
                if (kv.isBlank()) {
                    continue;
                }
                final int eq = kv.indexOf('=');
                if (eq <= 0) {
                    throw new IllegalArgumentException("--variant takes NAME:key=value,key=value (got '" + v + "')");
                }
                conf.put(kv.substring(0, eq).trim(), kv.substring(eq + 1).trim());
            }
            return new Variant(v.substring(0, colon), conf);
        }
    }
}
