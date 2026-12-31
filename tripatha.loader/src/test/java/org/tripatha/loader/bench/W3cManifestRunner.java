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
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.TripleTerm;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.LinkedHashModel;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.util.Models;
import org.eclipse.rdf4j.model.util.RDFCollections;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.query.Binding;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.BooleanQuery;
import org.eclipse.rdf4j.query.GraphQuery;
import org.eclipse.rdf4j.query.GraphQueryResult;
import org.eclipse.rdf4j.query.Query;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.QueryResults;
import org.eclipse.rdf4j.query.TupleQuery;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.query.impl.ListBindingSet;
import org.eclipse.rdf4j.query.impl.MutableTupleQueryResult;
import org.eclipse.rdf4j.query.impl.TupleQueryResultBuilder;
import org.eclipse.rdf4j.query.resultio.BooleanQueryResultFormat;
import org.eclipse.rdf4j.query.resultio.QueryResultFormat;
import org.eclipse.rdf4j.query.resultio.QueryResultIO;
import org.eclipse.rdf4j.query.resultio.TupleQueryResultFormat;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.tripatha.api.domain.RyaSchema;
import org.tripatha.rdftriplestore.RyaSailFactory;
import org.tripatha.rocksdb.RocksStore;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Runner for the official W3C {@code w3c/rdf-tests} SPARQL 1.1 and SPARQL 1.2 manifest suites
 * against Tripatha's full Sail + RocksDB stack.
 *
 * <p>Usage:
 * <pre>
 *   java ... org.tripatha.loader.bench.W3cManifestRunner --rdf-tests /tmp/w3c-rdf-tests
 * </pre>
 */
public final class W3cManifestRunner {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final String MF = "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#";
    private static final String QT = "http://www.w3.org/2001/sw/DataAccess/tests/test-query#";
    private static final String UT = "http://www.w3.org/2009/sparql/tests/test-update#";
    private static final String RS = "http://www.w3.org/2001/sw/DataAccess/tests/result-set#";

    private static final IRI MF_INCLUDE = VF.createIRI(MF + "include");
    private static final IRI MF_ENTRIES = VF.createIRI(MF + "entries");
    private static final IRI MF_NAME = VF.createIRI(MF + "name");
    private static final IRI MF_ACTION = VF.createIRI(MF + "action");
    private static final IRI MF_RESULT = VF.createIRI(MF + "result");
    private static final IRI MF_QUERY_EVAL = VF.createIRI(MF + "QueryEvaluationTest");
    private static final IRI MF_UPDATE_EVAL = VF.createIRI(MF + "UpdateEvaluationTest");
    private static final IRI MF_POS_SYNTAX = VF.createIRI(MF + "PositiveSyntaxTest");
    private static final IRI MF_NEG_SYNTAX = VF.createIRI(MF + "NegativeSyntaxTest");
    private static final IRI MF_POS_SYNTAX_11 = VF.createIRI(MF + "PositiveSyntaxTest11");
    private static final IRI MF_NEG_SYNTAX_11 = VF.createIRI(MF + "NegativeSyntaxTest11");
    private static final IRI MF_POS_UPD_11 = VF.createIRI(MF + "PositiveUpdateSyntaxTest11");
    private static final IRI MF_NEG_UPD_11 = VF.createIRI(MF + "NegativeUpdateSyntaxTest11");
    private static final IRI MF_POS_SYNTAX_12 = VF.createIRI(MF + "PositiveSyntaxTest12");
    private static final IRI MF_NEG_SYNTAX_12 = VF.createIRI(MF + "NegativeSyntaxTest12");
    private static final IRI MF_POS_UPD_12 = VF.createIRI(MF + "PositiveUpdateSyntaxTest12");
    private static final IRI MF_NEG_UPD_12 = VF.createIRI(MF + "NegativeUpdateSyntaxTest12");

    private static final IRI QT_QUERY = VF.createIRI(QT + "query");
    private static final IRI QT_DATA = VF.createIRI(QT + "data");
    private static final IRI QT_GRAPH_DATA = VF.createIRI(QT + "graphData");
    private static final IRI UT_REQUEST = VF.createIRI(UT + "request");
    private static final IRI UT_DATA = VF.createIRI(UT + "data");
    private static final IRI UT_GRAPH_DATA = VF.createIRI(UT + "graphData");
    private static final IRI UT_GRAPH = VF.createIRI(UT + "graph");

    private static final IRI RS_RESULT_SET = VF.createIRI(RS + "ResultSet");
    private static final IRI RS_RESULT_VAR = VF.createIRI(RS + "resultVariable");
    private static final IRI RS_SOLUTION = VF.createIRI(RS + "solution");
    private static final IRI RS_BINDING = VF.createIRI(RS + "binding");
    private static final IRI RS_VARIABLE = VF.createIRI(RS + "variable");
    private static final IRI RS_VALUE = VF.createIRI(RS + "value");
    private static final IRI RS_BOOLEAN = VF.createIRI(RS + "boolean");

    private static final Set<String> SKIP_DIRS = Set.of("service", "entailment", "protocol", "http-rdf-update", "csv-tsv-res", "json-res");

    private static final class Counters {
        int passed;
        int failed;
        int skipped;
    }

    private final Path rootDir;
    private final Map<String, Counters> bySuite = new TreeMap<>();
    private final List<String> failures = new ArrayList<>();
    private final Set<String> passedIds = new java.util.LinkedHashSet<>();
    private final Map<String, String> failedById = new LinkedHashMap<>();
    private final Path tempDb;
    private final boolean useMemory;
    private final boolean txEnabled;
    private final boolean entityIndex;
    private final String onlyPrefix;
    private RocksStore rocksStore;
    private SailRepository repo;
    private int testSeq;

    private W3cManifestRunner(final Path rootDir, final Path tempDb, final boolean useMemory,
            final boolean txEnabled, final boolean entityIndex, final String onlyPrefix) {
        this.rootDir = rootDir;
        this.tempDb = tempDb;
        this.useMemory = useMemory;
        this.txEnabled = txEnabled;
        this.entityIndex = entityIndex;
        this.onlyPrefix = onlyPrefix;
    }

    public static void main(final String[] args) throws Exception {
        Path rdfTests = Path.of("/tmp/w3c-rdf-tests");
        boolean verbose = false;
        boolean useMemory = false;
        boolean txEnabled = false;
        boolean entityIndex = false;
        boolean compareMemory = false;
        boolean failOnDelta = false;
        String onlyPrefix = null;
        Path allowlistPath = null;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--rdf-tests" -> rdfTests = Path.of(args[++i]);
                case "--verbose" -> verbose = true;
                case "--memory" -> useMemory = true;
                case "--tx" -> txEnabled = true;
                case "--entity-index" -> entityIndex = true;
                case "--compare-memory" -> compareMemory = true;
                case "--fail-on-delta" -> failOnDelta = true;
                case "--only" -> onlyPrefix = args[++i];
                case "--allowlist" -> allowlistPath = Path.of(args[++i]);
                default -> throw new IllegalArgumentException("Unknown arg: " + args[i]);
            }
        }
        final Path tempDir = Files.createTempDirectory("tripatha-w3c-");
        try {
            final W3cManifestRunner runner = new W3cManifestRunner(
                    rdfTests, tempDir.resolve("db"), useMemory, txEnabled, entityIndex, onlyPrefix);
            runner.runAll();
            runner.printReport(verbose);

            if (compareMemory && !useMemory) {
                final W3cManifestRunner mem = new W3cManifestRunner(
                        rdfTests, tempDir.resolve("mem"), true, false, false, onlyPrefix);
                mem.runAll();

                final Set<String> allowlist = loadAllowlist(allowlistPath);
                final List<String> tripathaOnlyFails = new ArrayList<>();
                final List<String> unexpectedFails = new ArrayList<>();
                final List<String> tripathaWins = new ArrayList<>();

                for (final Map.Entry<String, String> e : runner.failedById.entrySet()) {
                    if (mem.passedIds.contains(e.getKey())) {
                        tripathaOnlyFails.add(e.getKey() + " " + e.getValue());
                        if (!allowlist.contains(e.getKey())) {
                            unexpectedFails.add(e.getKey() + " " + e.getValue());
                        }
                    }
                }
                for (final String id : runner.passedIds) {
                    if (mem.failedById.containsKey(id)) {
                        tripathaWins.add(id);
                    }
                }
                System.out.println("\n=== Comparison vs RDF4J MemoryStore ===");
                System.out.println("Tripatha wins over MemoryStore: " + tripathaWins.size());
                if (verbose) {
                    for (final String w : tripathaWins) {
                        System.out.println("  + " + w);
                    }
                }
                System.out.println("Tripatha-only failures (MemoryStore passed): " + tripathaOnlyFails.size());
                for (final String f : tripathaOnlyFails) {
                    System.out.println("  - " + f);
                }
                if (failOnDelta && !unexpectedFails.isEmpty()) {
                    System.err.println("\nFAIL: " + unexpectedFails.size()
                            + " unexpected Tripatha-only failure(s) vs RDF4J MemoryStore.");
                    System.exit(1);
                }
            }
        } finally {
            deleteTree(tempDir);
        }
    }

    private static Set<String> loadAllowlist(final Path path) throws IOException {
        final Set<String> out = new java.util.HashSet<>();
        if (path == null || !Files.exists(path)) {
            return out;
        }
        for (final String raw : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            final String line = raw.trim();
            if (!line.isEmpty() && !line.startsWith("#")) {
                out.add(line);
            }
        }
        return out;
    }

    private void runAll() throws Exception {
        initStore();
        try {
            runManifest(rootDir.resolve("sparql/sparql10/manifest-evaluation.ttl"), "sparql10-eval");
            runManifest(rootDir.resolve("sparql/sparql10/manifest-syntax.ttl"), "sparql10-syntax");
            runManifest(rootDir.resolve("sparql/sparql11/manifest-sparql11-query.ttl"), "sparql11-query");
            runManifest(rootDir.resolve("sparql/sparql11/manifest-sparql11-update.ttl"), "sparql11-update");
            runManifest(rootDir.resolve("sparql/sparql12/manifest.ttl"), "sparql12");
        } finally {
            closeStore();
        }
    }

    private void initStore() {
        if (useMemory) {
            try {
                final org.eclipse.rdf4j.sail.Sail mem = (org.eclipse.rdf4j.sail.Sail) Class
                        .forName("org.eclipse.rdf4j.sail.memory.MemoryStore").getDeclaredConstructor().newInstance();
                repo = new SailRepository(mem);
                repo.init();
                return;
            } catch (final ReflectiveOperationException e) {
                throw new IllegalStateException("MemoryStore not on classpath", e);
            }
        }
        rocksStore = RocksStore.open(tempDb);
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix("w3c_");
        conf.setMaintainStats(true);
        conf.setUseStats(true);
        conf.setInfer(false);
        conf.setEntityIndex(entityIndex);
        conf.setTxEnabled(txEnabled);
        repo = RyaSailFactory.createRepository(rocksStore, conf);
    }

    private void closeStore() {
        if (repo != null) {
            repo.shutDown();
        }
        if (rocksStore != null) {
            rocksStore.close();
        }
    }

    private void runManifest(final Path manifestPath, final String topLabel) throws Exception {
        if (!Files.exists(manifestPath)) {
            return;
        }
        final String baseUri = manifestPath.toUri().toString();
        final Model m;
        try (InputStream in = Files.newInputStream(manifestPath)) {
            m = Rio.parse(in, baseUri, RDFFormat.TURTLE);
        }
        final Path manifestDir = manifestPath.getParent();
        final String dirName = manifestDir.getFileName().toString();
        if (SKIP_DIRS.contains(dirName)) {
            return;
        }

        // Recurse into mf:include lists
        for (final Statement st : m.getStatements(null, MF_INCLUDE, null)) {
            final List<Value> included = RDFCollections.asValues(m, (Resource) st.getObject(), new ArrayList<>());
            for (final Value v : included) {
                if (v instanceof IRI iri) {
                    runManifest(uriToPath(iri), topLabel);
                }
            }
        }

        // Execute mf:entries in order
        final String suiteKey = topLabel + "/" + dirName;
        if (onlyPrefix != null && !suiteKey.startsWith(onlyPrefix)) {
            return;
        }
        for (final Statement st : m.getStatements(null, MF_ENTRIES, null)) {
            final List<Value> entries = RDFCollections.asValues(m, (Resource) st.getObject(), new ArrayList<>());
            for (final Value v : entries) {
                if (v instanceof Resource entry) {
                    runEntry(m, entry, suiteKey);
                }
            }
        }
    }

    private void runEntry(final Model m, final Resource entry, final String suiteKey) {
        final Counters c = bySuite.computeIfAbsent(suiteKey, k -> new Counters());
        final String name = Models.objectString(m.filter(entry, MF_NAME, null)).orElse(entry.stringValue());
        final Set<IRI> types = Models.objectIRIs(m.filter(entry, RDF.TYPE, null));

        if (types.contains(MF_QUERY_EVAL)) {
            runQueryEval(m, entry, suiteKey, name, c);
        } else if (types.contains(MF_UPDATE_EVAL)) {
            runUpdateEval(m, entry, suiteKey, name, c);
        } else if (types.contains(MF_POS_SYNTAX) || types.contains(MF_POS_SYNTAX_11) || types.contains(MF_POS_SYNTAX_12)) {
            runSyntaxTest(m, entry, suiteKey, name, c, true, false);
        } else if (types.contains(MF_NEG_SYNTAX) || types.contains(MF_NEG_SYNTAX_11) || types.contains(MF_NEG_SYNTAX_12)) {
            runSyntaxTest(m, entry, suiteKey, name, c, false, false);
        } else if (types.contains(MF_POS_UPD_11) || types.contains(MF_POS_UPD_12)) {
            runSyntaxTest(m, entry, suiteKey, name, c, true, true);
        } else if (types.contains(MF_NEG_UPD_11) || types.contains(MF_NEG_UPD_12)) {
            runSyntaxTest(m, entry, suiteKey, name, c, false, true);
        } else {
            c.skipped++;
        }
    }

    private void recordPass(final String suiteKey, final String name, final Counters c) {
        c.passed++;
        passedIds.add(suiteKey + " :: " + name);
    }

    private void recordFail(final String suiteKey, final String name, final Counters c, final String detail) {
        c.failed++;
        final String id = suiteKey + " :: " + name;
        failedById.put(id, detail);
        failures.add(id + " " + detail);
    }

    private void runSyntaxTest(final Model m, final Resource entry, final String suiteKey, final String name,
            final Counters c, final boolean positive, final boolean isUpdate) {
        final Optional<IRI> actionIri = Models.objectIRI(m.filter(entry, MF_ACTION, null));
        if (actionIri.isEmpty()) {
            c.skipped++;
            return;
        }
        try {
            final Path file = uriToPath(actionIri.get());
            final String text = Files.readString(file, StandardCharsets.UTF_8);
            final String baseUri = file.toUri().toString();
            try (SailRepositoryConnection conn = repo.getConnection()) {
                if (isUpdate) {
                    conn.prepareUpdate(QueryLanguage.SPARQL, text, baseUri);
                } else {
                    conn.prepareQuery(QueryLanguage.SPARQL, text, baseUri);
                }
            }
            if (positive) {
                recordPass(suiteKey, name, c);
            } else {
                recordFail(suiteKey, name, c, "[expected syntax error, parsed ok]");
            }
        } catch (final Exception e) {
            if (!positive) {
                recordPass(suiteKey, name, c);
            } else {
                recordFail(suiteKey, name, c, "[syntax parse failed: " + shortMsg(e) + "]");
            }
        }
    }

    private void runQueryEval(final Model m, final Resource entry, final String suiteKey, final String name,
            final Counters c) {
        final Optional<Resource> actionOpt = Models.objectResource(m.filter(entry, MF_ACTION, null));
        final Optional<IRI> resultOpt = Models.objectIRI(m.filter(entry, MF_RESULT, null));
        if (actionOpt.isEmpty() || resultOpt.isEmpty()) {
            c.skipped++;
            return;
        }
        final Resource action = actionOpt.get();
        final Optional<IRI> queryIri = Models.objectIRI(m.filter(action, QT_QUERY, null));
        if (queryIri.isEmpty()) {
            c.skipped++;
            return;
        }
        try {
            clearStore();
            try (SailRepositoryConnection conn = repo.getConnection()) {
                if (txEnabled) {
                    conn.begin();
                }
                final List<IRI> loadedNamed = new ArrayList<>();
                // Load default graph data
                for (final IRI dataIri : Models.objectIRIs(m.filter(action, QT_DATA, null))) {
                    loadRdfFile(conn, uriToPath(dataIri), null);
                }
                // Load named graph data
                for (final Value gd : m.filter(action, QT_GRAPH_DATA, null).objects()) {
                    if (gd instanceof IRI iri) {
                        loadRdfFile(conn, uriToPath(iri), iri);
                        loadedNamed.add(iri);
                    } else if (gd instanceof Resource res) {
                        final IRI gFile = Models.objectIRI(m.filter(res, UT_GRAPH, null)).orElse(null);
                        final IRI gLabel = graphLabelIri(m, res, gFile);
                        if (gFile != null && gLabel != null) {
                            loadRdfFile(conn, uriToPath(gFile), gLabel);
                            loadedNamed.add(gLabel);
                        }
                    }
                }

                final Path queryFile = uriToPath(queryIri.get());
                final String sparql = Files.readString(queryFile, StandardCharsets.UTF_8);
                final String baseUri = queryFile.toUri().toString();
                final Query q = conn.prepareQuery(QueryLanguage.SPARQL, sparql, baseUri);
                // Per W3C SPARQL 1.1 test suite spec, when a query has no FROM/FROM NAMED clause,
                // the active default graph is the unnamed default graph (null) — not the union of
                // all named graphs — and the named graphs are those declared by qt:graphData.
                final org.eclipse.rdf4j.query.parser.ParsedQuery pq =
                        org.eclipse.rdf4j.query.parser.QueryParserUtil.parseQuery(QueryLanguage.SPARQL, sparql, baseUri);
                if (pq.getDataset() == null && !loadedNamed.isEmpty()) {
                    final org.eclipse.rdf4j.query.impl.SimpleDataset ds = new org.eclipse.rdf4j.query.impl.SimpleDataset();
                    ds.addDefaultGraph(null);
                    for (final IRI ng : loadedNamed) {
                        ds.addNamedGraph(ng);
                    }
                    q.setDataset(ds);
                }
                final Path resultFile = uriToPath(resultOpt.get());

                final boolean ok;
                String mismatchDetail = "[result mismatch]";
                if (q instanceof TupleQuery tq) {
                    final MutableTupleQueryResult actual = normalizeBnodes(tq.evaluate());
                    final MutableTupleQueryResult expected = readExpectedTupleResult(resultFile);
                    ok = QueryResults.equals(actual, expected);
                    if (!ok) {
                        actual.beforeFirst();
                        expected.beforeFirst();
                        mismatchDetail = "[result mismatch: expected=" + toList(expected) + " actual=" + toList(actual) + "]";
                    }
                } else if (q instanceof BooleanQuery bq) {
                    final boolean actual = bq.evaluate();
                    final boolean expected = readExpectedBooleanResult(resultFile);
                    ok = actual == expected;
                    if (!ok) {
                        mismatchDetail = "[result mismatch: expected=" + expected + " actual=" + actual + "]";
                    }
                } else if (q instanceof GraphQuery gq) {
                    final Model actual = normalizeGraphBnodes(gq.evaluate());
                    final Model expected = readRdfFile(resultFile);
                    ok = Models.isomorphic(actual, expected);
                } else {
                    c.skipped++;
                    return;
                }
                if (ok) {
                    recordPass(suiteKey, name, c);
                } else {
                    recordFail(suiteKey, name, c, mismatchDetail);
                }
                if (txEnabled && conn.isActive()) {
                    conn.commit();
                }
            }
        } catch (final Exception e) {
            recordFail(suiteKey, name, c, "[" + shortMsg(e) + "]");
        }
    }

    private void runUpdateEval(final Model m, final Resource entry, final String suiteKey, final String name,
            final Counters c) {
        final Optional<Resource> actionOpt = Models.objectResource(m.filter(entry, MF_ACTION, null));
        final Optional<Resource> resultOpt = Models.objectResource(m.filter(entry, MF_RESULT, null));
        if (actionOpt.isEmpty() || resultOpt.isEmpty()) {
            c.skipped++;
            return;
        }
        final Resource action = actionOpt.get();
        final Resource result = resultOpt.get();
        final Optional<IRI> reqIri = Models.objectIRI(m.filter(action, UT_REQUEST, null));
        if (reqIri.isEmpty()) {
            c.skipped++;
            return;
        }
        try {
            clearStore();
            try (SailRepositoryConnection conn = repo.getConnection()) {
                loadUpdateState(conn, m, action);
                final Path reqFile = uriToPath(reqIri.get());
                final String sparql = Files.readString(reqFile, StandardCharsets.UTF_8);
                final org.eclipse.rdf4j.query.Update update = conn.prepareUpdate(
                        QueryLanguage.SPARQL, sparql, reqFile.toUri().toString());
                // W3C SPARQL 1.1 Update: default-graph inserts/deletes target ONLY the default graph
                // (RDF4J.NIL), not named graphs, while leaving namedGraphs open for graphs created mid-update.
                final org.eclipse.rdf4j.query.impl.SimpleDataset ds = new org.eclipse.rdf4j.query.impl.SimpleDataset();
                ds.addDefaultRemoveGraph(org.eclipse.rdf4j.model.vocabulary.RDF4J.NIL);
                ds.setDefaultInsertGraph(org.eclipse.rdf4j.model.vocabulary.RDF4J.NIL);
                update.setDataset(ds);
                update.execute();

                // Read expected graphs (preserve named contexts when ut:data is TriG/N-Quads)
                final Model expectedDefault = new LinkedHashModel();
                final Map<IRI, Model> expectedNamed = new LinkedHashMap<>();
                for (final IRI dataIri : Models.objectIRIs(m.filter(result, UT_DATA, null))) {
                    for (final Statement st : readRdfFile(uriToPath(dataIri))) {
                        if (st.getContext() == null) {
                            expectedDefault.add(st.getSubject(), st.getPredicate(), st.getObject());
                        } else if (st.getContext() instanceof IRI g) {
                            expectedNamed.computeIfAbsent(g, k -> new LinkedHashModel())
                                    .add(st.getSubject(), st.getPredicate(), st.getObject());
                        }
                    }
                }
                for (final Value gd : m.filter(result, UT_GRAPH_DATA, null).objects()) {
                    if (gd instanceof Resource res) {
                        final IRI gFile = Models.objectIRI(m.filter(res, UT_GRAPH, null)).orElse(null);
                        final IRI gLabel = graphLabelIri(m, res, gFile);
                        if (gFile != null && gLabel != null) {
                            expectedNamed.computeIfAbsent(gLabel, k -> new LinkedHashModel())
                                    .addAll(readRdfFile(uriToPath(gFile)));
                        }
                    }
                }

                // Read actual graphs from store
                final Model actualDefault = new LinkedHashModel();
                final Map<IRI, Model> actualNamed = new LinkedHashMap<>();
                final Map<String, BNode> bnodes = new HashMap<>();
                try (var it = conn.getStatements(null, null, null, false)) {
                    while (it.hasNext()) {
                        final Statement st = normalizeStmt(it.next(), bnodes);
                        if (st.getContext() == null) {
                            actualDefault.add(st.getSubject(), st.getPredicate(), st.getObject());
                        } else if (st.getContext() instanceof IRI g) {
                            actualNamed.computeIfAbsent(g, k -> new LinkedHashModel())
                                    .add(st.getSubject(), st.getPredicate(), st.getObject());
                        }
                    }
                }

                boolean ok = Models.isomorphic(actualDefault, expectedDefault);
                // Ignore empty named graphs on both sides (Tripatha prunes empty graphs)
                expectedNamed.entrySet().removeIf(e -> e.getValue().isEmpty());
                actualNamed.entrySet().removeIf(e -> e.getValue().isEmpty());
                if (ok && !actualNamed.keySet().equals(expectedNamed.keySet())) {
                    ok = false;
                }
                if (ok) {
                    for (final Map.Entry<IRI, Model> e : expectedNamed.entrySet()) {
                        if (!Models.isomorphic(actualNamed.get(e.getKey()), e.getValue())) {
                            ok = false;
                            break;
                        }
                    }
                }
                if (ok) {
                    recordPass(suiteKey, name, c);
                } else {
                    recordFail(suiteKey, name, c, "[update state mismatch]");
                }
            }
        } catch (final Exception e) {
            recordFail(suiteKey, name, c, "[" + shortMsg(e) + "]");
        }
    }

    private void loadUpdateState(final SailRepositoryConnection conn, final Model m, final Resource node) throws IOException {
        for (final IRI dataIri : Models.objectIRIs(m.filter(node, UT_DATA, null))) {
            loadRdfFile(conn, uriToPath(dataIri), null);
        }
        for (final Value gd : m.filter(node, UT_GRAPH_DATA, null).objects()) {
            if (gd instanceof IRI iri) {
                loadRdfFile(conn, uriToPath(iri), iri);
            } else if (gd instanceof Resource res) {
                final IRI gFile = Models.objectIRI(m.filter(res, UT_GRAPH, null)).orElse(null);
                final IRI gLabel = graphLabelIri(m, res, gFile);
                if (gFile != null && gLabel != null) {
                    loadRdfFile(conn, uriToPath(gFile), gLabel);
                }
            }
        }
    }

    /** W3C manifests encode graph names in {@code rdfs:label} as either an IRI or a string literal. */
    private static IRI graphLabelIri(final Model m, final Resource res, final IRI fallback) {
        final Optional<Value> raw = Models.object(m.filter(res, RDFS.LABEL, null));
        if (raw.isEmpty()) {
            return fallback;
        }
        final Value v = raw.get();
        return v instanceof IRI iri ? iri : VF.createIRI(v.stringValue());
    }

    private void clearStore() {
        try (SailRepositoryConnection conn = repo.getConnection()) {
            conn.clear();
        }
        testSeq++;
    }

    private static void loadRdfFile(final SailRepositoryConnection conn, final Path file, final Resource ctx)
            throws IOException {
        final Model data = readRdfFile(file);
        if (ctx == null) {
            conn.add(data);
        } else {
            conn.add(data, ctx);
        }
    }

    private static Model readRdfFile(final Path file) throws IOException {
        final RDFFormat fmt = Rio.getParserFormatForFileName(file.getFileName().toString())
                .orElse(RDFFormat.TURTLE);
        try (InputStream in = Files.newInputStream(file)) {
            return Rio.parse(in, file.toUri().toString(), fmt);
        }
    }

    private static MutableTupleQueryResult readExpectedTupleResult(final Path file) throws IOException {
        final String fn = file.getFileName().toString().toLowerCase();
        final Optional<QueryResultFormat> fmt = QueryResultIO.getParserFormatForFileName(fn);
        if (fmt.isPresent() && fmt.get() instanceof TupleQueryResultFormat tfmt) {
            try (InputStream in = Files.newInputStream(file)) {
                final TupleQueryResultBuilder builder = new TupleQueryResultBuilder();
                QueryResultIO.parseTuple(in, tfmt, builder, VF);
                return new MutableTupleQueryResult(builder.getQueryResult());
            }
        }
        // RDF result-set graph (.ttl / .rdf)
        final Model m = readRdfFile(file);
        final Resource rs = Models.subject(m.filter(null, RDF.TYPE, RS_RESULT_SET))
                .orElseThrow(() -> new IOException("No rs:ResultSet in " + file));
        final List<String> vars = new ArrayList<>();
        for (final Value v : m.filter(rs, RS_RESULT_VAR, null).objects()) {
            vars.add(v.stringValue());
        }
        final List<BindingSet> rows = new ArrayList<>();
        for (final Value sol : m.filter(rs, RS_SOLUTION, null).objects()) {
            if (sol instanceof Resource solRes) {
                final Value[] vals = new Value[vars.size()];
                for (final Value b : m.filter(solRes, RS_BINDING, null).objects()) {
                    if (b instanceof Resource bRes) {
                        final String varName = Models.objectString(m.filter(bRes, RS_VARIABLE, null)).orElse(null);
                        final Value val = Models.object(m.filter(bRes, RS_VALUE, null)).orElse(null);
                        final int idx = vars.indexOf(varName);
                        if (idx >= 0) {
                            vals[idx] = val;
                        }
                    }
                }
                rows.add(new ListBindingSet(vars, vals));
            }
        }
        return new MutableTupleQueryResult(vars, rows);
    }

    private static boolean readExpectedBooleanResult(final Path file) throws IOException {
        final String fn = file.getFileName().toString().toLowerCase();
        final Optional<QueryResultFormat> fmt = QueryResultIO.getBooleanParserFormatForFileName(fn);
        if (fmt.isPresent() && fmt.get() instanceof BooleanQueryResultFormat bfmt) {
            try (InputStream in = Files.newInputStream(file)) {
                return QueryResultIO.parseBoolean(in, bfmt);
            }
        }
        final Model m = readRdfFile(file);
        return Models.objectLiteral(m.filter(null, RS_BOOLEAN, null))
                .orElseThrow(() -> new IOException("No rs:boolean in " + file)).booleanValue();
    }

    private static MutableTupleQueryResult normalizeBnodes(final TupleQueryResult tqr) {
        final Map<String, BNode> bnodes = new HashMap<>();
        try (tqr) {
            final List<String> vars = tqr.getBindingNames();
            final List<BindingSet> rows = new ArrayList<>();
            while (tqr.hasNext()) {
                final BindingSet bs = tqr.next();
                final Value[] vals = new Value[vars.size()];
                for (int i = 0; i < vars.size(); i++) {
                    final Binding b = bs.getBinding(vars.get(i));
                    vals[i] = b == null ? null : normalizeVal(b.getValue(), bnodes);
                }
                rows.add(new ListBindingSet(vars, vals));
            }
            return new MutableTupleQueryResult(vars, rows);
        }
    }

    private static Model normalizeGraphBnodes(final GraphQueryResult gqr) {
        final Map<String, BNode> bnodes = new HashMap<>();
        final Model out = new LinkedHashModel();
        try (gqr) {
            while (gqr.hasNext()) {
                out.add(normalizeStmt(gqr.next(), bnodes));
            }
        }
        return out;
    }

    private static Statement normalizeStmt(final Statement st, final Map<String, BNode> bnodes) {
        final Resource s = (Resource) normalizeVal(st.getSubject(), bnodes);
        final IRI p = st.getPredicate();
        final Value o = normalizeVal(st.getObject(), bnodes);
        final Resource c = st.getContext() == null ? null : (Resource) normalizeVal(st.getContext(), bnodes);
        return c == null ? VF.createStatement(s, p, o) : VF.createStatement(s, p, o, c);
    }

    private static Value normalizeVal(final Value v, final Map<String, BNode> bnodes) {
        if (v instanceof IRI iri && iri.stringValue().startsWith(RyaSchema.BNODE_NAMESPACE)) {
            final String id = iri.stringValue().substring(RyaSchema.BNODE_NAMESPACE.length());
            return bnodes.computeIfAbsent(id, VF::createBNode);
        }
        if (v instanceof TripleTerm t) {
            return VF.createTripleTerm(
                    (Resource) normalizeVal(t.getSubject(), bnodes),
                    t.getPredicate(),
                    normalizeVal(t.getObject(), bnodes));
        }
        return v;
    }

    private static List<BindingSet> toList(final MutableTupleQueryResult res) {
        final List<BindingSet> out = new ArrayList<>();
        while (res.hasNext()) {
            out.add(res.next());
        }
        return out;
    }

    private static Path uriToPath(final IRI iri) {
        return Path.of(URI.create(iri.stringValue()));
    }

    private static String shortMsg(final Throwable e) {
        final String m = e.getMessage();
        return e.getClass().getSimpleName() + (m == null ? "" : ": " + (m.length() > 120 ? m.substring(0, 120) : m));
    }

    private void printReport(final boolean verbose) {
        int totPass = 0, totFail = 0, totSkip = 0;
        System.out.println("=== W3C rdf-tests SPARQL 1.1 & 1.2 Compliance Report ===");
        System.out.printf("%-42s %6s %6s %6s %8s%n", "Suite", "Pass", "Fail", "Skip", "Rate");
        for (final Map.Entry<String, Counters> e : bySuite.entrySet()) {
            final Counters c = e.getValue();
            final int run = c.passed + c.failed;
            if (run == 0 && c.skipped == 0) {
                continue;
            }
            totPass += c.passed;
            totFail += c.failed;
            totSkip += c.skipped;
            final double pct = run == 0 ? 100.0 : (100.0 * c.passed / run);
            System.out.printf("%-42s %6d %6d %6d %7.1f%%%n", e.getKey(), c.passed, c.failed, c.skipped, pct);
        }
        final int totRun = totPass + totFail;
        System.out.printf("%-42s %6d %6d %6d %7.1f%%%n", "TOTAL", totPass, totFail, totSkip,
                totRun == 0 ? 100.0 : 100.0 * totPass / totRun);
        if (!failures.isEmpty()) {
            System.out.println("\nFailures (" + failures.size() + "):");
            final int limit = verbose ? failures.size() : Math.min(40, failures.size());
            for (int i = 0; i < limit; i++) {
                System.out.println("  - " + failures.get(i));
            }
        }
    }

    private static void deleteTree(final Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (var walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (final IOException ignored) {
                }
            });
        }
    }
}
