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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringWriter;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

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
import org.eclipse.rdf4j.repository.RepositoryResult;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.rio.ParserConfig;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.RDFParser;
import org.eclipse.rdf4j.rio.RDFWriter;
import org.eclipse.rdf4j.rio.Rio;
import org.eclipse.rdf4j.rio.helpers.BasicParserSettings;
import org.eclipse.rdf4j.rio.helpers.NTriplesParserSettings;
import org.eclipse.rdf4j.rio.helpers.StatementCollector;
import org.tripatha.api.domain.RyaSchema;
import org.tripatha.rdftriplestore.RyaSailFactory;
import org.tripatha.rocksdb.RocksStore;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Runner for the official W3C {@code w3c/rdf-tests} RDF 1.1 and RDF 1.2 serialization, syntax,
 * evaluation, and canonicalization suites against RDF4J 6.1 Rio and Tripatha's full Sail + RocksDB
 * storage round-trip.
 *
 * <p>Usage:
 * <pre>
 *   java ... org.tripatha.loader.bench.W3cRdfComplianceRunner --rdf-tests /tmp/w3c-rdf-tests
 * </pre>
 */
public final class W3cRdfComplianceRunner {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final String MF = "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#";
    private static final String RDFT = "http://www.w3.org/ns/rdftest#";

    private static final IRI MF_ENTRIES = VF.createIRI(MF + "entries");
    private static final IRI MF_NAME = VF.createIRI(MF + "name");
    private static final IRI MF_ACTION = VF.createIRI(MF + "action");
    private static final IRI MF_RESULT = VF.createIRI(MF + "result");
    private static final IRI MF_ASSUMED_BASE = VF.createIRI(MF + "assumedTestBase");

    private static final String[] MANIFESTS = {
        // RDF 1.1
        "rdf/rdf11/rdf-n-triples/manifest.ttl",
        "rdf/rdf11/rdf-n-quads/manifest.ttl",
        "rdf/rdf11/rdf-turtle/manifest.ttl",
        "rdf/rdf11/rdf-trig/manifest.ttl",
        "rdf/rdf11/rdf-xml/manifest.ttl",
        // RDF 1.2
        "rdf/rdf12/rdf-n-triples/syntax/manifest.ttl",
        "rdf/rdf12/rdf-n-triples/c14n/manifest.ttl",
        "rdf/rdf12/rdf-n-quads/syntax/manifest.ttl",
        "rdf/rdf12/rdf-n-quads/c14n/manifest.ttl",
        "rdf/rdf12/rdf-turtle/syntax/manifest.ttl",
        "rdf/rdf12/rdf-turtle/eval/manifest.ttl",
        "rdf/rdf12/rdf-trig/syntax/manifest.ttl",
        "rdf/rdf12/rdf-trig/eval/manifest.ttl",
        "rdf/rdf12/rdf-xml/eval/manifest.ttl",
    };

    private W3cRdfComplianceRunner() {
    }

    public static void main(final String[] args) throws Exception {
        Path root = null;
        boolean verbose = false;
        boolean failOnStoreDelta = false;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--rdf-tests" -> root = Path.of(args[++i]);
                case "--verbose" -> verbose = true;
                case "--fail-on-store-delta" -> failOnStoreDelta = true;
                default -> throw new IllegalArgumentException("Unknown arg: " + args[i]);
            }
        }
        if (root == null) {
            throw new IllegalArgumentException("Pass --rdf-tests <path-to-w3c-rdf-tests>");
        }

        final Path dbDir = Files.createTempDirectory("tripatha-w3c-rdf-");
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix("w3crdf_");
        conf.setInfer(false);
        conf.setDisplayQueryPlan(false);
        try (RocksStore store = RocksStore.open(dbDir)) {
            final SailRepository repo = RyaSailFactory.createRepository(store, conf);
            try (SailRepositoryConnection conn = repo.getConnection()) {
                final Map<String, SuiteScore> scores = new LinkedHashMap<>();
                final List<String> failures = new ArrayList<>();

            for (final String rel : MANIFESTS) {
                final Path manifestPath = root.resolve(rel);
                if (!Files.exists(manifestPath)) {
                    System.err.println("Missing manifest: " + manifestPath);
                    continue;
                }
                final String suiteKey = rel.replace("rdf/", "").replace("/manifest.ttl", "");
                final SuiteScore score = new SuiteScore(suiteKey);
                scores.put(suiteKey, score);

                final Model manifest = parseManifest(manifestPath);
                final String assumedBase = manifest.filter(null, MF_ASSUMED_BASE, null)
                        .objects().stream().findFirst().map(Value::stringValue).orElse(null);

                final List<Resource> entries = new ArrayList<>();
                for (final Statement st : manifest.filter(null, MF_ENTRIES, null)) {
                    if (st.getObject() instanceof Resource listHead) {
                        for (final Value v : RDFCollections.asValues(manifest, listHead, new ArrayList<>())) {
                            if (v instanceof Resource r) {
                                entries.add(r);
                            }
                        }
                    }
                }

                for (final Resource entry : entries) {
                    final String name = manifest.filter(entry, MF_NAME, null).objects().stream()
                            .findFirst().map(Value::stringValue).orElse(entry.stringValue());
                    final Optional<IRI> typeOpt = manifest.filter(entry, RDF.TYPE, null).objects().stream()
                            .filter(v -> v instanceof IRI && v.stringValue().startsWith(RDFT))
                            .map(v -> (IRI) v)
                            .findFirst();
                    if (typeOpt.isEmpty()) {
                        score.skipped++;
                        continue;
                    }
                    final String typeLocal = typeOpt.get().getLocalName();
                    final Optional<Path> actionOpt = resolveFile(manifest, entry, MF_ACTION, manifestPath);
                    if (actionOpt.isEmpty() || !Files.exists(actionOpt.get())) {
                        score.skipped++;
                        continue;
                    }
                    final Path actionFile = actionOpt.get();
                    final String relAction = manifestPath.getParent().relativize(actionFile).toString().replace('\\', '/');
                    final String baseUri = assumedBase != null
                            ? assumedBase + relAction
                            : actionFile.toUri().toString();

                    final RDFFormat fmt = formatForType(typeLocal);
                    if (fmt == null) {
                        score.skipped++;
                        continue;
                    }

                    final boolean isNegative = typeLocal.contains("Negative");
                    final boolean isEval = typeLocal.endsWith("Eval");
                    final boolean isC14n = typeLocal.endsWith("C14N");

                    if (isNegative) {
                        score.total++;
                        try {
                            parseStrict(actionFile, fmt, baseUri);
                            score.parserFailed++;
                            score.storeFailed++;
                            failures.add("[NEG-ACCEPTED] " + suiteKey + " :: " + name);
                        } catch (final Exception expected) {
                            score.parserPassed++;
                            score.storePassed++;
                        }
                        continue;
                    }

                    if (isC14n) {
                        score.total++;
                        final Optional<Path> resultOpt = resolveFile(manifest, entry, MF_RESULT, manifestPath);
                        if (resultOpt.isEmpty() || !Files.exists(resultOpt.get())) {
                            score.total--;
                            score.skipped++;
                            continue;
                        }
                        final Model parsed;
                        final Model expected;
                        try {
                            parsed = parseStrict(actionFile, fmt, baseUri);
                            expected = parseStrict(resultOpt.get(), fmt, baseUri);
                            final StringWriter sw = new StringWriter();
                            final RDFWriter writer = Rio.createWriter(fmt, sw);
                            writer.startRDF();
                            for (final Statement st : parsed) {
                                writer.handleStatement(st);
                            }
                            writer.endRDF();
                            final Model reParsed = parseStrictBytes(
                                    sw.toString().getBytes(StandardCharsets.UTF_8), fmt, baseUri);
                            if (Models.isomorphic(reParsed, expected)) {
                                score.parserPassed++;
                            } else {
                                score.parserFailed++;
                                failures.add("[C14N-PARSER] " + suiteKey + " :: " + name);
                            }
                        } catch (final Exception e) {
                            score.parserFailed++;
                            score.storeFailed++;
                            failures.add("[C14N-PARSER-ERR] " + suiteKey + " :: " + name + " -> " + shortErr(e));
                            continue;
                        }
                        try {
                            final Model roundTripped = roundTripTripatha(conn, parsed);
                            if (Models.isomorphic(roundTripped, expected)) {
                                score.storePassed++;
                            } else {
                                score.storeFailed++;
                                failures.add("[C14N-STORE] " + suiteKey + " :: " + name
                                        + " (exp=" + expected.size() + ", got=" + roundTripped.size() + ")");
                            }
                        } catch (final Exception e) {
                            score.storeFailed++;
                            failures.add("[C14N-STORE-ERR] " + suiteKey + " :: " + name + " -> " + shortErr(e));
                        }
                        continue;
                    }

                    if (isEval) {
                        score.total++;
                        final Optional<Path> resultOpt = resolveFile(manifest, entry, MF_RESULT, manifestPath);
                        if (resultOpt.isEmpty() || !Files.exists(resultOpt.get())) {
                            score.total--;
                            score.skipped++;
                            continue;
                        }
                        final RDFFormat resFmt = resultOpt.get().toString().endsWith(".nq")
                                ? RDFFormat.NQUADS : RDFFormat.NTRIPLES;
                        final Model parsed;
                        final Model expected;
                        try {
                            parsed = parseStrict(actionFile, fmt, baseUri);
                            expected = parseStrict(resultOpt.get(), resFmt, baseUri);
                            if (Models.isomorphic(parsed, expected)) {
                                score.parserPassed++;
                            } else {
                                score.parserFailed++;
                                failures.add("[EVAL-PARSER] " + suiteKey + " :: " + name
                                        + " (exp=" + expected.size() + ", got=" + parsed.size() + ")");
                            }
                        } catch (final Exception e) {
                            score.parserFailed++;
                            score.storeFailed++;
                            failures.add("[EVAL-PARSER-ERR] " + suiteKey + " :: " + name + " -> " + shortErr(e));
                            continue;
                        }
                        try {
                            final Model roundTripped = roundTripTripatha(conn, parsed);
                            if (Models.isomorphic(roundTripped, expected)) {
                                score.storePassed++;
                            } else {
                                score.storeFailed++;
                                failures.add("[EVAL-STORE] " + suiteKey + " :: " + name
                                        + " (exp=" + expected.size() + ", got=" + roundTripped.size() + ")");
                            }
                        } catch (final Exception e) {
                            score.storeFailed++;
                            failures.add("[EVAL-STORE-ERR] " + suiteKey + " :: " + name + " -> " + shortErr(e));
                        }
                        continue;
                    }

                    // Positive syntax test: parse + Tripatha store round-trip!
                    score.total++;
                    try {
                        final Model parsed = parseStrict(actionFile, fmt, baseUri);
                        score.parserPassed++;
                        try {
                            final Model roundTripped = roundTripTripatha(conn, parsed);
                            if (Models.isomorphic(roundTripped, parsed)) {
                                score.storePassed++;
                            } else {
                                score.storeFailed++;
                                failures.add("[POS-STORE] " + suiteKey + " :: " + name
                                        + " (parsed=" + parsed.size() + ", stored=" + roundTripped.size() + ")");
                            }
                        } catch (final Exception se) {
                            score.storeFailed++;
                            failures.add("[POS-STORE-ERR] " + suiteKey + " :: " + name + " -> " + shortErr(se));
                        }
                    } catch (final Exception e) {
                        score.parserFailed++;
                        score.storeFailed++;
                        failures.add("[POS-PARSER-ERR] " + suiteKey + " :: " + name + " -> " + shortErr(e));
                    }
                }
            }

                printReport(scores, failures, verbose);
                if (failOnStoreDelta) {
                    int storeDeltas = 0;
                    for (final SuiteScore sc : scores.values()) {
                        if (sc.storePassed < sc.parserPassed) {
                            storeDeltas += (sc.parserPassed - sc.storePassed);
                        }
                    }
                    if (storeDeltas > 0) {
                        System.err.println("FAIL: " + storeDeltas + " Tripatha storage round-trip delta(s) vs Rio parser.");
                        System.exit(1);
                    }
                }
            } finally {
                repo.shutDown();
            }
        } finally {
            deleteTree(dbDir);
        }
    }

    private static RDFFormat formatForType(final String typeLocal) {
        if (typeLocal.startsWith("TestNTriples")) {
            return RDFFormat.NTRIPLES;
        }
        if (typeLocal.startsWith("TestNQuads")) {
            return RDFFormat.NQUADS;
        }
        if (typeLocal.startsWith("TestTurtle")) {
            return RDFFormat.TURTLE;
        }
        if (typeLocal.startsWith("TestTrig")) {
            return RDFFormat.TRIG;
        }
        if (typeLocal.startsWith("TestXML")) {
            return RDFFormat.RDFXML;
        }
        return null;
    }

    private static Model parseManifest(final Path manifestPath) throws IOException {
        try (InputStream in = Files.newInputStream(manifestPath)) {
            return Rio.parse(in, manifestPath.toUri().toString(), RDFFormat.TURTLE);
        }
    }

    private static Optional<Path> resolveFile(final Model manifest, final Resource entry, final IRI pred,
            final Path manifestPath) {
        final String manifestBase = manifestPath.getParent().toUri().toString();
        return manifest.filter(entry, pred, null).objects().stream()
                .filter(v -> v instanceof IRI)
                .findFirst()
                .map(v -> {
                    final String s = v.stringValue();
                    if (s.startsWith("file:")) {
                        return Path.of(URI.create(s));
                    }
                    if (s.startsWith(manifestBase)) {
                        return manifestPath.getParent().resolve(s.substring(manifestBase.length()));
                    }
                    final int slash = s.lastIndexOf('/');
                    return manifestPath.getParent().resolve(slash >= 0 ? s.substring(slash + 1) : s);
                });
    }

    private static ParserConfig strictConfig() {
        final ParserConfig cfg = new ParserConfig();
        cfg.set(BasicParserSettings.VERIFY_URI_SYNTAX, true);
        cfg.set(BasicParserSettings.VERIFY_RELATIVE_URIS, true);
        cfg.set(BasicParserSettings.VERIFY_LANGUAGE_TAGS, true);
        cfg.set(BasicParserSettings.VERIFY_DATATYPE_VALUES, false);
        cfg.set(BasicParserSettings.FAIL_ON_UNKNOWN_DATATYPES, false);
        cfg.set(BasicParserSettings.FAIL_ON_UNKNOWN_LANGUAGES, false);
        cfg.set(NTriplesParserSettings.FAIL_ON_INVALID_LINES, true);
        return cfg;
    }

    private static Model parseStrict(final Path file, final RDFFormat fmt, final String baseUri) throws IOException {
        return parseStrictBytes(Files.readAllBytes(file), fmt, baseUri);
    }

    private static Model parseStrictBytes(final byte[] bytes, final RDFFormat fmt, final String baseUri)
            throws IOException {
        final Model model = new LinkedHashModel();
        final RDFParser parser = Rio.createParser(fmt);
        parser.setParserConfig(strictConfig());
        parser.setRDFHandler(new StatementCollector(model));
        try (InputStream in = new ByteArrayInputStream(bytes)) {
            parser.parse(in, baseUri);
        }
        return model;
    }

    /**
     * Writes every parsed statement into a clean Tripatha Sail + RocksDB store and reads all
     * statements back, restoring internal blank-node IRIs ({@link RyaSchema#BNODE_NAMESPACE}) to
     * logical {@code BNode}s recursively (matching {@code BlankNodeOutput}).
     */
    private static Model roundTripTripatha(final SailRepositoryConnection conn, final Model input) {
        conn.clear();
        if (!input.isEmpty()) {
            conn.add(input);
        }
        final Model out = new LinkedHashModel();
        try (RepositoryResult<Statement> it = conn.getStatements(null, null, null, false)) {
            while (it.hasNext()) {
                out.add(restoreBlankNodes(it.next()));
            }
        }
        return out;
    }

    private static Statement restoreBlankNodes(final Statement st) {
        final Resource ctx = st.getContext() == null ? null : (Resource) restoreValue(st.getContext());
        final Resource subj = (Resource) restoreValue(st.getSubject());
        final Value obj = restoreValue(st.getObject());
        return ctx == null ? VF.createStatement(subj, st.getPredicate(), obj)
                : VF.createStatement(subj, st.getPredicate(), obj, ctx);
    }

    private static Value restoreValue(final Value value) {
        if (value instanceof IRI && value.stringValue().startsWith(RyaSchema.BNODE_NAMESPACE)) {
            return VF.createBNode(value.stringValue().substring(RyaSchema.BNODE_NAMESPACE.length()));
        }
        if (value instanceof TripleTerm tt) {
            final Resource s = (Resource) restoreValue(tt.getSubject());
            final Value o = restoreValue(tt.getObject());
            return VF.createTripleTerm(s, tt.getPredicate(), o);
        }
        return value;
    }

    private static String shortErr(final Throwable t) {
        final String msg = t.getMessage();
        return t.getClass().getSimpleName() + (msg == null ? "" : ": " + msg.replace('\n', ' ').trim());
    }

    private static void printReport(final Map<String, SuiteScore> scores, final List<String> failures,
            final boolean verbose) {
        int tot = 0, pPass = 0, sPass = 0, skip = 0;
        int r11Tot = 0, r11P = 0, r11S = 0;
        int r12Tot = 0, r12P = 0, r12S = 0;

        System.out.println();
        System.out.printf("%-34s %6s %13s %13s%n", "W3C RDF Manifest", "Tests", "Rio Parser", "Tripatha Store");
        System.out.println("-".repeat(72));
        for (final SuiteScore sc : scores.values()) {
            tot += sc.total;
            pPass += sc.parserPassed;
            sPass += sc.storePassed;
            skip += sc.skipped;
            if (sc.name.startsWith("rdf11/")) {
                r11Tot += sc.total;
                r11P += sc.parserPassed;
                r11S += sc.storePassed;
            } else {
                r12Tot += sc.total;
                r12P += sc.parserPassed;
                r12S += sc.storePassed;
            }
            System.out.printf(java.util.Locale.ROOT, "%-34s %6d %5d (%5.1f%%) %5d (%5.1f%%)%n",
                    sc.name, sc.total,
                    sc.parserPassed, pct(sc.parserPassed, sc.total),
                    sc.storePassed, pct(sc.storePassed, sc.total));
        }
        System.out.println("-".repeat(72));
        System.out.printf(java.util.Locale.ROOT, "%-34s %6d %5d (%5.1f%%) %5d (%5.1f%%)%n",
                "SUBTOTAL RDF 1.1", r11Tot, r11P, pct(r11P, r11Tot), r11S, pct(r11S, r11Tot));
        System.out.printf(java.util.Locale.ROOT, "%-34s %6d %5d (%5.1f%%) %5d (%5.1f%%)%n",
                "SUBTOTAL RDF 1.2", r12Tot, r12P, pct(r12P, r12Tot), r12S, pct(r12S, r12Tot));
        System.out.printf(java.util.Locale.ROOT, "%-34s %6d %5d (%5.1f%%) %5d (%5.1f%%)  (skipped=%d)%n",
                "TOTAL RDF 1.1 + RDF 1.2", tot, pPass, pct(pPass, tot), sPass, pct(sPass, tot), skip);

        final Map<String, Integer> byKind = new TreeMap<>();
        for (final String f : failures) {
            final int close = f.indexOf(']');
            final String tag = close > 0 ? f.substring(0, close + 1) : "[OTHER]";
            byKind.merge(tag, 1, Integer::sum);
        }
        if (!byKind.isEmpty()) {
            System.out.println("\nFailure breakdown by category: " + byKind);
        }
        if (verbose) {
            System.out.println("\nDetailed failures (" + failures.size() + "):");
            for (final String f : failures) {
                System.out.println("  " + f);
            }
        }
    }

    private static double pct(final int pass, final int total) {
        return total == 0 ? 100.0 : (100.0 * pass) / total;
    }

    private static void deleteTree(final Path root) {
        try (var stream = Files.walk(root)) {
            stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (final IOException ignored) {
                }
            });
        } catch (final IOException ignored) {
        }
    }

    private static final class SuiteScore {
        final String name;
        int total;
        int parserPassed;
        int parserFailed;
        int storePassed;
        int storeFailed;
        int skipped;

        SuiteScore(final String name) {
            this.name = name;
        }
    }
}
