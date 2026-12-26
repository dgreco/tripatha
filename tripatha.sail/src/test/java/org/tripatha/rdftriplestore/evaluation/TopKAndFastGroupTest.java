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
package org.tripatha.rdftriplestore.evaluation;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.CloseableIteratorIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.LinkedHashModel;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.evaluation.TripleSource;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.DefaultEvaluationStrategy;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.impl.EmptyBindingSet;
import org.eclipse.rdf4j.query.parser.sparql.SPARQLParser;
import org.junit.jupiter.api.Test;

/**
 * Exact parity tests comparing {@link TopKOrderStep} (O50a) and {@link FastGroupStep} (O50b)
 * against RDF4J's stock {@link DefaultEvaluationStrategy}.
 */
class TopKAndFastGroupTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    @Test
    void topKOrderMatchesStockEvaluationAcrossLimitsOffsetsAndTies() {
        final Model m = new LinkedHashModel();
        final IRI score = VF.createIRI("urn:score");
        final IRI tag = VF.createIRI("urn:tag");
        for (int i = 1; i <= 50; i++) {
            final IRI s = VF.createIRI("urn:item:" + String.format("%02d", i));
            m.add(s, score, VF.createLiteral(i % 7));
            m.add(s, tag, VF.createLiteral("t" + (50 - i)));
        }

        assertParity(m, "SELECT ?s ?v WHERE { ?s <urn:score> ?v } ORDER BY DESC(?v) ASC(?s) LIMIT 5");
        assertParity(m, "SELECT ?s ?v WHERE { ?s <urn:score> ?v } ORDER BY DESC(?v) ASC(?s) OFFSET 3 LIMIT 7");
        assertParity(m, "SELECT ?s (?v * 2 AS ?dbl) WHERE { ?s <urn:score> ?v } ORDER BY DESC(?v * 2) ?s LIMIT 8");
        assertParity(m, "SELECT ?s ?v WHERE { ?s <urn:score> ?v } ORDER BY ?v ?s OFFSET 100 LIMIT 5");
    }

    @Test
    void fastGroupMatchesStockEvaluationForCountSumAvgAndFloatCasts() {
        final Model m = new LinkedHashModel();
        final IRI group = VF.createIRI("urn:g");
        final IRI price = VF.createIRI("urn:price");
        final IRI qty = VF.createIRI("urn:qty");
        for (int i = 1; i <= 30; i++) {
            final IRI s = VF.createIRI("urn:o:" + i);
            m.add(s, group, VF.createIRI("urn:vendor:" + (i % 4)));
            m.add(s, price, VF.createLiteral(String.format(Locale.ROOT, "%.2f", 10.0 + i * 1.25), XSD.STRING));
            if (i % 3 != 0) {
                m.add(s, qty, VF.createLiteral(i));
            }
        }
        // Group with a non-numeric value to verify SPARQL error -> unbound aggregate semantics
        m.add(VF.createIRI("urn:o:bad"), group, VF.createIRI("urn:vendor:bad"));
        m.add(VF.createIRI("urn:o:bad"), price, VF.createLiteral("not-a-number", XSD.STRING));

        assertParity(m, """
                PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
                SELECT ?g (AVG(xsd:float(xsd:string(?p))) AS ?avg) (COUNT(?s) AS ?n)
                WHERE { ?s <urn:g> ?g ; <urn:price> ?p }
                GROUP BY ?g
                ORDER BY DESC(?avg) ?g
                LIMIT 10
                """);
        assertParity(m, """
                SELECT ?g (COUNT(*) AS ?all) (COUNT(?q) AS ?withQ) (SUM(?q) AS ?sumQ) (AVG(?q) AS ?avgQ)
                WHERE { ?s <urn:g> ?g OPTIONAL { ?s <urn:qty> ?q } }
                GROUP BY ?g
                ORDER BY ?g
                """);
        // Empty result set with GROUP BY must emit 0 rows
        assertParity(m, "SELECT ?g (COUNT(*) AS ?n) WHERE { ?s <urn:missing> ?g } GROUP BY ?g");
        // Multi-key GROUP BY and MIN/MAX parity (O51c)
        assertParity(m, """
                SELECT ?g (MIN(?q) AS ?minQ) (MAX(?q) AS ?maxQ) (COUNT(?q) AS ?cntQ)
                WHERE { ?s <urn:g> ?g OPTIONAL { ?s <urn:qty> ?q } }
                GROUP BY ?g
                ORDER BY ?g
                """);
        assertParity(m, """
                PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
                SELECT ?g ?q (COUNT(?s) AS ?n) (AVG(xsd:float(xsd:string(?p))) AS ?avgP)
                WHERE { ?s <urn:g> ?g ; <urn:price> ?p OPTIONAL { ?s <urn:qty> ?q } }
                GROUP BY ?g ?q
                ORDER BY ?g ?q
                """);
    }

    @Test
    void fastDecimalParsersMatchJdkBitForBit() {
        final String[] edges = {
                "0", "-0", "+0", "0.0", "-0.0", "+0.0", "000.000", ".5", "-.5", "+.25", "5.", "-5.",
                "1", "12345.67", "99999.99", "0.0000001", "1234567", "1234567.0", "12345678",
                "1.23456789012345", "-987654.321", "1e5", "-3.14E-2", "  42.75  ", "INF", "+INF", "-INF", "NaN"
        };
        for (final String s : edges) {
            final float expectedF = switch (s.trim()) {
                case "INF", "+INF" -> Float.POSITIVE_INFINITY;
                case "-INF" -> Float.NEGATIVE_INFINITY;
                case "NaN" -> Float.NaN;
                default -> Float.parseFloat(s.trim());
            };
            assertEquals(Float.floatToRawIntBits(expectedF), Float.floatToRawIntBits(FastGroupStep.parseXsdFloat(s)),
                    "float mismatch for " + s);
            final double expectedD = switch (s.trim()) {
                case "INF", "+INF" -> Double.POSITIVE_INFINITY;
                case "-INF" -> Double.NEGATIVE_INFINITY;
                case "NaN" -> Double.NaN;
                default -> Double.parseDouble(s.trim());
            };
            assertEquals(Double.doubleToRawLongBits(expectedD), Double.doubleToRawLongBits(FastGroupStep.parseXsdDouble(s)),
                    "double mismatch for " + s);
        }
        final java.util.Random rng = new java.util.Random(42L);
        for (int i = 0; i < 20_000; i++) {
            final int mantissa = rng.nextInt(10_000_000);
            final int scale = rng.nextInt(8);
            final boolean neg = rng.nextBoolean();
            final String s = (neg ? "-" : "") + (scale == 0 ? Integer.toString(mantissa)
                    : String.format(Locale.ROOT, "%d.%0" + scale + "d", mantissa / (int) Math.pow(10, scale),
                            mantissa % (int) Math.pow(10, scale)));
            assertEquals(Float.floatToRawIntBits(Float.parseFloat(s)),
                    Float.floatToRawIntBits(FastGroupStep.parseXsdFloat(s)), "float mismatch for " + s);
            assertEquals(Double.doubleToRawLongBits(Double.parseDouble(s)),
                    Double.doubleToRawLongBits(FastGroupStep.parseXsdDouble(s)), "double mismatch for " + s);
        }
    }

    @Test
    void lazyEvaluationRespectsCloseBeforeConsumption() {
        final Model m = new LinkedHashModel();
        m.add(VF.createIRI("urn:s1"), VF.createIRI("urn:g"), VF.createIRI("urn:g1"));
        m.add(VF.createIRI("urn:s1"), VF.createIRI("urn:v"), VF.createLiteral(1));
        final AtomicInteger scans = new AtomicInteger();
        final TripleSource counting = new TripleSource() {
            @Override
            public CloseableIteration<? extends Statement> getStatements(final Resource subj, final IRI pred,
                    final Value obj, final Resource... contexts) {
                scans.incrementAndGet();
                return new CloseableIteratorIteration<>(m.filter(subj, pred, obj, contexts).iterator());
            }

            @Override
            public ValueFactory getValueFactory() {
                return VF;
            }
        };
        for (final String sparql : List.of(
                "SELECT ?g (COUNT(?s) AS ?n) WHERE { ?s <urn:g> ?g } GROUP BY ?g",
                "SELECT ?s ?v WHERE { ?s <urn:v> ?v } ORDER BY DESC(?v) LIMIT 5")) {
            scans.set(0);
            final TupleExpr expr = new SPARQLParser().parseQuery(sparql, "http://example.org/").getTupleExpr();
            final CloseableIteration<BindingSet> it = new RyaEvaluationStrategy(counting, null, null,
                    new EvaluationStatistics()).evaluate(expr, EmptyBindingSet.getInstance());
            assertEquals(0, scans.get(), "evaluate() must be lazy so TimeLimitIteration wraps it first: " + sparql);
            it.close();
            assertEquals(false, it.hasNext(), "closed iteration must not materialize: " + sparql);
            assertEquals(0, scans.get(), "closed iteration must not scan TripleSource: " + sparql);
        }
    }

    private static void assertParity(final Model model, final String sparql) {
        final TripleSource source = new TripleSource() {
            @Override
            public CloseableIteration<? extends Statement> getStatements(final Resource subj, final IRI pred,
                    final Value obj, final Resource... contexts) {
                return new CloseableIteratorIteration<>(model.filter(subj, pred, obj, contexts).iterator());
            }

            @Override
            public ValueFactory getValueFactory() {
                return VF;
            }
        };
        final TupleExpr expr1 = new SPARQLParser().parseQuery(sparql, "http://example.org/").getTupleExpr();
        final TupleExpr expr2 = expr1.clone();

        final List<BindingSet> expected = collect(new DefaultEvaluationStrategy(source, null).evaluate(expr1, EmptyBindingSet.getInstance()));
        final List<BindingSet> actual = collect(new RyaEvaluationStrategy(source, null, null, new EvaluationStatistics())
                .evaluate(expr2, EmptyBindingSet.getInstance()));
        assertEquals(expected, actual, "Mismatch for query:\n" + sparql);
    }

    @Test
    void fastGroupCountDistinctAndHavingParity() {
        final Model m = new LinkedHashModel();
        final IRI grp = VF.createIRI("urn:grp");
        final IRI item = VF.createIRI("urn:item");
        for (int i = 0; i < 6; i++) {
            final IRI s = VF.createIRI("urn:s" + i);
            final IRI g = VF.createIRI("urn:g" + (i % 2));
            m.add(s, grp, g);
            // Duplicate items inside the same group so COUNT(?x) != COUNT(DISTINCT ?x)
            m.add(s, item, VF.createIRI("urn:item" + (i % 3)));
            if (i % 2 == 0) {
                m.add(s, item, VF.createIRI("urn:item0"));
            }
        }
        // Unbound ?x in a group via OPTIONAL
        m.add(VF.createIRI("urn:s99"), grp, VF.createIRI("urn:g2"));

        assertParity(m, """
                SELECT ?g (COUNT(?s) AS ?rows) (COUNT(DISTINCT ?x) AS ?distinctItems) WHERE {
                  ?s <urn:grp> ?g .
                  OPTIONAL { ?s <urn:item> ?x }
                }
                GROUP BY ?g
                HAVING (COUNT(?s) > 1)
                ORDER BY DESC(?rows) ?g
                """);
    }

    @Test
    void fastGroupZeroKeyMultiKeyAndSampleParity() {
        final Model m = new LinkedHashModel();
        final IRI k1 = VF.createIRI("urn:k1");
        final IRI k2 = VF.createIRI("urn:k2");
        final IRI k3 = VF.createIRI("urn:k3");
        final IRI val = VF.createIRI("urn:val");
        final IRI tag = VF.createIRI("urn:tag");
        for (int i = 0; i < 8; i++) {
            final IRI s = VF.createIRI("urn:e" + i);
            m.add(s, k1, VF.createLiteral("A" + (i % 2)));
            m.add(s, k2, VF.createLiteral("B" + (i % 2)));
            m.add(s, k3, VF.createLiteral("C" + (i % 2)));
            m.add(s, val, VF.createLiteral(i + 1));
            m.add(s, tag, VF.createLiteral("tag-" + (i % 2)));
        }

        // 0-key global aggregates (non-empty)
        assertParity(m, """
                SELECT (COUNT(?s) AS ?n) (SUM(?v) AS ?tot) (AVG(?v) AS ?avg) (MIN(?v) AS ?lo) (MAX(?v) AS ?hi) WHERE {
                  ?s <urn:val> ?v .
                }
                """);

        // 0-key global aggregates on empty input (SPARQL 1.1: 1 row with COUNT=0, SUM=0, AVG=0, MIN/MAX unbound)
        assertParity(m, """
                SELECT (COUNT(?s) AS ?n) (SUM(?v) AS ?tot) (AVG(?v) AS ?avg) (MIN(?v) AS ?lo) (MAX(?v) AS ?hi) WHERE {
                  ?s <urn:doesNotExist> ?v .
                }
                """);

        // 3-key GROUP BY + SAMPLE
        assertParity(m, """
                SELECT ?a ?b ?c (SUM(?v) AS ?tot) (SAMPLE(?t) AS ?anyTag) WHERE {
                  ?s <urn:k1> ?a ; <urn:k2> ?b ; <urn:k3> ?c ; <urn:val> ?v ; <urn:tag> ?t .
                }
                GROUP BY ?a ?b ?c
                ORDER BY ?a ?b ?c
                """);
    }

    private static List<BindingSet> collect(final CloseableIteration<BindingSet> it) {
        final List<BindingSet> out = new ArrayList<>();
        try (it) {
            while (it.hasNext()) {
                out.add(it.next());
            }
        }
        return out;
    }
}
