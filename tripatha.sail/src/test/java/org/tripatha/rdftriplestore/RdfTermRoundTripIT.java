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
package org.tripatha.rdftriplestore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.TripleTerm;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.LinkedHashModel;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.util.Models;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.Binding;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.QueryResults;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.query.impl.ListBindingSet;
import org.eclipse.rdf4j.query.impl.MutableTupleQueryResult;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.tripatha.RyaSailITBase;
import org.tripatha.api.domain.RyaSchema;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Exhaustive RDF 1.1 / RDF 1.2 term and XSD datatype round-trip matrix verified against RDF4J's
 * reference {@link MemoryStore}. Exercises every standard XSD datatype (including {@code xsd:anyURI},
 * numeric subtypes, temporal/duration/binary types), RDF language &amp; directional language strings,
 * ill-typed literals, control bytes, blank nodes, IRIs, and nested RDF 1.2 triple terms across both
 * default and active uncommitted transaction modes.
 */
class RdfTermRoundTripIT {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final String EX = "http://example.org/rt/";
    private static final IRI PRED = VF.createIRI(EX + "v");
    private static final IRI GRAPH = VF.createIRI(EX + "g1");
    private static final IRI CUSTOM_DT = VF.createIRI(EX + "customDt");

    @Nested
    class DefaultMode extends Cases {
    }

    @Nested
    class ActiveTransactionMode extends Cases {
        @Override
        protected StoreRdfConfiguration roundTripConf() {
            final StoreRdfConfiguration conf = newConf();
            conf.setTxEnabled(true);
            conf.setTxJournal(true);
            return conf;
        }

        @Override
        protected boolean keepTransactionOpen() {
            return true;
        }
    }

    abstract static class Cases extends RyaSailITBase {
        private SailRepository tripathaRepo;
        private SailRepository memoryRepo;
        private SailRepositoryConnection tripathaConn;
        private SailRepositoryConnection memoryConn;

        protected StoreRdfConfiguration roundTripConf() {
            return newConf();
        }

        protected boolean keepTransactionOpen() {
            return false;
        }

        @BeforeEach
        void openRepos() throws Exception {
            tripathaRepo = new SailRepository(newStore(roundTripConf(), false));
            tripathaRepo.init();
            tripathaConn = tripathaRepo.getConnection();
            if (keepTransactionOpen()) {
                tripathaConn.begin();
            }

            memoryRepo = new SailRepository(new MemoryStore());
            memoryRepo.init();
            memoryConn = memoryRepo.getConnection();
        }

        @AfterEach
        void closeRepos() {
            if (tripathaConn != null) {
                if (tripathaConn.isActive()) {
                    tripathaConn.commit();
                }
                tripathaConn.close();
            }
            if (memoryConn != null) {
                memoryConn.close();
            }
            if (tripathaRepo != null) {
                tripathaRepo.shutDown();
            }
            if (memoryRepo != null) {
                memoryRepo.shutDown();
            }
        }

        @Test
        void allXsdDatatypesAndRdfTermKindsRoundTripAndQueryParity() {
            final Map<String, Value> terms = buildAllTerms();
            for (final Map.Entry<String, Value> e : terms.entrySet()) {
                final IRI subj = VF.createIRI(EX + "item_" + e.getKey());
                final Value obj = e.getValue();
                tripathaConn.add(subj, PRED, obj);
                memoryConn.add(subj, PRED, obj);
                // Also store a copy in a named graph
                tripathaConn.add(subj, PRED, obj, GRAPH);
                memoryConn.add(subj, PRED, obj, GRAPH);
            }

            // Blank-node subject statements
            final BNode bnSubj = VF.createBNode("rtSubj");
            tripathaConn.add(bnSubj, PRED, VF.createLiteral("from-bnode"));
            memoryConn.add(bnSubj, PRED, VF.createLiteral("from-bnode"));

            // 1. Exact storage round-trip parity (all datatypes, lexicals, lang tags, directions, triple terms)
            assertTrue(Models.isomorphic(dumpNormalized(tripathaConn), dumpNormalized(memoryConn)),
                    "Storage round-trip diverged from MemoryStore");

            // 2. SPARQL term-kind & metadata parity over default graph
            assertSelectParity("""
                    PREFIX ex: <http://example.org/rt/>
                    SELECT ?s ?o
                           (isIRI(?o) AS ?isI)
                           (isBlank(?o) AS ?isB)
                           (isLiteral(?o) AS ?isL)
                           (isTRIPLE(?o) AS ?isT)
                           (COALESCE(DATATYPE(?o), "err") AS ?dt)
                           (COALESCE(LANG(?o), "err") AS ?lg)
                           (COALESCE(LANGDIR(?o), "err") AS ?ld)
                    WHERE { ?s ex:v ?o }
                    """);

            // 3. Named graph parity
            assertSelectParity("""
                    PREFIX ex: <http://example.org/rt/>
                    SELECT ?g ?s ?o WHERE { GRAPH ?g { ?s ex:v ?o } }
                    """);

            // 4. Exact point-lookup by object for every non-blank-node term (catches resolver/index mismatches)
            for (final Map.Entry<String, Value> e : terms.entrySet()) {
                final Value v = e.getValue();
                if (containsBNode(v)) {
                    continue;
                }
                final Model actual = dumpNormalized(tripathaConn, null, PRED, v);
                final Model expected = dumpNormalized(memoryConn, null, PRED, v);
                assertTrue(Models.isomorphic(actual, expected),
                        "Point lookup mismatch for term [" + e.getKey() + "] = " + v
                                + "\nExpected: " + expected + "\nActual: " + actual);
            }

            // 5. If in active transaction mode, commit and re-verify storage round-trip post-commit
            if (keepTransactionOpen()) {
                tripathaConn.commit();
                assertTrue(Models.isomorphic(dumpNormalized(tripathaConn), dumpNormalized(memoryConn)),
                        "Post-commit storage round-trip diverged from MemoryStore");
            }
        }

        private static Map<String, Value> buildAllTerms() {
            final Map<String, Value> m = new LinkedHashMap<>();
            // Strings & URI-like XSD types
            m.put("xsd_string", VF.createLiteral("hello world", XSD.STRING));
            m.put("xsd_string_unicode", VF.createLiteral("a\uD83D\uDE00b", XSD.STRING));
            m.put("xsd_string_ctrl0", VF.createLiteral("a\u0000b", XSD.STRING));
            m.put("xsd_string_ctrl1", VF.createLiteral("a\u0001b", XSD.STRING));
            m.put("xsd_anyURI", VF.createLiteral("http://example.org/same-as-iri", XSD.ANYURI));
            m.put("iri_same_lex", VF.createIRI("http://example.org/same-as-iri"));
            m.put("xsd_normalizedString", VF.createLiteral("norm str", XSD.NORMALIZEDSTRING));
            m.put("xsd_token", VF.createLiteral("tok1", XSD.TOKEN));
            m.put("xsd_language", VF.createLiteral("en-US", XSD.LANGUAGE));
            m.put("xsd_NMTOKEN", VF.createLiteral("nmtok", XSD.NMTOKEN));
            m.put("xsd_Name", VF.createLiteral("myName", XSD.NAME));
            m.put("xsd_NCName", VF.createLiteral("myNCName", XSD.NCNAME));

            // Booleans (canonical and non-canonical lexicals)
            m.put("xsd_bool_true", VF.createLiteral("true", XSD.BOOLEAN));
            m.put("xsd_bool_false", VF.createLiteral("false", XSD.BOOLEAN));
            m.put("xsd_bool_0", VF.createLiteral("0", XSD.BOOLEAN));
            m.put("xsd_bool_1", VF.createLiteral("1", XSD.BOOLEAN));

            // Numeric XSD types
            m.put("xsd_decimal", VF.createLiteral("12.340", XSD.DECIMAL));
            m.put("xsd_integer", VF.createLiteral("42", XSD.INTEGER));
            m.put("xsd_integer_plus", VF.createLiteral("+42", XSD.INTEGER));
            m.put("xsd_integer_big", VF.createLiteral("-999999999999999999999", XSD.INTEGER));
            m.put("xsd_nonPositiveInteger", VF.createLiteral("-5", XSD.NON_POSITIVE_INTEGER));
            m.put("xsd_negativeInteger", VF.createLiteral("-1", XSD.NEGATIVE_INTEGER));
            m.put("xsd_long", VF.createLiteral("9223372036854775807", XSD.LONG));
            m.put("xsd_int", VF.createLiteral("-2147483648", XSD.INT));
            m.put("xsd_short", VF.createLiteral("32767", XSD.SHORT));
            m.put("xsd_byte_neg", VF.createLiteral("-128", XSD.BYTE));
            m.put("xsd_byte_pos", VF.createLiteral("127", XSD.BYTE));
            m.put("xsd_nonNegativeInteger", VF.createLiteral("0", XSD.NON_NEGATIVE_INTEGER));
            m.put("xsd_unsignedLong", VF.createLiteral("18446744073709551615", XSD.UNSIGNED_LONG));
            m.put("xsd_unsignedInt", VF.createLiteral("4294967295", XSD.UNSIGNED_INT));
            m.put("xsd_unsignedShort", VF.createLiteral("65535", XSD.UNSIGNED_SHORT));
            m.put("xsd_unsignedByte", VF.createLiteral("255", XSD.UNSIGNED_BYTE));
            m.put("xsd_positiveInteger", VF.createLiteral("1", XSD.POSITIVE_INTEGER));
            m.put("xsd_float", VF.createLiteral("1.5", XSD.FLOAT));
            m.put("xsd_float_inf", VF.createLiteral("INF", XSD.FLOAT));
            m.put("xsd_float_nan", VF.createLiteral("NaN", XSD.FLOAT));
            m.put("xsd_double", VF.createLiteral("3.14159", XSD.DOUBLE));
            m.put("xsd_double_neginf", VF.createLiteral("-INF", XSD.DOUBLE));
            m.put("xsd_double_nan", VF.createLiteral("NaN", XSD.DOUBLE));

            // Temporal & duration XSD types
            m.put("xsd_dateTime_utc", VF.createLiteral("2026-06-15T10:30:00Z", XSD.DATETIME));
            m.put("xsd_dateTime_tz", VF.createLiteral("2026-06-15T10:30:00.125-05:00", XSD.DATETIME));
            m.put("xsd_dateTimeStamp", VF.createLiteral("2026-06-15T10:30:00+02:00", XSD.DATETIMESTAMP));
            m.put("xsd_date", VF.createLiteral("2026-06-15", XSD.DATE));
            m.put("xsd_time", VF.createLiteral("10:30:00Z", XSD.TIME));
            m.put("xsd_gYear", VF.createLiteral("2026", XSD.GYEAR));
            m.put("xsd_gYearMonth", VF.createLiteral("2026-06", XSD.GYEARMONTH));
            m.put("xsd_gMonth", VF.createLiteral("--06", XSD.GMONTH));
            m.put("xsd_gMonthDay", VF.createLiteral("--06-15", XSD.GMONTHDAY));
            m.put("xsd_gDay", VF.createLiteral("---15", XSD.GDAY));
            m.put("xsd_duration", VF.createLiteral("P1Y2M3DT4H5M6S", XSD.DURATION));
            m.put("xsd_yearMonthDuration", VF.createLiteral("P1Y6M", XSD.YEARMONTHDURATION));
            m.put("xsd_dayTimeDuration", VF.createLiteral("P3DT4H", XSD.DAYTIMEDURATION));

            // Binary XSD types
            m.put("xsd_hexBinary", VF.createLiteral("48656C6C6F", XSD.HEXBINARY));
            m.put("xsd_base64Binary", VF.createLiteral("SGVsbG8=", XSD.BASE64BINARY));

            // RDF special literals
            m.put("rdf_langString", VF.createLiteral("hello", "en"));
            m.put("rdf_langString_region", VF.createLiteral("colour", "en-GB"));
            m.put("rdf_dirLangString_rtl", VF.createLiteral("مرحبا", "ar", Literal.BaseDirection.RTL));
            m.put("rdf_dirLangString_ltr", VF.createLiteral("Hello", "en", Literal.BaseDirection.LTR));
            m.put("rdf_HTML", VF.createLiteral("<b>hi</b>", RDF.HTML));
            m.put("rdf_XMLLiteral", VF.createLiteral("<a/>", RDF.XMLLITERAL));
            m.put("custom_dt", VF.createLiteral("custom-val", CUSTOM_DT));
            m.put("custom_dt_ctrl", VF.createLiteral("c\u0000d\u0001e", CUSTOM_DT));

            // Ill-typed literals (valid RDF syntax!)
            m.put("ill_integer", VF.createLiteral("not-an-int", XSD.INTEGER));
            m.put("ill_boolean", VF.createLiteral("maybe", XSD.BOOLEAN));
            m.put("ill_double", VF.createLiteral("not-a-double", XSD.DOUBLE));
            m.put("ill_dateTime", VF.createLiteral("not-a-date", XSD.DATETIME));

            // Blank node & RDF 1.2 triple terms (simple, bnode-bearing, anyURI-bearing, nested)
            final BNode bnObj = VF.createBNode("rtObj");
            m.put("bnode_obj", bnObj);
            final TripleTerm inner = VF.createTripleTerm(
                    VF.createIRI(EX + "s"), VF.createIRI(EX + "p"), VF.createLiteral("http://example.org/u", XSD.ANYURI));
            m.put("tt_anyuri_obj", inner);
            m.put("tt_nested", VF.createTripleTerm(VF.createIRI(EX + "claim"), VF.createIRI(EX + "about"), inner));
            m.put("tt_bnode", VF.createTripleTerm(bnObj, VF.createIRI(EX + "rel"), VF.createLiteral(7)));
            return m;
        }

        private static boolean containsBNode(final Value v) {
            if (v instanceof BNode) {
                return true;
            }
            if (v instanceof TripleTerm tt) {
                return containsBNode(tt.getSubject()) || containsBNode(tt.getObject());
            }
            return false;
        }

        private void assertSelectParity(final String sparql) {
            final MutableTupleQueryResult actual = normalize(
                    tripathaConn.prepareTupleQuery(QueryLanguage.SPARQL, sparql).evaluate());
            final MutableTupleQueryResult expected = normalize(
                    memoryConn.prepareTupleQuery(QueryLanguage.SPARQL, sparql).evaluate());
            if (!QueryResults.equals(actual, expected)) {
                actual.beforeFirst();
                expected.beforeFirst();
                assertEquals(toList(expected), toList(actual), "Parity mismatch for query:\n" + sparql);
            }
        }

        private static Model dumpNormalized(final SailRepositoryConnection conn) {
            return dumpNormalized(conn, null, null, null);
        }

        private static Model dumpNormalized(final SailRepositoryConnection conn, final Resource s, final IRI p,
                final Value o) {
            final Map<String, BNode> bnodes = new HashMap<>();
            final Model out = new LinkedHashModel();
            try (var it = conn.getStatements(s, p, o, false)) {
                while (it.hasNext()) {
                    out.add(normalizeStmt(it.next(), bnodes));
                }
            }
            return out;
        }

        private static MutableTupleQueryResult normalize(final TupleQueryResult tqr) {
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
    }
}
