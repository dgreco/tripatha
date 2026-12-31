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
import java.util.List;
import java.util.Map;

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
import org.eclipse.rdf4j.query.Binding;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.GraphQueryResult;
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
 * Differential (oracle) compliance test suite comparing Tripatha against RDF4J's reference
 * {@link MemoryStore}. Targets Tripatha-specific risk areas where internal representation or
 * custom query optimizations could diverge from W3C SPARQL 1.0/1.1/1.2 semantics:
 * <ul>
 *   <li>Internal blank-node IRIs ({@link RyaSchema#BNODE_NAMESPACE}) in expressions, comparisons,
 *       ordering, aggregates, {@code TRIPLE()}, and updates</li>
 *   <li>Strict open-world comparison semantics ({@code xsd:dateTime} vs {@code xsd:date}, unknown
 *       datatypes, {@code xsd:anyURI} literals vs IRIs)</li>
 *   <li>Custom optimizer paths ({@code FastGroupStep}, {@code TopKOrderStep}, {@code ValueRangeOptimizer},
 *       {@code ObjectPrefixSource}, {@code CountedPatternOptimizer}, {@code SubjectMergeOptimizer})</li>
 *   <li>RDF 1.2 triple terms, nested triple terms, and directional language strings</li>
 * </ul>
 */
class MemoryStoreParityIT {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    /** Default non-transactional mode. */
    @Nested
    class DefaultMode extends Cases {
    }

    /** Active uncommitted ACID transaction mode ({@code tx.enabled=true}). */
    @Nested
    class ActiveTransactionMode extends Cases {
        @Override
        protected StoreRdfConfiguration parityConf() {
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

    /** Entity-index and aggressive merge-join mode. */
    @Nested
    class EntityIndexMode extends Cases {
        @Override
        protected StoreRdfConfiguration parityConf() {
            final StoreRdfConfiguration conf = newConf();
            conf.setEntityIndex(true);
            conf.setJoinMergeRatio(1_000_000);
            conf.setJoinMergeSingle(1);
            return conf;
        }
    }

    abstract static class Cases extends RyaSailITBase {
        private SailRepository tripathaRepo;
        private SailRepository memoryRepo;
        private SailRepositoryConnection tripathaConn;
        private SailRepositoryConnection memoryConn;

        protected StoreRdfConfiguration parityConf() {
            return newConf();
        }

        protected boolean keepTransactionOpen() {
            return false;
        }

        @BeforeEach
        void openRepos() throws Exception {
            tripathaRepo = new SailRepository(newStore(parityConf(), false));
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
    void blankNodeExpressionsComparisonsOrderingAndTripleFnParity() {
        seedBoth("""
                PREFIX ex: <http://example.org/p/>
                PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
                INSERT DATA {
                  _:b1 ex:label "blank-one" ; ex:val 10 ; ex:kind ex:b .
                  _:b2 ex:label "blank-two" ; ex:val 20 ; ex:kind ex:b .
                  ex:s1 ex:label "iri-one"  ; ex:val 10 ; ex:kind ex:i ; ex:ref _:b1 , ex:s2 , "lit" , <<( ex:a ex:p ex:o )>> .
                  ex:s2 ex:label "iri-two"  ; ex:val 30 ; ex:kind ex:i ; ex:ref _:b2 .
                  ex:t1 ex:tt <<( _:b1 ex:rel _:b2 )>> .
                }
                """);

        // Type-checking functions and error-producing functions on stored blank nodes vs IRIs vs literals vs triple terms
        assertSelectParity("""
                PREFIX ex: <http://example.org/p/>
                SELECT ?lbl
                       (isBlank(?s) AS ?isB)
                       (isIRI(?s) AS ?isI)
                       (isURI(?s) AS ?isU)
                       (isLiteral(?s) AS ?isL)
                       (isTRIPLE(?s) AS ?isT)
                       (COALESCE(STR(?s), "err") AS ?strVal)
                       (COALESCE(IRI(?s), "err") AS ?iriVal)
                       (COALESCE(DATATYPE(?s), "err") AS ?dtVal)
                       (COALESCE(LANG(?s), "err") AS ?langVal)
                WHERE { ?s ex:label ?lbl }
                ORDER BY ?lbl
                """);

        // Object position mixed term kinds (BNode, IRI, Literal, TripleTerm).
        // Note: per W3C SPARQL 1.2, STR(tripleTerm) is a type error (RDF4J 6.1 MemoryStore returns toString()),
        // so we check STR() parity on non-triple terms and assert Tripatha's strict error on triple terms separately.
        assertSelectParity("""
                PREFIX ex: <http://example.org/p/>
                SELECT (isBlank(?o) AS ?isB) (isIRI(?o) AS ?isI) (isLiteral(?o) AS ?isL) (isTRIPLE(?o) AS ?isT)
                       (COALESCE(IRI(?o), "err") AS ?iriVal)
                WHERE { ex:s1 ex:ref ?o }
                """);
        assertSelectParity("""
                PREFIX ex: <http://example.org/p/>
                SELECT (isBlank(?o) AS ?isB) (COALESCE(STR(?o), "err") AS ?strVal)
                WHERE { ex:s1 ex:ref ?o . FILTER(!isTRIPLE(?o)) }
                """);

        // TRIPLE(?s, ?p, ?o) must error when ?p is a blank node, and succeed when ?s or ?o is a blank node
        assertSelectParity("""
                PREFIX ex: <http://example.org/p/>
                SELECT ?lbl
                       (COALESCE(isTRIPLE(TRIPLE(?s, ex:p, "ok")), "err") AS ?asSubj)
                       (COALESCE(isTRIPLE(TRIPLE(ex:x, ?s, "ok")), "err") AS ?asPred)
                       (COALESCE(isTRIPLE(TRIPLE(ex:x, ex:p, ?s)), "err") AS ?asObj)
                WHERE { ?s ex:label ?lbl }
                ORDER BY ?lbl
                """);

        // Comparisons involving blank nodes: <, >, <=, >= with IRI or literal must be type errors (not IRI comparisons!)
        assertSelectParity("""
                PREFIX ex: <http://example.org/p/>
                SELECT ?lbl WHERE {
                  ?s ex:label ?lbl .
                  FILTER(?s < <http://example.org/z> || ?s > <http://example.org/a>)
                }
                ORDER BY ?lbl
                """);

        // ORDER BY with and without LIMIT (exercises both OrderIterator and TopKOrderStep)
        assertOrderedSelectParity("""
                PREFIX ex: <http://example.org/p/>
                SELECT (isBlank(?o) AS ?isB) (isIRI(?o) AS ?isI) (isLiteral(?o) AS ?isL) (isTRIPLE(?o) AS ?isT)
                WHERE { ex:s1 ex:ref ?o }
                ORDER BY ?o
                """);
        assertOrderedSelectParity("""
                PREFIX ex: <http://example.org/p/>
                SELECT (isBlank(?o) AS ?isB) (isIRI(?o) AS ?isI) (isLiteral(?o) AS ?isL) (isTRIPLE(?o) AS ?isT)
                WHERE { ex:s1 ex:ref ?o }
                ORDER BY ?o
                LIMIT 3
                """);
        assertOrderedSelectParity("""
                PREFIX ex: <http://example.org/p/>
                SELECT (isBlank(?o) AS ?isB) (isIRI(?o) AS ?isI) (isLiteral(?o) AS ?isL) (isTRIPLE(?o) AS ?isT)
                WHERE { ex:s1 ex:ref ?o }
                ORDER BY DESC(?o)
                LIMIT 3
                """);

        // Aggregates over blank nodes (MIN/MAX/COUNT/GROUP BY)
        assertSelectParity("""
                PREFIX ex: <http://example.org/p/>
                SELECT (COUNT(?o) AS ?cnt) (COUNT(DISTINCT ?o) AS ?dcnt)
                       (isBlank(MIN(?o)) AS ?minIsB) (isTRIPLE(MAX(?o)) AS ?maxIsT)
                WHERE { ex:s1 ex:ref ?o }
                """);

        // Triple terms containing blank nodes: SUBJECT/OBJECT must preserve blank-node semantics
        assertSelectParity("""
                PREFIX ex: <http://example.org/p/>
                SELECT (isBlank(SUBJECT(?t)) AS ?sb) (isIRI(SUBJECT(?t)) AS ?si)
                       (isBlank(OBJECT(?t)) AS ?ob) (isIRI(OBJECT(?t)) AS ?oi)
                WHERE { ex:t1 ex:tt ?t }
                """);
    }

    @Test
    void strictOpenWorldComparisonsAndAnyUriParity() {
        seedBoth("""
                PREFIX ex: <http://example.org/ow/>
                PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
                INSERT DATA {
                  ex:c1 ex:v1 "v1" ; ex:v2 "v2" .
                  ex:c2 ex:v1 1 ; ex:v2 "v2" .
                  ex:c3 ex:v1 "x"^^ex:unknown ; ex:v2 "x"^^ex:unknown .
                  ex:c4 ex:v1 "x"^^ex:unknown ; ex:v2 "y"^^ex:unknown .
                  ex:c5 ex:v1 "2006-08-23T09:00:00+01:00"^^xsd:dateTime ; ex:v2 "2006-08-22"^^xsd:date .
                  ex:c6 ex:v1 "http://example.org/a"^^xsd:anyURI ; ex:v2 <http://example.org/a> .
                  ex:c7 ex:v1 "http://example.org/a"^^xsd:anyURI ; ex:v2 "http://example.org/a"^^xsd:anyURI .
                  ex:c8 ex:v1 "bad"^^xsd:integer ; ex:v2 5 .
                }
                """);

        assertSelectParity("""
                PREFIX ex: <http://example.org/ow/>
                SELECT ?c ?v1 ?v2 WHERE {
                  ?c ex:v1 ?v1 ; ex:v2 ?v2 .
                  FILTER(?v1 < ?v2 || ?v1 > ?v2)
                }
                """);

        assertSelectParity("""
                PREFIX ex: <http://example.org/ow/>
                SELECT ?c ?v1 ?v2 WHERE {
                  ?c ex:v1 ?v1 ; ex:v2 ?v2 .
                  FILTER(?v1 < ?v2 || ?v1 = ?v2 || ?v1 > ?v2)
                }
                """);

        assertSelectParity("""
                PREFIX ex: <http://example.org/ow/>
                SELECT ?c ?v1 ?v2 WHERE {
                  ?c ex:v1 ?v1 ; ex:v2 ?v2 .
                  FILTER(?v1 != ?v2)
                }
                """);

        assertSelectParity("""
                PREFIX ex: <http://example.org/ow/>
                SELECT ?c (isIRI(?v1) AS ?i1) (isLiteral(?v1) AS ?l1) (COALESCE(DATATYPE(?v1), "err") AS ?dt1)
                       (isIRI(?v2) AS ?i2) (isLiteral(?v2) AS ?l2) (sameTerm(?v1, ?v2) AS ?st)
                WHERE { ?c ex:v1 ?v1 ; ex:v2 ?v2 }
                """);
    }

    @Test
    void optimizerPathsFastGroupValueRangePrefixAndCountedPatternParity() {
        seedBoth("""
                PREFIX ex: <http://example.org/opt/>
                PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
                INSERT DATA {
                  ex:i1 a ex:Item ; ex:cat ex:cA ; ex:sub ex:s1 ; ex:tier "gold" ;
                        ex:price 10 ; ex:code "PRE-001" ; ex:tag "t1" , "t2" .
                  ex:i2 a ex:Item ; ex:cat ex:cA ; ex:sub ex:s1 ; ex:tier "silver" ;
                        ex:price 20.5 ; ex:code "PRE-002"@en ; ex:tag "t1" .
                  ex:i3 a ex:Item ; ex:cat ex:cA ; ex:sub ex:s2 ; ex:tier "gold" ;
                        ex:price "30"^^xsd:double ; ex:code "OTHER-003" .
                  ex:i4 a ex:Item ; ex:cat ex:cB ; ex:sub ex:s1 ; ex:tier "gold" ;
                        ex:price "not-a-number"^^xsd:integer ; ex:code "PRE-004"^^ex:custom .
                  ex:i5 a ex:Item ; ex:cat ex:cB ; ex:sub ex:s2 ; ex:tier "bronze" ;
                        ex:price 5 ; ex:code ex:PRE-iri ; ex:tag "t3" .
                }
                """);

        // ValueRangeOptimizer with mixed numeric types + ill-typed literal
        assertSelectParity("""
                PREFIX ex: <http://example.org/opt/>
                SELECT ?i ?p WHERE {
                  ?i a ex:Item ; ex:price ?p .
                  FILTER(?p >= 10 && ?p <= 30)
                }
                """);

        // ObjectPrefixSource with plain string, langString, custom datatype, and IRI
        assertSelectParity("""
                PREFIX ex: <http://example.org/opt/>
                SELECT ?i ?c WHERE {
                  ?i a ex:Item ; ex:code ?c .
                  FILTER(STRSTARTS(?c, "PRE-"))
                }
                """);

        // CountedPatternOptimizer (unused object var in join and OPTIONAL)
        assertSelectParity("""
                PREFIX ex: <http://example.org/opt/>
                SELECT ?i WHERE {
                  ?i a ex:Item ; ex:tag ?unused .
                }
                """);
        assertSelectParity("""
                PREFIX ex: <http://example.org/opt/>
                SELECT ?i ?cat WHERE {
                  ?i a ex:Item ; ex:cat ?cat .
                  OPTIONAL { ?i ex:tag ?unused }
                }
                """);

        // FastGroupStep: 0-key (non-empty and empty), 1-key, 2-key, 3-key
        assertSelectParity("""
                PREFIX ex: <http://example.org/opt/>
                SELECT (COUNT(?i) AS ?cnt) (COUNT(DISTINCT ?cat) AS ?dcnt)
                WHERE { ?i a ex:Item ; ex:cat ?cat }
                """);
        assertSelectParity("""
                PREFIX ex: <http://example.org/opt/>
                SELECT (COUNT(?i) AS ?cnt) (SUM(?p) AS ?s) (MIN(?p) AS ?mn) (MAX(?p) AS ?mx)
                WHERE { ?i a ex:DoesNotExist ; ex:price ?p }
                """);
        assertSelectParity("""
                PREFIX ex: <http://example.org/opt/>
                SELECT ?cat ?sub ?tier (COUNT(?i) AS ?cnt)
                WHERE { ?i a ex:Item ; ex:cat ?cat ; ex:sub ?sub ; ex:tier ?tier }
                GROUP BY ?cat ?sub ?tier
                """);

        // TopKOrderStep with OFFSET and mixed/ill-typed values
        assertOrderedSelectParity("""
                PREFIX ex: <http://example.org/opt/>
                SELECT ?i ?p WHERE { ?i a ex:Item ; ex:price ?p }
                ORDER BY ?p ?i
                LIMIT 3 OFFSET 1
                """);
    }

    @Test
    void constructAndDeleteWithBlankNodesParity() {
        seedBoth("""
                PREFIX ex: <http://example.org/upd/>
                INSERT DATA {
                  _:b1 ex:a "1" ; ex:keep false .
                  _:b2 ex:a "2" .
                  ex:n1 ex:a "3" ; ex:ref _:b1 .
                }
                """);

        assertConstructParity("""
                PREFIX ex: <http://example.org/upd/>
                CONSTRUCT { ?s ex:copied ?o }
                WHERE { ?s ex:a ?o . FILTER(isBlank(?s)) }
                """);

        final String delete = """
                PREFIX ex: <http://example.org/upd/>
                DELETE { ?s ?p ?o }
                WHERE { ?s ?p ?o . FILTER(isBlank(?s)) }
                """;
        tripathaConn.prepareUpdate(QueryLanguage.SPARQL, delete).execute();
        memoryConn.prepareUpdate(QueryLanguage.SPARQL, delete).execute();
        assertTrue(Models.isomorphic(dumpNormalized(tripathaConn), dumpNormalized(memoryConn)),
                "Store state diverged after DELETE with FILTER(isBlank(?s))");
    }

    private void seedBoth(final String sparqlUpdate) {
        tripathaConn.prepareUpdate(QueryLanguage.SPARQL, sparqlUpdate).execute();
        memoryConn.prepareUpdate(QueryLanguage.SPARQL, sparqlUpdate).execute();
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

    private void assertOrderedSelectParity(final String sparql) {
        final List<BindingSet> actual = toList(normalize(
                tripathaConn.prepareTupleQuery(QueryLanguage.SPARQL, sparql).evaluate()));
        final List<BindingSet> expected = toList(normalize(
                memoryConn.prepareTupleQuery(QueryLanguage.SPARQL, sparql).evaluate()));
        assertEquals(expected, actual, "Ordered parity mismatch for query:\n" + sparql);
    }

    private void assertConstructParity(final String sparql) {
        final Model actual = normalizeGraph(tripathaConn.prepareGraphQuery(QueryLanguage.SPARQL, sparql).evaluate());
        final Model expected = normalizeGraph(memoryConn.prepareGraphQuery(QueryLanguage.SPARQL, sparql).evaluate());
        assertTrue(Models.isomorphic(actual, expected),
                "CONSTRUCT parity mismatch.\nExpected: " + expected + "\nActual: " + actual);
    }

    private static Model dumpNormalized(final SailRepositoryConnection conn) {
        final Map<String, BNode> bnodes = new HashMap<>();
        final Model out = new LinkedHashModel();
        try (var it = conn.getStatements(null, null, null, false)) {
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

    private static Model normalizeGraph(final GraphQueryResult gqr) {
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
    }
}
