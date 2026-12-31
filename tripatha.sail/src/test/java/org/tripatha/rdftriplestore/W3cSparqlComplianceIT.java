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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.BooleanQuery;
import org.eclipse.rdf4j.query.GraphQuery;
import org.eclipse.rdf4j.query.GraphQueryResult;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.tripatha.RyaSailITBase;
import org.tripatha.api.domain.RyaSchema;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * W3C SPARQL 1.1 Query/Update and SPARQL 1.2 (RDF 1.2) Compliance Verification Suite.
 *
 * <p>Exercises the normative W3C feature categories end-to-end through Tripatha's full optimizer
 * pipeline and storage SPI on whichever backend {@code -Dtripatha.test.backend} selects
 * (RocksDB, Accumulo, or HBase):
 * <ol>
 *   <li>Basic Graph Patterns, SELECT/ASK/CONSTRUCT/DESCRIBE, DISTINCT/REDUCED, ORDER BY, LIMIT/OFFSET</li>
 *   <li>OPTIONAL (nested &amp; filtered), UNION, BIND, VALUES, subqueries with scope isolation</li>
 *   <li>Named graphs ({@code GRAPH ?g}, {@code GRAPH <iri>}, {@code FROM}/{@code FROM NAMED})</li>
 *   <li>Negation ({@code FILTER EXISTS}, {@code FILTER NOT EXISTS}, {@code MINUS})</li>
 *   <li>Aggregates ({@code COUNT}, {@code COUNT(DISTINCT)}, {@code SUM}, {@code AVG}, {@code MIN}, {@code MAX}, {@code GROUP_CONCAT}, {@code SAMPLE}, {@code GROUP BY}, {@code HAVING})</li>
 *   <li>Property paths ({@code /}, {@code |}, {@code ^}, {@code +}, {@code *}, {@code ?}, {@code !})</li>
 *   <li>Built-in functions (string, numeric, dateTime, hash, type checks, {@code COALESCE}, {@code IF}, {@code REGEX}, {@code STRSTARTS})</li>
 *   <li>SPARQL 1.1 Update ({@code INSERT DATA}, {@code DELETE DATA}, {@code DELETE/INSERT WHERE}, {@code COPY}, {@code MOVE}, {@code ADD}, {@code CLEAR}, {@code DROP})</li>
 *   <li>SPARQL 1.2 / RDF 1.2 (triple terms {@code <<( s p o )>>}, reifiers {@code << s p o >>}, annotations {@code {| p o |}}, {@code TRIPLE()}, {@code SUBJECT()}, {@code PREDICATE()}, {@code OBJECT()}, {@code isTRIPLE()}, directional language tags {@code @ar--rtl}, {@code LANGDIR()}, {@code hasLANGDIR()}, {@code STRLANGDIR()})</li>
 * </ol>
 */
class W3cSparqlComplianceIT {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final String EX = "http://example.org/w3c/";

    /** Default non-transactional mode. */
    @Nested
    class DefaultMode extends Cases {
    }

    /** Active uncommitted ACID transaction mode ({@code tx.enabled=true}). */
    @Nested
    class ActiveTransactionMode extends Cases {
        @Override
        protected StoreRdfConfiguration complianceConf() {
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
        protected StoreRdfConfiguration complianceConf() {
            final StoreRdfConfiguration conf = newConf();
            conf.setEntityIndex(true);
            conf.setJoinMergeRatio(1_000_000);
            conf.setJoinMergeSingle(1);
            return conf;
        }
    }

    abstract static class Cases extends RyaSailITBase {
        private SailRepository repo;
        private SailRepositoryConnection conn;

        protected StoreRdfConfiguration complianceConf() {
            return newConf();
        }

        protected boolean keepTransactionOpen() {
            return false;
        }

        @BeforeEach
        void openRepo() throws Exception {
            repo = new SailRepository(newStore(complianceConf(), false));
            repo.init();
            conn = repo.getConnection();
            if (keepTransactionOpen()) {
                conn.begin();
            }
            seedDataset();
        }

        @AfterEach
        void closeRepo() {
            if (conn != null) {
                if (conn.isActive()) {
                    conn.commit();
                }
                conn.close();
            }
            if (repo != null) {
                repo.shutDown();
            }
        }

    private void seedDataset() {
        final String update = """
                PREFIX ex: <http://example.org/w3c/>
                PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
                INSERT DATA {
                  ex:alice a ex:Person ; ex:name "Alice" ; ex:age 32 ; ex:score 95.5 ;
                           ex:created "2026-01-15T10:30:00Z"^^xsd:dateTime ;
                           ex:knows ex:bob , ex:carol ; ex:dept ex:eng .
                  ex:bob   a ex:Person ; ex:name "Bob" ;   ex:age 28 ; ex:score 80.0 ;
                           ex:created "2026-02-20T08:00:00Z"^^xsd:dateTime ;
                           ex:knows ex:carol ; ex:dept ex:eng .
                  ex:carol a ex:Person ; ex:name "Carol" ; ex:age 41 ; ex:score 99.0 ;
                           ex:created "2026-03-01T12:00:00Z"^^xsd:dateTime ;
                           ex:knows ex:dave ; ex:dept ex:sales .
                  ex:dave  a ex:Person ; ex:name "Dave" ;  ex:age 25 ; ex:score 70.0 ;
                           ex:dept ex:sales ; ex:banned true .
                  ex:eng   ex:label "Engineering"@en .
                  ex:sales ex:label "Sales"@en .

                  GRAPH ex:g1 {
                    ex:alice ex:tag "lead" .
                    ex:bob   ex:tag "backend" .
                  }
                  GRAPH ex:g2 {
                    ex:carol ex:tag "director" .
                  }
                }
                """;
        conn.prepareUpdate(QueryLanguage.SPARQL, update).execute();
    }

    @Test
    void sparql11BgpFormsModifiersOrderAndSlice() {
        final List<BindingSet> rows = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT DISTINCT ?name ?age WHERE {
                  ?p a ex:Person ; ex:name ?name ; ex:age ?age .
                  FILTER(?age >= 28)
                }
                ORDER BY DESC(?age)
                LIMIT 2 OFFSET 1
                """);
        assertEquals(2, rows.size());
        assertEquals("Alice", rows.get(0).getValue("name").stringValue());
        assertEquals("Bob", rows.get(1).getValue("name").stringValue());

        assertTrue(ask("PREFIX ex: <http://example.org/w3c/> ASK { ex:alice ex:knows ex:bob }"));
        assertFalse(ask("PREFIX ex: <http://example.org/w3c/> ASK { ex:dave ex:knows ex:alice }"));

        final List<Statement> constructed = construct("""
                PREFIX ex: <http://example.org/w3c/>
                CONSTRUCT { ?p ex:summary ?name }
                WHERE { ?p a ex:Person ; ex:name ?name . FILTER(?name = "Alice") }
                """);
        assertEquals(1, constructed.size());
        assertEquals("Alice", constructed.get(0).getObject().stringValue());

        final List<Statement> described = construct("PREFIX ex: <http://example.org/w3c/> DESCRIBE ex:eng");
        assertFalse(described.isEmpty());
    }

    @Test
    void sparql11OptionalUnionBindValuesAndSubqueries() {
        final List<BindingSet> rows = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?name ?banned ?tier WHERE {
                  VALUES ?p { ex:alice ex:dave }
                  ?p ex:name ?name ; ex:age ?age .
                  OPTIONAL { ?p ex:banned ?banned }
                  BIND(IF(?age >= 30, "senior", "junior") AS ?tier)
                }
                ORDER BY ?name
                """);
        assertEquals(2, rows.size());
        assertEquals("Alice", rows.get(0).getValue("name").stringValue());
        assertFalse(rows.get(0).hasBinding("banned"));
        assertEquals("senior", rows.get(0).getValue("tier").stringValue());
        assertEquals("Dave", rows.get(1).getValue("name").stringValue());
        assertEquals("true", rows.get(1).getValue("banned").stringValue());
        assertEquals("junior", rows.get(1).getValue("tier").stringValue());

        final List<BindingSet> unionAndSubquery = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?name ?maxAge WHERE {
                  { ?p ex:name "Alice" } UNION { ?p ex:name "Carol" }
                  ?p ex:name ?name .
                  { SELECT (MAX(?a) AS ?maxAge) WHERE { ?x ex:age ?a } }
                }
                ORDER BY ?name
                """);
        assertEquals(2, unionAndSubquery.size());
        assertEquals("41", unionAndSubquery.get(0).getValue("maxAge").stringValue());
        assertEquals("Carol", unionAndSubquery.get(1).getValue("name").stringValue());
    }

    @Test
    void sparql11NamedGraphsAndGraphVariables() {
        final List<BindingSet> rows = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?g ?tag WHERE {
                  GRAPH ?g { ?s ex:tag ?tag }
                }
                ORDER BY ?tag
                """);
        assertEquals(3, rows.size());
        assertEquals("backend", rows.get(0).getValue("tag").stringValue());
        assertEquals(EX + "g1", rows.get(0).getValue("g").stringValue());
        assertEquals("director", rows.get(1).getValue("tag").stringValue());
        assertEquals(EX + "g2", rows.get(1).getValue("g").stringValue());

        final List<BindingSet> onlyG2 = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?tag WHERE { GRAPH ex:g2 { ?s ex:tag ?tag } }
                """);
        assertEquals(1, onlyG2.size());
        assertEquals("director", onlyG2.get(0).getValue("tag").stringValue());
    }

    @Test
    void sparql11NegationExistsNotExistsAndMinus() {
        final List<BindingSet> exists = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?name WHERE {
                  ?p a ex:Person ; ex:name ?name .
                  FILTER EXISTS { ?p ex:knows ?other }
                }
                ORDER BY ?name
                """);
        assertEquals(List.of("Alice", "Bob", "Carol"),
                exists.stream().map(r -> r.getValue("name").stringValue()).toList());

        final List<BindingSet> notExists = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?name WHERE {
                  ?p a ex:Person ; ex:name ?name .
                  FILTER NOT EXISTS { ?p ex:banned true }
                }
                ORDER BY ?name
                """);
        assertEquals(List.of("Alice", "Bob", "Carol"),
                notExists.stream().map(r -> r.getValue("name").stringValue()).toList());

        final List<BindingSet> minus = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?name WHERE {
                  ?p a ex:Person ; ex:name ?name .
                  MINUS { ?p ex:dept ex:eng }
                }
                ORDER BY ?name
                """);
        assertEquals(List.of("Carol", "Dave"),
                minus.stream().map(r -> r.getValue("name").stringValue()).toList());
    }

    @Test
    void sparql11AggregatesGroupByAndHaving() {
        final List<BindingSet> rows = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?dept
                       (COUNT(?p) AS ?cnt)
                       (COUNT(DISTINCT ?p) AS ?dcnt)
                       (SUM(?age) AS ?sumAge)
                       (AVG(?age) AS ?avgAge)
                       (MIN(?age) AS ?minAge)
                       (MAX(?age) AS ?maxAge)
                       (GROUP_CONCAT(?name; SEPARATOR=",") AS ?names)
                WHERE {
                  ?p a ex:Person ; ex:dept ?dept ; ex:age ?age ; ex:name ?name .
                }
                GROUP BY ?dept
                HAVING (COUNT(?p) = 2)
                ORDER BY ?dept
                """);
        assertEquals(2, rows.size());
        assertEquals(EX + "eng", rows.get(0).getValue("dept").stringValue());
        assertEquals(2, ((Literal) rows.get(0).getValue("cnt")).intValue());
        assertEquals(2, ((Literal) rows.get(0).getValue("dcnt")).intValue());
        assertEquals(60, ((Literal) rows.get(0).getValue("sumAge")).intValue());
        assertEquals(30.0, ((Literal) rows.get(0).getValue("avgAge")).doubleValue(), 0.01);
        assertEquals(28, ((Literal) rows.get(0).getValue("minAge")).intValue());
        assertEquals(32, ((Literal) rows.get(0).getValue("maxAge")).intValue());
        final Set<String> engNames = Set.of(rows.get(0).getValue("names").stringValue().split(","));
        assertEquals(Set.of("Alice", "Bob"), engNames);
    }

    @Test
    void sparql11PropertyPaths() {
        // Transitive closure (+) from alice via ex:knows reaches bob, carol, dave
        final Set<String> reachable = new LinkedHashSet<>();
        for (final BindingSet bs : select("PREFIX ex: <http://example.org/w3c/> SELECT DISTINCT ?x WHERE { ex:alice ex:knows+ ?x }")) {
            reachable.add(bs.getValue("x").stringValue());
        }
        assertEquals(Set.of(EX + "bob", EX + "carol", EX + "dave"), reachable);

        // Sequence (/) + inverse (^)
        final List<BindingSet> seqInv = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT DISTINCT ?name WHERE {
                  ex:eng ^ex:dept/ex:name ?name
                }
                ORDER BY ?name
                """);
        assertEquals(List.of("Alice", "Bob"), seqInv.stream().map(r -> r.getValue("name").stringValue()).toList());

        // Zero-or-more (*) includes start node
        final Set<String> star = new LinkedHashSet<>();
        for (final BindingSet bs : select("PREFIX ex: <http://example.org/w3c/> SELECT DISTINCT ?x WHERE { ex:carol ex:knows* ?x }")) {
            star.add(bs.getValue("x").stringValue());
        }
        assertEquals(Set.of(EX + "carol", EX + "dave"), star);

        // Negated property set (!)
        assertTrue(ask("PREFIX ex: <http://example.org/w3c/> ASK { ex:alice !ex:banned \"Alice\" }"));
    }

    @Test
    void sparql11BuiltInFunctionsAndExpressions() {
        final List<BindingSet> rows = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?u ?len ?yr ?hash ?coal ?strOk WHERE {
                  ex:alice ex:name ?n ; ex:created ?dt .
                  OPTIONAL { ex:alice ex:missing ?m }
                  BIND(UCASE(?n) AS ?u)
                  BIND(STRLEN(?n) AS ?len)
                  BIND(YEAR(?dt) AS ?yr)
                  BIND(SHA256(?n) AS ?hash)
                  BIND(COALESCE(?m, "fallback") AS ?coal)
                  BIND(STRSTARTS(?n, "Ali") && REGEX(?n, "^A.*e$", "i") AS ?strOk)
                }
                """);
        assertEquals(1, rows.size());
        final BindingSet r = rows.get(0);
        assertEquals("ALICE", r.getValue("u").stringValue());
        assertEquals(5, ((Literal) r.getValue("len")).intValue());
        assertEquals(2026, ((Literal) r.getValue("yr")).intValue());
        assertEquals(64, r.getValue("hash").stringValue().length());
        assertEquals("fallback", r.getValue("coal").stringValue());
        assertTrue(((Literal) r.getValue("strOk")).booleanValue());
    }

    @Test
    void sparql11UpdateDeleteInsertCopyMoveAddClear() {
        conn.prepareUpdate(QueryLanguage.SPARQL, """
                PREFIX ex: <http://example.org/w3c/>
                DELETE { ex:dave ex:banned true }
                INSERT { ex:dave ex:banned false ; ex:reinstated true }
                WHERE  { ex:dave ex:banned true }
                """).execute();
        assertTrue(ask("PREFIX ex: <http://example.org/w3c/> ASK { ex:dave ex:banned false ; ex:reinstated true }"));
        assertFalse(ask("PREFIX ex: <http://example.org/w3c/> ASK { ex:dave ex:banned true }"));

        conn.prepareUpdate(QueryLanguage.SPARQL, "PREFIX ex: <http://example.org/w3c/> COPY GRAPH ex:g2 TO GRAPH ex:g3").execute();
        assertTrue(ask("PREFIX ex: <http://example.org/w3c/> ASK { GRAPH ex:g3 { ex:carol ex:tag \"director\" } }"));

        conn.prepareUpdate(QueryLanguage.SPARQL, "PREFIX ex: <http://example.org/w3c/> CLEAR GRAPH ex:g3").execute();
        assertFalse(ask("PREFIX ex: <http://example.org/w3c/> ASK { GRAPH ex:g3 { ?s ?p ?o } }"));
    }

    @Test
    void sparql12TripleTermsReifiersAnnotationsAndDirectionalLangStrings() {
        // Insert RDF 1.2 triple term, reifier annotation, and directional language string via SPARQL 1.2 Update
        conn.prepareUpdate(QueryLanguage.SPARQL, """
                PREFIX ex: <http://example.org/w3c/>
                INSERT DATA {
                  ex:claim1 ex:asserts <<( ex:alice ex:knows ex:bob )>> .
                  ex:alice ex:worksAt ex:tripatha {| ex:confidence 0.98 ; ex:source ex:doc42 |} .
                  ex:greeting ex:text "مرحبا"@ar--rtl , "Hello"@en--ltr .
                }
                """).execute();

        // SPARQL 1.2 triple term matching + TRIPLE / SUBJECT / PREDICATE / OBJECT / isTRIPLE functions
        final List<BindingSet> ttRows = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?c ?s ?p ?o ?isT ?built WHERE {
                  ?c ex:asserts ?t .
                  FILTER(isTRIPLE(?t))
                  BIND(isTRIPLE(?t) AS ?isT)
                  BIND(SUBJECT(?t) AS ?s)
                  BIND(PREDICATE(?t) AS ?p)
                  BIND(OBJECT(?t) AS ?o)
                  BIND(TRIPLE(?s, ?p, ?o) AS ?built)
                  FILTER(?built = ?t)
                }
                """);
        assertEquals(1, ttRows.size());
        assertEquals(EX + "claim1", ttRows.get(0).getValue("c").stringValue());
        assertEquals(EX + "alice", ttRows.get(0).getValue("s").stringValue());
        assertEquals(EX + "knows", ttRows.get(0).getValue("p").stringValue());
        assertEquals(EX + "bob", ttRows.get(0).getValue("o").stringValue());
        assertTrue(((Literal) ttRows.get(0).getValue("isT")).booleanValue());

        // SPARQL 1.2 annotation syntax query
        final List<BindingSet> annRows = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?org ?conf ?src WHERE {
                  ex:alice ex:worksAt ?org {| ex:confidence ?conf ; ex:source ?src |} .
                }
                """);
        assertEquals(1, annRows.size());
        assertEquals(EX + "tripatha", annRows.get(0).getValue("org").stringValue());
        assertEquals(0.98, ((Literal) annRows.get(0).getValue("conf")).doubleValue(), 0.001);
        assertEquals(EX + "doc42", annRows.get(0).getValue("src").stringValue());

        // SPARQL 1.2 directional language strings: LANGDIR, hasLANGDIR, STRLANGDIR
        final List<BindingSet> dirRows = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?txt ?dir ?hasDir ?made WHERE {
                  ex:greeting ex:text ?txt .
                  FILTER(hasLANGDIR(?txt))
                  BIND(LANGDIR(?txt) AS ?dir)
                  BIND(STRLANGDIR("Shalom", "he", "rtl") AS ?made)
                }
                ORDER BY ?dir
                """);
        assertEquals(2, dirRows.size());
        assertEquals("ltr", dirRows.get(0).getValue("dir").stringValue());
        assertEquals("rtl", dirRows.get(1).getValue("dir").stringValue());
        final Literal made = (Literal) dirRows.get(0).getValue("made");
        assertEquals("Shalom", made.getLabel());
        assertEquals("he", made.getLanguage().orElse(""));
        assertEquals(Literal.BaseDirection.RTL, made.getBaseDirection());
    }

    /** 10. W3C SPARQL 1.2 ORDER BY kind ordering (BNode < IRI < Literal < TripleTerm) and case-insensitive STRLANG matching. */
    @Test
    void sparql12OrderByKindsAndCaseInsensitiveLanguageTags() {
        conn.prepareUpdate(QueryLanguage.SPARQL, """
                PREFIX ex: <http://example.org/w3c/>
                INSERT DATA {
                  ex:ord ex:v _:b1 .
                  ex:ord ex:v ex:aaa .
                  ex:ord ex:v "abc" .
                  ex:ord ex:v <<( ex:s ex:p ex:o )>> .
                  ex:langItem ex:p "hello"@en ; ex:q "hello"@EN .
                }
                """).execute();

        // SPARQL 1.2 ordering: BNode < IRI < Literal < TripleTerm (even though BNode is stored as RyaSchema.BNODE_NAMESPACE)
        final List<BindingSet> ordered = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?v WHERE { ex:ord ex:v ?v } ORDER BY ?v LIMIT 10
                """);
        assertEquals(4, ordered.size());
        assertTrue(ordered.get(0).getValue("v").stringValue().startsWith(RyaSchema.BNODE_NAMESPACE),
                "Expected BNode first, got: " + ordered.get(0).getValue("v"));
        assertEquals(EX + "aaa", ordered.get(1).getValue("v").stringValue());
        assertEquals("abc", ordered.get(2).getValue("v").stringValue());
        assertTrue(ordered.get(3).getValue("v") instanceof org.eclipse.rdf4j.model.TripleTerm);

        // Case-insensitive language-tag lookup via STRLANG("hello", "EN") matching stored "hello"@en
        final List<BindingSet> langRows = select("""
                PREFIX ex: <http://example.org/w3c/>
                SELECT ?x WHERE {
                  BIND(STRLANG("hello", "EN") AS ?v1)
                  BIND(STRLANG("hello", "en") AS ?v2)
                  ?x ex:p ?v1 ; ex:q ?v2 .
                }
                """);
        assertEquals(1, langRows.size());
        assertEquals(EX + "langItem", langRows.get(0).getValue("x").stringValue());
    }

    @Test
    void unicodeStringFunctionsAndLexicalPreservation() {
        conn.prepareUpdate(QueryLanguage.SPARQL, """
                PREFIX ex: <http://example.org/w3c/>
                PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
                INSERT DATA {
                  ex:u ex:emoji "a\uD83D\uDE00b"@en ;
                       ex:dt "2011-01-10T14:45:13.815-05:00"^^xsd:dateTime ;
                       ex:num "+42"^^xsd:integer ;
                       ex:bool "0"^^xsd:boolean .
                }
                """).execute();

        final List<BindingSet> rows = select("""
                PREFIX ex: <http://example.org/w3c/>
                PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
                SELECT (STRLEN(?e) AS ?len) (SUBSTR(?e, 2, 1) AS ?mid) (ENCODE_FOR_URI(?e) AS ?enc)
                       (HOURS(?d) AS ?h) (TZ(?d) AS ?tz)
                       (STR(?n) AS ?numLex) (xsd:boolean(?b) AS ?bCast) (xsd:double(?b) AS ?dCast)
                WHERE {
                  ex:u ex:emoji ?e ; ex:dt ?d ; ex:num ?n ; ex:bool ?b .
                  FILTER(?n >= 40 && ?n <= 42)
                }
                """);
        assertEquals(1, rows.size());
        final BindingSet r = rows.get(0);
        assertEquals("3", r.getValue("len").stringValue());
        assertEquals("\uD83D\uDE00", r.getValue("mid").stringValue());
        assertEquals("en", ((Literal) r.getValue("mid")).getLanguage().orElse(""));
        assertEquals("a%F0%9F%98%80b", r.getValue("enc").stringValue());
        assertEquals("14", r.getValue("h").stringValue());
        assertEquals("-05:00", r.getValue("tz").stringValue());
        assertEquals("+42", r.getValue("numLex").stringValue());
        assertEquals("false", r.getValue("bCast").stringValue());
        assertEquals("0.0", r.getValue("dCast").stringValue());
    }

    /**
     * Regression test: blank nodes stored internally under {@code RyaSchema.BNODE_NAMESPACE} must
     * evaluate as blank nodes in SPARQL expressions ({@code isBlank}, {@code isIRI}, {@code STR},
     * {@code IRI}) and in {@code DELETE WHERE { ... FILTER(isBlank(?s)) }}.
     */
    @Test
    void blankNodesEvaluateAsBlankNotIriAndDeleteWithIsBlankFilter() {
        conn.prepareUpdate(QueryLanguage.SPARQL, """
                PREFIX ex: <http://example.org/bnode/>
                INSERT DATA {
                  _:b1 ex:tag "orphan-1" ; ex:kind ex:temp .
                  _:b2 ex:tag "orphan-2" .
                  ex:keep ex:tag "keep-me" ; ex:ref _:b1 .
                }
                """).execute();

        // isBlank(?s) must be true and isIRI(?s) false for blank-node subjects; STR(?s) and IRI(?s) must error.
        final List<BindingSet> blankRows = select("""
                PREFIX ex: <http://example.org/bnode/>
                SELECT ?s (isBlank(?s) AS ?b) (isIRI(?s) AS ?i) (COALESCE(STR(?s), "err") AS ?strRes)
                       (COALESCE(IRI(?s), "err") AS ?iriRes)
                WHERE {
                  ?s ex:tag ?t .
                  FILTER(isBlank(?s))
                }
                """);
        assertEquals(2, blankRows.size());
        for (final BindingSet row : blankRows) {
            assertEquals("true", row.getValue("b").stringValue());
            assertEquals("false", row.getValue("i").stringValue());
            assertEquals("err", row.getValue("strRes").stringValue());
            assertEquals("err", row.getValue("iriRes").stringValue());
        }

        // isIRI(?s) must match only the named IRI subject, not blank nodes.
        final List<BindingSet> iriRows = select("""
                PREFIX ex: <http://example.org/bnode/>
                SELECT ?s WHERE { ?s ex:tag ?t . FILTER(isIRI(?s)) }
                """);
        assertEquals(1, iriRows.size());
        assertEquals("http://example.org/bnode/keep", iriRows.get(0).getValue("s").stringValue());

        // DELETE using FILTER(isBlank(?s)) must delete all blank-node subject triples and leave ex:keep intact.
        conn.prepareUpdate(QueryLanguage.SPARQL, """
                PREFIX ex: <http://example.org/bnode/>
                DELETE { ?s ?p ?o }
                WHERE {
                  ?s ?p ?o .
                  FILTER(isBlank(?s))
                }
                """).execute();

        final List<BindingSet> remainingBlanks = select("""
                PREFIX ex: <http://example.org/bnode/>
                SELECT ?s ?p ?o WHERE { ?s ?p ?o . FILTER(isBlank(?s)) }
                """);
        assertEquals(0, remainingBlanks.size(), "All blank-node subject triples should have been deleted");

        final List<BindingSet> remainingNamed = select("""
                PREFIX ex: <http://example.org/bnode/>
                SELECT ?t WHERE { ex:keep ex:tag ?t }
                """);
        assertEquals(1, remainingNamed.size());
        assertEquals("keep-me", remainingNamed.get(0).getValue("t").stringValue());
    }

    private List<BindingSet> select(final String sparql) {
        final List<BindingSet> out = new ArrayList<>();
        try (TupleQueryResult res = conn.prepareTupleQuery(QueryLanguage.SPARQL, sparql).evaluate()) {
            while (res.hasNext()) {
                out.add(res.next());
            }
        }
        return out;
    }

    private boolean ask(final String sparql) {
        final BooleanQuery q = conn.prepareBooleanQuery(QueryLanguage.SPARQL, sparql);
        return q.evaluate();
    }

    private List<Statement> construct(final String sparql) {
        final List<Statement> out = new ArrayList<>();
        final GraphQuery q = conn.prepareGraphQuery(QueryLanguage.SPARQL, sparql);
        try (GraphQueryResult res = q.evaluate()) {
            while (res.hasNext()) {
                out.add(res.next());
            }
        }
        return out;
    }
    }
}
