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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.TripleTerm;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.tripatha.RyaSailITBase;

/**
 * Verifies that {@code xsd:anyURI} typed literals are preserved as RDF literals and kept distinct
 * from IRIs across storage, SPARQL querying, joins, deletes, and RDF 1.2 triple terms.
 */
public class AnyUriLiteralIT extends RyaSailITBase {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private SailRepository repo;

    @AfterEach
    public void shutDown() {
        if (repo != null) {
            repo.shutDown();
        }
    }

    @Test
    public void anyUriLiteralRoundTripsAndCoexistsWithIri() {
        repo = new SailRepository(newStore(newConf(), false));
        repo.init();

        final IRI subj = VF.createIRI("urn:s:doc");
        final IRI pred = VF.createIRI("urn:p:homepage");
        final IRI urlIri = VF.createIRI("https://example.org/page");
        final Literal urlLit = VF.createLiteral("https://example.org/page", XSD.ANYURI);
        final Literal relLit = VF.createLiteral("relative/path?a=1", XSD.ANYURI);
        final Literal emptyLit = VF.createLiteral("", XSD.ANYURI);

        try (RepositoryConnection conn = repo.getConnection()) {
            conn.add(subj, pred, urlIri);
            conn.add(subj, pred, urlLit);
            conn.add(subj, pred, relLit);
            conn.add(subj, pred, emptyLit);

            // Both the IRI and the xsd:anyURI literal must coexist on the same (s, p).
            final List<Value> objects = new ArrayList<>();
            for (final Statement st : conn.getStatements(subj, pred, null)) {
                objects.add(st.getObject());
            }
            assertEquals(4, objects.size());
            assertEquals(Set.of(urlIri, urlLit, relLit, emptyLit), Set.copyOf(objects));

            // Point lookup for the IRI must return only the IRI; for the literal, only the literal.
            final List<Statement> iriMatches = conn.getStatements(subj, pred, urlIri).stream().toList();
            assertEquals(1, iriMatches.size());
            assertInstanceOf(IRI.class, iriMatches.get(0).getObject());
            assertEquals(urlIri, iriMatches.get(0).getObject());

            final List<Statement> litMatches = conn.getStatements(subj, pred, urlLit).stream().toList();
            assertEquals(1, litMatches.size());
            final Literal got = assertInstanceOf(Literal.class, litMatches.get(0).getObject());
            assertEquals(XSD.ANYURI, got.getDatatype());
            assertEquals("https://example.org/page", got.stringValue());

            // SPARQL isIRI / isLiteral / datatype must distinguish them.
            assertEquals(List.of(urlIri), queryObjects(conn,
                    "SELECT ?o WHERE { <urn:s:doc> <urn:p:homepage> ?o . FILTER(isIRI(?o)) }"));
            assertEquals(Set.of(urlLit, relLit, emptyLit), Set.copyOf(queryObjects(conn,
                    "SELECT ?o WHERE { <urn:s:doc> <urn:p:homepage> ?o . FILTER(isLiteral(?o) && datatype(?o) = <http://www.w3.org/2001/XMLSchema#anyURI>) }")));

            // Deleting the literal must leave the IRI intact, and vice versa.
            conn.remove(subj, pred, urlLit);
            assertEquals(Set.of(urlIri, relLit, emptyLit), Set.copyOf(queryObjects(conn,
                    "SELECT ?o WHERE { <urn:s:doc> <urn:p:homepage> ?o }")));
            assertTrue(conn.hasStatement(subj, pred, urlIri, false));
        }
    }

    @Test
    public void anyUriLiteralInBatchedJoinAndTripleTerm() {
        repo = new SailRepository(newStore(newConf(), false));
        repo.init();

        final IRI s1 = VF.createIRI("urn:s:1");
        final IRI s2 = VF.createIRI("urn:s:2");
        final IRI pLink = VF.createIRI("urn:p:link");
        final IRI pNote = VF.createIRI("urn:p:note");
        final IRI urlIri = VF.createIRI("https://example.org/item");
        final Literal urlLit = VF.createLiteral("https://example.org/item", XSD.ANYURI);
        final TripleTerm tt = VF.createTripleTerm(s1, pLink, urlLit);

        try (RepositoryConnection conn = repo.getConnection()) {
            conn.add(s1, pLink, urlLit);
            conn.add(s2, pLink, urlIri);
            conn.add(s1, pNote, tt);

            // Joining on ?v must not conflate the xsd:anyURI literal with the IRI.
            final List<Value> joined = queryObjects(conn,
                    "SELECT ?v WHERE { <urn:s:1> <urn:p:link> ?v . ?other <urn:p:link> ?v . FILTER(?other != <urn:s:1>) }");
            assertEquals(List.of(), joined);

            // Triple term object must preserve xsd:anyURI literal datatype.
            final List<Value> notes = queryObjects(conn, "SELECT ?o WHERE { <urn:s:1> <urn:p:note> ?o }");
            assertEquals(1, notes.size());
            final TripleTerm readTt = assertInstanceOf(TripleTerm.class, notes.get(0));
            final Literal innerObj = assertInstanceOf(Literal.class, readTt.getObject());
            assertEquals(XSD.ANYURI, innerObj.getDatatype());
            assertEquals("https://example.org/item", innerObj.stringValue());
        }
    }

    private static List<Value> queryObjects(final RepositoryConnection conn, final String sparql) {
        final List<Value> out = new ArrayList<>();
        try (TupleQueryResult res = conn.prepareTupleQuery(sparql).evaluate()) {
            while (res.hasNext()) {
                final BindingSet bs = res.next();
                out.add(bs.getValue(bs.getBindingNames().iterator().next()));
            }
        }
        return out;
    }
}
