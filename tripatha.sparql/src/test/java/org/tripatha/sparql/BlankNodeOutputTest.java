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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.TripleTerm;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.TupleQueryResultHandler;
import org.eclipse.rdf4j.query.impl.MapBindingSet;
import org.eclipse.rdf4j.rio.RDFHandler;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.tripatha.api.domain.RyaSchema;

class BlankNodeOutputTest {
    private static final SimpleValueFactory VF = SimpleValueFactory.getInstance();

    @Test
    void passesThroughUnchangedRowsAndStatements() {
        final var tuples = mock(TupleQueryResultHandler.class);
        final var row = new MapBindingSet();
        row.addBinding("x", VF.createIRI("urn:x"));
        BlankNodeOutput.wrap(tuples).handleSolution(row);
        verify(tuples).handleSolution(same(row));

        final var graph = mock(RDFHandler.class);
        final var statement = VF.createStatement(VF.createIRI("urn:s"), VF.createIRI("urn:p"), VF.createLiteral("v"));
        BlankNodeOutput.wrap(graph).handleStatement(statement);
        verify(graph).handleStatement(same(statement));
    }

    @Test
    void convertsEveryBlankNodeAndKeepsTheOriginalBindings() {
        final var handler = mock(TupleQueryResultHandler.class);
        final var blank = VF.createIRI(RyaSchema.BNODE_NAMESPACE + "x");
        final var literal = VF.createLiteral("v");
        final var triple = VF.createTripleTerm(blank, VF.createIRI("urn:p"), blank);
        final var row = new MapBindingSet();
        row.addBinding("plain", literal);
        row.addBinding("id", blank);
        row.addBinding("triple", triple);
        BlankNodeOutput.wrap(handler).handleSolution(row);

        final var captor = ArgumentCaptor.forClass(BindingSet.class);
        verify(handler).handleSolution(captor.capture());
        final BindingSet out = captor.getValue();
        assertSame(literal, out.getValue("plain"));
        final var id = assertInstanceOf(BNode.class, out.getValue("id"));
        assertEquals("x", id.getID());
        final var converted = assertInstanceOf(TripleTerm.class, out.getValue("triple"));
        assertEquals(id, converted.getSubject());
        assertEquals(id, converted.getObject());
        assertSame(blank, row.getValue("id"));
        assertSame(triple, row.getValue("triple"));
    }
}
