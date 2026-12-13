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
package org.tripatha.rdftriplestore.inference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.Set;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;

class OntologyRestrictionsTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final IRI PARENT = VF.createIRI("urn:parent");
    private static final IRI CHILD = VF.createIRI("urn:child");
    private static final IRI PROPERTY = VF.createIRI("urn:property");
    private static final IRI SUB_PROPERTY = VF.createIRI("urn:subProperty");
    private final ValueGraph classes = new ValueGraph();
    private final ValueGraph properties = new ValueGraph();
    private final OntologyRestrictions restrictions = new OntologyRestrictions(classes, properties);

    @Test
    void valuesFromExpandsOppositeEndsAndIncludesSubproperties() {
        classes.addEdge(CHILD, PARENT);
        properties.addEdge(SUB_PROPERTY, PROPERTY);
        final var restriction = VF.createBNode();
        restrictions.addSomeValuesFrom(restriction, PROPERTY, PARENT);
        restrictions.addAllValuesFrom(PARENT, PROPERTY, restriction);
        final var matches = Set.of(PROPERTY, SUB_PROPERTY);
        final var expected = Map.of(PARENT, matches, CHILD, matches);
        assertEquals(expected, restrictions.someValuesFrom(restriction));
        assertEquals(expected, restrictions.allValuesFrom(restriction));
        assertTrue(restrictions.someValuesFrom(null).isEmpty());
        assertTrue(restrictions.allValuesFrom(PARENT).isEmpty());
    }

    @Test
    void cyclicClassesMergeDistinctValuesAndResultsAreDetached() {
        classes.addEdge(CHILD, PARENT);
        classes.addEdge(PARENT, CHILD);
        final var first = VF.createLiteral(1);
        final var second = VF.createLiteral(2);
        restrictions.addValue(PARENT, PROPERTY, first);
        restrictions.addValue(CHILD, PROPERTY, second);
        restrictions.addSelf(CHILD, PROPERTY);
        restrictions.valuesForType(CHILD).get(PROPERTY).clear();
        restrictions.selfTypes(PROPERTY).clear();
        assertEquals(Set.of(first, second), restrictions.valuesForType(CHILD).get(PROPERTY));
        assertEquals(Set.of(first, second), restrictions.valuesForProperty(PROPERTY).get(PARENT));
        assertEquals(Set.of(PARENT, CHILD), restrictions.selfTypes(PROPERTY));
        assertEquals(Set.of(PROPERTY), restrictions.selfProperties(PARENT));
    }
}
