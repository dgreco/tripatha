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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.List;

import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.impl.IteratingTupleQueryResult;
import org.eclipse.rdf4j.query.impl.ListBindingSet;
import org.junit.jupiter.api.Test;

class ResultSignatureTest {
    private static final SimpleValueFactory VF = SimpleValueFactory.getInstance();
    private static final List<String> COLUMNS = List.of("s", "v");

    @Test
    void rowOrderIsImmaterialButEqualSizedBagsWithDifferentDuplicatesDiffer() {
        final BindingSet a = row(VF.createIRI("urn:a"), VF.createLiteral("same"));
        final BindingSet b = row(VF.createIRI("urn:b"), VF.createLiteral("same"));
        assertEquals(signature(a, b, a), signature(b, a, a));
        assertNotEquals(signature(a, a, b), signature(a, b, b));
        assertNotEquals(signature(a, a), signature(b, b));
        assertEquals(3L, signature(a, a, b).rows());
    }

    @Test
    void columnOrderMattersEvenWithNoResults() {
        assertNotEquals(signature(), ResultSignature.read(new IteratingTupleQueryResult(List.of("v", "s"), List.of())));
    }

    @Test
    void distinguishesUnboundColumnsAndRdfTermKinds() {
        final Value text = VF.createLiteral("urn:a");
        assertNotEquals(signature(row(null, text)), signature(row(text, null)));
        assertNotEquals(signature(row(null, text)), signature(row(VF.createLiteral(""), text)));
        assertNotEquals(signature(row(null, text)), signature(row(null, VF.createIRI("urn:a"))));
        assertNotEquals(signature(row(null, text)), signature(row(null, VF.createLiteral("urn:a", "en"))));
        assertNotEquals(signature(row(null, VF.createLiteral("42"))), signature(row(null, VF.createLiteral(42))));
    }

    private static BindingSet row(final Value first, final Value second) {
        return new ListBindingSet(COLUMNS, first, second);
    }

    private static ResultSignature signature(final BindingSet... rows) {
        try (var result = new IteratingTupleQueryResult(COLUMNS, List.of(rows))) {
            return ResultSignature.read(result);
        }
    }
}
