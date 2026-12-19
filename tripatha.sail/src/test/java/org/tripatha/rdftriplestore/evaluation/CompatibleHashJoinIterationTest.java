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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.eclipse.rdf4j.common.iteration.CloseableIteratorIteration;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryBindingSet;
import org.junit.jupiter.api.Test;

/** Verifies SPARQL 1.1 compatibility matching in {@link CompatibleHashJoinIteration}. */
class CompatibleHashJoinIterationTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    @Test
    void matchesUnboundSharedVariableAndRejectsConflicts() {
        final QueryBindingSet l1 = row("country", "US", "product", "P1", "max", "5");
        final QueryBindingSet l2 = row("country", "DE", "product", "P1", "max", "3");
        final QueryBindingSet l3 = row("country", "FR", "product", "P2", "max", "2");

        // Right side has ?country unbound on r1 (like BSBM B05) and bound to "DE" on r2.
        final QueryBindingSet r1 = row("product", "P1", "avg", "10");
        final QueryBindingSet r2 = row("country", "DE", "product", "P1", "avg", "20");
        final QueryBindingSet r3 = row("country", "JP", "product", "P2", "avg", "30");

        final AtomicBoolean leftClosed = new AtomicBoolean();
        final AtomicBoolean rightClosed = new AtomicBoolean();
        final var left = new CloseableIteratorIteration<BindingSet>(List.<BindingSet>of(l1, l2, l3).iterator()) {
            @Override
            protected void handleClose() {
                leftClosed.set(true);
            }
        };
        final var right = new CloseableIteratorIteration<BindingSet>(List.<BindingSet>of(r1, r2, r3).iterator()) {
            @Override
            protected void handleClose() {
                rightClosed.set(true);
            }
        };

        final List<BindingSet> out = new ArrayList<>();
        try (CompatibleHashJoinIteration it = new CompatibleHashJoinIteration(
                left, right, new String[] {"product"}, new String[] {"country"})) {
            while (it.hasNext()) {
                out.add(it.next());
            }
        }

        // l1 (US, P1) matches r1 (unbound country, P1) -> 1 row
        // l2 (DE, P1) matches r1 (unbound) and r2 (DE) -> 2 rows
        // l3 (FR, P2) conflicts with r3 (JP, P2) -> 0 rows
        assertEquals(3, out.size());
        assertEquals(VF.createLiteral("US"), out.get(0).getValue("country"));
        assertEquals(VF.createLiteral("10"), out.get(0).getValue("avg"));
        assertEquals(VF.createLiteral("DE"), out.get(1).getValue("country"));
        assertEquals(VF.createLiteral("10"), out.get(1).getValue("avg"));
        assertEquals(VF.createLiteral("DE"), out.get(2).getValue("country"));
        assertEquals(VF.createLiteral("20"), out.get(2).getValue("avg"));
        assertTrue(leftClosed.get());
        assertTrue(rightClosed.get());
    }

    private static QueryBindingSet row(final String... kv) {
        final QueryBindingSet bs = new QueryBindingSet();
        for (int i = 0; i < kv.length; i += 2) {
            bs.addBinding(kv[i], VF.createLiteral(kv[i + 1]));
        }
        return bs;
    }
}
