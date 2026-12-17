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

import org.eclipse.rdf4j.query.algebra.Distinct;
import org.eclipse.rdf4j.query.algebra.EmptySet;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.LeftJoin;
import org.eclipse.rdf4j.query.algebra.Order;
import org.eclipse.rdf4j.query.algebra.Projection;
import org.eclipse.rdf4j.query.algebra.Reduced;
import org.eclipse.rdf4j.query.algebra.Slice;
import org.junit.jupiter.api.Test;

class JoinWindowTest {
    @Test
    void offsetAndLimitSizeTheFirstBatchButNeverCapGrowth() {
        final Join join = new Join();
        final Projection projection = new Projection();
        projection.setArg(join);
        new Slice(projection, 3, 5);
        final JoinWindow sizes = JoinWindow.forJoin(join, 25);
        assertEquals(8, sizes.first());
        assertEquals(16, sizes.grow(8));
        assertEquals(25, sizes.grow(16));
        assertEquals(4, JoinWindow.forJoin(join, 4).first());
    }

    @Test
    void ignoreAnOuterLimitWhenTheWholeInputMayBeNeeded() {
        final Join join = new Join();
        new Slice(new Order(join), 0, 1);
        assertEquals(64, JoinWindow.forJoin(join, 1000).first());
    }

    @Test
    void noZeroWindowOrOverflow() {
        final Join join = new Join();
        final Slice slice = new Slice(join, 0, 0);
        assertEquals(64, JoinWindow.forJoin(join, 1000).first());
        slice.setOffset(Long.MAX_VALUE);
        slice.setLimit(2);
        assertEquals(64, JoinWindow.forJoin(join, 1000).first());
        slice.setOffset(2);
        slice.setLimit(Long.MAX_VALUE);
        assertEquals(64, JoinWindow.forJoin(join, 1000).first());
    }

    @Test
    void propagatesThroughDistinctAndReduced() {
        final Join join = new Join();
        final Projection proj = new Projection();
        proj.setArg(join);
        new Slice(new Distinct(proj), 0, 10);
        assertEquals(10, JoinWindow.forJoin(join, 1000).first());

        final Join reducedJoin = new Join();
        new Slice(new Reduced(reducedJoin), 2, 5);
        assertEquals(7, JoinWindow.forJoin(reducedJoin, 1000).first());
    }

    @Test
    void doesNotPropagateThroughOuterJoinOrOptional() {
        final Join inner = new Join();
        final Join outer = new Join(inner, new EmptySet());
        new Slice(outer, 0, 10);
        assertEquals(64, JoinWindow.forJoin(inner, 1000).first());

        final Join underOptional = new Join();
        new Slice(new LeftJoin(underOptional, new EmptySet()), 0, 10);
        assertEquals(64, JoinWindow.forJoin(underOptional, 1000).first());
    }
}
