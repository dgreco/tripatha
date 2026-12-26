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

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

import org.eclipse.rdf4j.query.algebra.BinaryTupleOperator;
import org.eclipse.rdf4j.query.algebra.QueryModelVisitor;
import org.eclipse.rdf4j.query.algebra.TupleExpr;

/**
 * Parallel bushy hash join on a single bridge variable {@code joinVar} (ARCH.md 20.3.24, O58).
 *
 * <p>Produced by {@link BushyHashJoinOptimizer} when a conjunctive query graph has a cut variable
 * separating two multi-pattern branches whose internal anchors are far smaller than the hub edges
 * connecting them to {@code joinVar}. Both branches keep their own left-deep
 * {@code EntityPrefetchStep} / {@code BatchedJoinStep} / {@code CountedPattern} plans and run
 * concurrently in {@link BushyHashJoinStep}.
 */
public final class BushyHashJoin extends BinaryTupleOperator {
    private final String joinVar;

    public BushyHashJoin(final TupleExpr leftArg, final TupleExpr rightArg, final String joinVar) {
        super(leftArg, rightArg);
        this.joinVar = Objects.requireNonNull(joinVar, "joinVar");
    }

    public String getJoinVar() {
        return joinVar;
    }

    @Override
    public Set<String> getBindingNames() {
        final Set<String> names = new HashSet<>(getLeftArg().getBindingNames());
        names.addAll(getRightArg().getBindingNames());
        return names;
    }

    @Override
    public Set<String> getAssuredBindingNames() {
        final Set<String> names = new HashSet<>(getLeftArg().getAssuredBindingNames());
        names.addAll(getRightArg().getAssuredBindingNames());
        return names;
    }

    @Override
    public <X extends Exception> void visit(final QueryModelVisitor<X> visitor) throws X {
        visitor.meetOther(this);
    }

    @Override
    public String getSignature() {
        return "BushyHashJoin (on ?" + joinVar + ")";
    }

    @Override
    public BushyHashJoin clone() {
        return new BushyHashJoin(getLeftArg().clone(), getRightArg().clone(), joinVar);
    }

    @Override
    public boolean equals(final Object other) {
        return other instanceof BushyHashJoin o
                && joinVar.equals(o.joinVar)
                && super.equals(other);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), joinVar);
    }
}
