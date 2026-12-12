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

import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

import org.eclipse.rdf4j.query.algebra.AbstractQueryModelNode;
import org.eclipse.rdf4j.query.algebra.QueryModelNode;
import org.eclipse.rdf4j.query.algebra.QueryModelVisitor;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;

/**
 * A whole-predicate pattern {@code ?s <p> ?o} (distinct unbound subject and object, constant IRI
 * predicate, default scope) whose {@code po} range is read in parallel slices cut at {@code po}'s
 * split points, with statements decoded on the slice threads (ARCH.md 20.4.6, O7b).
 */
public final class PredicateSlicePattern extends AbstractQueryModelNode implements TupleExpr {
    private StatementPattern pattern;

    public PredicateSlicePattern(final StatementPattern pattern) {
        this.pattern = Objects.requireNonNull(pattern);
        this.pattern.setParentNode(this);
    }

    public StatementPattern getPattern() {
        return pattern;
    }

    @Override
    public Set<String> getBindingNames() {
        final Set<String> names = new LinkedHashSet<>();
        names.add(pattern.getSubjectVar().getName());
        names.add(pattern.getObjectVar().getName());
        return names;
    }

    @Override
    public Set<String> getAssuredBindingNames() {
        return getBindingNames();
    }

    @Override
    public <X extends Exception> void visit(final QueryModelVisitor<X> visitor) throws X {
        visitor.meetOther(this);
    }

    @Override
    public <X extends Exception> void visitChildren(final QueryModelVisitor<X> visitor) throws X {
        pattern.visit(visitor);
    }

    @Override
    public void replaceChildNode(final QueryModelNode current, final QueryModelNode replacement) {
        if (pattern == current) {
            if (!(replacement instanceof StatementPattern sp)) {
                throw new IllegalArgumentException("A predicate slice holds a statement pattern only: " + replacement);
            }
            pattern = sp;
            sp.setParentNode(this);
            return;
        }
        throw new IllegalArgumentException("Node is not a child node: " + current);
    }

    @Override
    public String getSignature() {
        return super.getSignature() + " (?" + pattern.getSubjectVar().getName() + " <"
                + pattern.getPredicateVar().getValue() + "> ?" + pattern.getObjectVar().getName()
                + ", po slices)";
    }

    @Override
    public PredicateSlicePattern clone() {
        final PredicateSlicePattern copy = (PredicateSlicePattern) super.clone();
        copy.pattern = pattern.clone();
        copy.pattern.setParentNode(copy);
        return copy;
    }

    @Override
    public boolean equals(final Object other) {
        return other instanceof PredicateSlicePattern o && pattern.equals(o.pattern);
    }

    @Override
    public int hashCode() {
        return Objects.hash(pattern);
    }
}
