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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.Dataset;
import org.eclipse.rdf4j.query.algebra.Compare;
import org.eclipse.rdf4j.query.algebra.Compare.CompareOp;
import org.eclipse.rdf4j.query.algebra.Difference;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.LeftJoin;
import org.eclipse.rdf4j.query.algebra.SameTerm;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryOptimizer;
import org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor;

/**
 * Rewrites top-level positive {@code FILTER(?a = ?b)} comparisons to {@code sameTerm(?a, ?b)} when
 * at least one variable is guaranteed to bind only to an IRI or blank node (O45).
 *
 * <p>In SPARQL 1.1, {@code =} on an IRI or blank node matches another term if and only if it is the
 * exact same term; comparing an IRI with a literal raises a type error, which a top-level
 * {@code Filter} rejects just like {@code sameTerm}'s {@code false}. Running this right before
 * RDF4J's {@code SameTermFilterOptimizer} lets it unify the two variables and eliminates Cartesian
 * scans such as BSBM BI {@code B02} ({@code FILTER(?feature = ?otherFeature)}).
 *
 * <p>A variable is guaranteed to bind only to an IRI or blank node when it appears in the subject or
 * predicate position of a positive {@link StatementPattern} in the filter's scope, or in the object
 * position of a pattern whose constant predicate's {@code DatatypeMarkers} record only
 * {@code xsd:anyURI} (which Tripatha records exclusively for IRI and blank-node objects; typed
 * {@code xsd:anyURI} literals use the fallback empty marker).
 */
final class IriEqualityOptimizer implements QueryOptimizer {
    private static final String ANY_URI = XSD.ANYURI.stringValue();
    private final ValueRangeOptimizer.Store store;

    IriEqualityOptimizer(final ValueRangeOptimizer.Store store) {
        this.store = store;
    }

    @Override
    public void optimize(final TupleExpr tupleExpr, final Dataset dataset, final BindingSet bindings) {
        final Map<IRI, Boolean> iriOnlyPredicates = new HashMap<>();
        tupleExpr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final Filter filter) {
                super.meet(filter);
                if (!(filter.getCondition() instanceof Compare cmp) || cmp.getOperator() != CompareOp.EQ) {
                    return;
                }
                if (!(cmp.getLeftArg() instanceof Var left) || !(cmp.getRightArg() instanceof Var right)) {
                    return;
                }
                if (left.hasValue() || right.hasValue() || left.getName().equals(right.getName())) {
                    return;
                }
                final Set<String> guaranteed = guaranteedIriVars(filter.getArg(), iriOnlyPredicates);
                if (guaranteed.contains(left.getName()) || guaranteed.contains(right.getName())) {
                    cmp.replaceWith(new SameTerm(left.clone(), right.clone()));
                }
            }
        });
    }

    private Set<String> guaranteedIriVars(final TupleExpr root, final Map<IRI, Boolean> iriOnlyPredicates) {
        final Set<String> vars = new HashSet<>();
        collect(root, vars, iriOnlyPredicates);
        return vars;
    }

    private void collect(final TupleExpr expr, final Set<String> vars, final Map<IRI, Boolean> iriOnlyPredicates) {
        if (expr instanceof StatementPattern sp) {
            addIfVar(sp.getSubjectVar(), vars);
            addIfVar(sp.getPredicateVar(), vars);
            if (store != null && sp.getObjectVar() != null && !sp.getObjectVar().hasValue()
                    && sp.getPredicateVar() != null && sp.getPredicateVar().getValue() instanceof IRI pred
                    && isIriOnlyPredicate(pred, iriOnlyPredicates)) {
                vars.add(sp.getObjectVar().getName());
            }
        } else if (expr instanceof Join j) {
            collect(j.getLeftArg(), vars, iriOnlyPredicates);
            collect(j.getRightArg(), vars, iriOnlyPredicates);
        } else if (expr instanceof Filter f) {
            collect(f.getArg(), vars, iriOnlyPredicates);
        } else if (expr instanceof LeftJoin lj) {
            collect(lj.getLeftArg(), vars, iriOnlyPredicates);
        } else if (expr instanceof Difference d) {
            collect(d.getLeftArg(), vars, iriOnlyPredicates);
        }
    }

    private static void addIfVar(final Var v, final Set<String> vars) {
        if (v != null && !v.hasValue()) {
            vars.add(v.getName());
        }
    }

    private boolean isIriOnlyPredicate(final IRI predicate, final Map<IRI, Boolean> cache) {
        return cache.computeIfAbsent(predicate, p -> {
            final Optional<Set<String>> types = store.datatypes(p);
            return types.isPresent() && types.get().size() == 1 && types.get().contains(ANY_URI);
        });
    }
}
