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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.eclipse.rdf4j.model.vocabulary.FN;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.Dataset;
import org.eclipse.rdf4j.query.algebra.Exists;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.FunctionCall;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.Regex;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.ValueExpr;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryOptimizer;
import org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor;

/**
 * Pushes single-pattern selective string filters ({@code regex}, {@code fn:contains},
 * {@code fn:starts-with}, {@code fn:ends-with}) directly onto their target {@link StatementPattern}
 * before {@code QueryJoinOptimizer} runs (O45).
 *
 * <p>Because RDF4J's {@code FilterOptimizer} runs after {@code QueryJoinOptimizer}, a filter such as
 * {@code FILTER regex(?label, "word")} (rewritten to {@code fn:contains(?label, "word")}) sits above
 * the join during join ordering, causing {@code QueryJoinOptimizer} to estimate {@code ?p rdfs:label ?label}
 * at its full predicate count rather than {@code count / 10} (for example BSBM Explore {@code E06},
 * which scanned 28,500 {@code bsbm:Product} subjects and issued 28,500 random {@code spo} lookups
 * instead of one sequential {@code po} scan of {@code rdfs:label}). Pushing only single-pattern
 * string filters directly onto their owning {@code StatementPattern} preserves the full join tree
 * for {@code QueryJoinOptimizer} while giving it the filtered estimate.
 */
final class SelectiveFilterOrderOptimizer implements QueryOptimizer {
    private static final Set<String> STRING_FUNCTIONS = Set.of(
            FN.CONTAINS.stringValue(),
            FN.STARTS_WITH.stringValue(),
            FN.ENDS_WITH.stringValue());

    @Override
    public void optimize(final TupleExpr tupleExpr, final Dataset dataset, final BindingSet bindings) {
        final List<Filter> candidates = new ArrayList<>();
        tupleExpr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final Filter filter) {
                super.meet(filter);
                if (isSelectiveStringFilter(filter.getCondition()) && filter.getArg() instanceof Join) {
                    candidates.add(filter);
                }
            }
        });
        for (final Filter filter : candidates) {
            if (filter.getParentNode() == null) {
                continue;
            }
            final Set<String> filterVars = referencedVars(filter.getCondition());
            if (filterVars.size() != 1) {
                continue;
            }
            final String targetVar = filterVars.iterator().next();
            final List<StatementPattern> owners = new ArrayList<>();
            final boolean[] unsafe = {false};
            findOwners(filter.getArg(), targetVar, owners, unsafe);
            if (!unsafe[0] && owners.size() == 1) {
                final StatementPattern sp = owners.get(0);
                // Only push onto an unbound-object pattern (avoid interfering with bound-object stars).
                if (sp.getObjectVar() != null && !sp.getObjectVar().hasValue()
                        && targetVar.equals(sp.getObjectVar().getName())
                        && sp.getParentNode() instanceof Join) {
                    final TupleExpr child = filter.getArg();
                    final ValueExpr cond = filter.getCondition();
                    filter.replaceWith(child);
                    final TupleExpr placeholder = new org.eclipse.rdf4j.query.algebra.EmptySet();
                    sp.replaceWith(placeholder);
                    placeholder.replaceWith(new Filter(sp, cond));
                }
            }
        }
    }

    private static boolean isSelectiveStringFilter(final ValueExpr expr) {
        if (expr instanceof Regex) {
            return true;
        }
        return expr instanceof FunctionCall fc && STRING_FUNCTIONS.contains(fc.getURI());
    }

    private static Set<String> referencedVars(final ValueExpr expr) {
        final Set<String> vars = new HashSet<>();
        final boolean[] hasExists = {false};
        expr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final Var node) {
                if (!node.hasValue()) {
                    vars.add(node.getName());
                }
            }

            @Override
            public void meet(final Exists node) {
                hasExists[0] = true;
            }
        });
        return hasExists[0] ? Set.of() : vars;
    }

    private static void findOwners(final TupleExpr node, final String varName,
            final List<StatementPattern> owners, final boolean[] unsafe) {
        if (unsafe[0]) {
            return;
        }
        if (node instanceof Join j) {
            findOwners(j.getLeftArg(), varName, owners, unsafe);
            findOwners(j.getRightArg(), varName, owners, unsafe);
        } else if (node instanceof Filter f) {
            findOwners(f.getArg(), varName, owners, unsafe);
        } else if (node instanceof StatementPattern sp) {
            if (sp.getBindingNames().contains(varName)) {
                owners.add(sp);
            }
        } else if (node.getBindingNames().contains(varName)) {
            unsafe[0] = true;
        }
    }
}
