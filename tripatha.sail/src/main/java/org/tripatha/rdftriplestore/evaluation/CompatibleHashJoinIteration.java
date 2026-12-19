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
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.Binding;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryBindingSet;

/**
 * SPARQL 1.1-compatible hash join for joins whose right side opens a new variable scope (such as a
 * subquery {@code Projection}) and shares at least one non-assured variable with the left side.
 *
 * <p>RDF4J's {@code HashJoinIteration} hashes on {@code left.getBindingNames() ∩ right.getBindingNames()},
 * which treats an unbound value on one side as unequal to a bound value on the other (for example
 * BSBM BI {@code B05}, where a subquery projects {@code GROUP BY ?country ?product} without binding
 * {@code ?country}). In SPARQL 1.1, two solution mappings are compatible whenever they agree on every
 * variable bound in <em>both</em>. This iteration hashes only on the assured shared variables and
 * checks full compatibility on the remaining shared variables.
 */
final class CompatibleHashJoinIteration extends LookAheadIteration<BindingSet> {
    private final CloseableIteration<BindingSet> left;
    private final CloseableIteration<BindingSet> right;
    private final String[] assuredKeys;
    private final String[] optionalKeys;

    private Map<List<Value>, List<BindingSet>> rightIndex;
    private BindingSet currentLeft;
    private Iterator<BindingSet> currentMatches = Collections.emptyIterator();

    CompatibleHashJoinIteration(final CloseableIteration<BindingSet> left,
            final CloseableIteration<BindingSet> right, final String[] assuredKeys, final String[] optionalKeys) {
        this.left = left;
        this.right = right;
        this.assuredKeys = assuredKeys;
        this.optionalKeys = optionalKeys;
    }

    @Override
    protected BindingSet getNextElement() throws QueryEvaluationException {
        if (rightIndex == null) {
            rightIndex = buildRightIndex();
        }
        while (true) {
            while (currentMatches.hasNext()) {
                final BindingSet r = currentMatches.next();
                if (compatible(currentLeft, r)) {
                    return merge(currentLeft, r);
                }
            }
            if (!left.hasNext()) {
                return null;
            }
            currentLeft = left.next();
            final List<BindingSet> bucket = rightIndex.get(key(currentLeft));
            currentMatches = bucket == null ? Collections.emptyIterator() : bucket.iterator();
        }
    }

    private Map<List<Value>, List<BindingSet>> buildRightIndex() {
        final Map<List<Value>, List<BindingSet>> map = new HashMap<>();
        try {
            while (right.hasNext()) {
                final BindingSet r = right.next();
                map.computeIfAbsent(key(r), k -> new ArrayList<>(4)).add(r);
            }
        } finally {
            right.close();
        }
        return map;
    }

    private List<Value> key(final BindingSet bs) {
        if (assuredKeys.length == 0) {
            return List.of();
        }
        final List<Value> vals = new ArrayList<>(assuredKeys.length);
        for (final String name : assuredKeys) {
            vals.add(bs.getValue(name));
        }
        return vals;
    }

    private boolean compatible(final BindingSet l, final BindingSet r) {
        for (final String name : optionalKeys) {
            final Value lv = l.getValue(name);
            if (lv != null) {
                final Value rv = r.getValue(name);
                if (rv != null && !lv.equals(rv)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static BindingSet merge(final BindingSet l, final BindingSet r) {
        final QueryBindingSet out = new QueryBindingSet(l);
        for (final Binding b : r) {
            if (!out.hasBinding(b.getName())) {
                out.addBinding(b);
            }
        }
        return out;
    }

    @Override
    protected void handleClose() throws QueryEvaluationException {
        try {
            left.close();
        } finally {
            right.close();
        }
    }
}
