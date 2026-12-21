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

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.TripleTerm;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.algebra.evaluation.util.ValueComparator;
import org.tripatha.api.domain.RyaSchema;

/**
 * {@link ValueComparator} that restores Tripatha's internal blank-node IRIs
 * ({@link RyaSchema#BNODE_NAMESPACE}) to logical {@code BNode}s before comparing, including
 * recursively inside RDF 1.2 {@link TripleTerm}s.
 *
 * <p>Ensures SPARQL 1.1/1.2 {@code ORDER BY}, {@code MIN}, and {@code MAX} place blank nodes
 * before IRIs ({@code UNDEF < BNode < IRI < Literal < TripleTerm}) without changing how blank
 * nodes are stored or reasoned over internally. Zero allocation for normal IRIs and literals.
 */
public final class TripathaValueComparator extends ValueComparator {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final String BNODE_PREFIX = RyaSchema.BNODE_NAMESPACE;

    @Override
    public int compare(final Value o1, final Value o2) {
        return super.compare(toLogical(o1), toLogical(o2));
    }

    private static Value toLogical(final Value v) {
        if (v instanceof IRI iri) {
            final String s = iri.stringValue();
            if (s.startsWith(BNODE_PREFIX)) {
                return VF.createBNode(s.substring(BNODE_PREFIX.length()));
            }
            return v;
        }
        if (v instanceof TripleTerm tt) {
            final Value subj = toLogical(tt.getSubject());
            final Value obj = toLogical(tt.getObject());
            if (subj != tt.getSubject() || obj != tt.getObject()) {
                return VF.createTripleTerm((Resource) subj, tt.getPredicate(), obj);
            }
        }
        return v;
    }
}
