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

import java.util.List;
import java.util.function.Function;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Var;
import org.tripatha.api.persist.RdfEvalStatsDAO.CARDINALITY_OF;
import org.tripatha.api.persist.RdfEvalStatsDAO.CounterRead;

/** The same counter selection for batched planning reads and individual estimates. */
record PatternConstants(Resource subject, IRI predicate, Value object, Resource context) {
    /** Null components are unbound. An impossible binding makes the entire pattern invalid. */
    static PatternConstants from(final StatementPattern pattern, final Function<Var, Value> value) {
        final Value subject = value.apply(pattern.getSubjectVar());
        final Value predicate = value.apply(pattern.getPredicateVar());
        final Value context = value.apply(pattern.getContextVar());
        if ((subject != null && !(subject instanceof Resource)) || (predicate != null && !(predicate instanceof IRI))
                || (context != null && !(context instanceof Resource))) {
            return null;
        }
        return new PatternConstants((Resource) subject, (IRI) predicate, value.apply(pattern.getObjectVar()), (Resource) context);
    }

    boolean unboundType() {
        return RDF.TYPE.equals(predicate) && subject == null && object == null;
    }

    /** Prefer SP over SO when all three terms are bound. A full scan has no counter. */
    CounterRead counter(final boolean composite) {
        if (subject != null) {
            if (composite && predicate != null) {
                return new CounterRead(CARDINALITY_OF.SUBJECTPREDICATE, List.of(subject, predicate), context);
            }
            if (composite && object != null) {
                return new CounterRead(CARDINALITY_OF.SUBJECTOBJECT, List.of(subject, object), context);
            }
            return new CounterRead(CARDINALITY_OF.SUBJECT, List.of(subject), context);
        }
        if (predicate != null) {
            if (composite && object != null) {
                return new CounterRead(CARDINALITY_OF.PREDICATEOBJECT, List.of(predicate, object), context);
            }
            return new CounterRead(CARDINALITY_OF.PREDICATE, List.of(predicate), context);
        }
        return object == null ? null : new CounterRead(CARDINALITY_OF.OBJECT, List.of(object), context);
    }
}
