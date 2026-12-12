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

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.model.IRI;
import org.tripatha.api.domain.RyaStatement;

/** Whole-predicate reads. Empty boundaries select the ordinary statement lookup. */
public interface PredicateSliceSource {
    int mergeSlices();

    List<byte[]> predicateBoundaries(IRI predicate, int slices);

    /** Open on the query thread. The worker owns the returned iteration. */
    CloseableIteration<RyaStatement> predicateSlice(IRI predicate, byte[] fromRow, byte[] toRow);
}
