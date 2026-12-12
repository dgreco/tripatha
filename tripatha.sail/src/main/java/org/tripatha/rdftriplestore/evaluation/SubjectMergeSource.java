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
import org.eclipse.rdf4j.model.Value;
import org.tripatha.store.index.EntityIndex;

/** Subject streams used by merge joins, including the optional entity index. */
public interface SubjectMergeSource {
    int mergeSlices();

    List<byte[]> subjectBoundaries(int slices);

    /** One entry per statement, in unsigned UTF-8 subject order. */
    CloseableIteration<byte[]> subjectsInOrder(IRI predicate, Value object, byte[] from, byte[] to);

    /** The ready entity index, or null to use the ordinary predicate/object lists. */
    EntityIndex entityIndex();

    void countLookup();

    boolean entityIntersectsInServers();

    CloseableIteration<EntityIndex.Match> entityMatches(List<byte[]> shardRows, List<byte[]> terms);

    CloseableIteration<byte[]> entitySubjects(byte[] shardRow, byte[] term);
}
