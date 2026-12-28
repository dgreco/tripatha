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
package org.tripatha.store.index;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.tripatha.store.spi.KeyRange;

class IndexSearcherTest {

    private static DocKey doc(final String predicate, final String subject, final String hash, final String graph) {
        return new DocKey(predicate, subject, hash, graph, "");
    }

    private static List<DocKey> drain(final Iterator<DocKey> it) {
        final List<DocKey> out = new ArrayList<>();
        it.forEachRemaining(out::add);
        return out;
    }

    @Test
    void mergeSortedIntersectsTwoAndThreeStreamsInKeyOrder() {
        final DocKey d1 = doc("urn:p", "urn:s1", "0000000000000001", "");
        final DocKey d2 = doc("urn:p", "urn:s2", "0000000000000002", "");
        final DocKey d3 = doc("urn:p", "urn:s2", "0000000000000002", "urn:g1");
        final DocKey d4 = doc("urn:p", "urn:s3", "0000000000000003", "");
        final DocKey d5 = doc("urn:p", "urn:s4", "0000000000000004", "");
        final DocKey d6 = doc("urn:q", "urn:s1", "0000000000000001", "");

        assertEquals(List.of(d2, d4, d6), drain(IndexSearcher.mergeSorted(List.of(
                List.of(d1, d2, d4, d5, d6).iterator(),
                List.of(d2, d3, d4, d6).iterator()))));

        assertEquals(List.of(d2, d6), drain(IndexSearcher.mergeSorted(List.of(
                List.of(d1, d2, d4, d6).iterator(),
                List.of(d2, d3, d4, d5, d6).iterator(),
                List.of(d2, d5, d6).iterator()))));
    }

    @Test
    void mergeSortedHandlesEmptyDisjointAndSingletonInputs() {
        final DocKey d1 = doc("urn:p", "urn:s1", "0000000000000001", "");
        final DocKey d2 = doc("urn:p", "urn:s2", "0000000000000002", "");

        assertEquals(List.of(), drain(IndexSearcher.mergeSorted(List.of())));
        assertEquals(List.of(d1), drain(IndexSearcher.mergeSorted(List.of(List.of(d1).iterator()))));
        assertEquals(List.of(), drain(IndexSearcher.mergeSorted(List.of(
                List.of(d1).iterator(), List.<DocKey>of().iterator()))));
        assertEquals(List.of(), drain(IndexSearcher.mergeSorted(List.of(
                List.of(d1).iterator(), List.of(d2).iterator()))));
        assertEquals(List.of(d1), drain(IndexSearcher.mergeSorted(List.of(
                List.of(d1).iterator(), List.of(d1).iterator()))));
    }

    @Test
    void termSubjectRangePartitionsSubjectsWithoutGapsOrOverlap() {
        final String term = "alpha";
        final String pred = "urn:p";
        final byte[] b1 = "urn:s2".getBytes(StandardCharsets.UTF_8);
        final byte[] b2 = "urn:s20".getBytes(StandardCharsets.UTF_8);
        final List<KeyRange> slices = List.of(
                IndexKeys.termSubjectRange(term, pred, null, b1),
                IndexKeys.termSubjectRange(term, pred, b1, b2),
                IndexKeys.termSubjectRange(term, pred, b2, null));
        final List<String> subjects = List.of("urn:s1", "urn:s2", "urn:s20", "urn:s21", "urn:s3");
        for (final String s : subjects) {
            final byte[] row = IndexKeys.row(term, doc(pred, s, "0123456789abcdef", "")).getBytes(StandardCharsets.UTF_8);
            int hits = 0;
            for (final KeyRange r : slices) {
                final boolean geStart = r.start() == null || Arrays.compareUnsigned(row, r.start()) >= 0;
                final boolean ltEnd = r.end() == null || Arrays.compareUnsigned(row, r.end()) < 0;
                if (geStart && ltEnd) {
                    hits++;
                }
            }
            assertEquals(1, hits, "subject " + s + " must fall in exactly one slice");
        }
        // Adjacent slices meet exactly at the same boundary row (end exclusive == next start inclusive).
        assertTrue(Arrays.equals(slices.get(0).end(), slices.get(1).start()));
        assertTrue(Arrays.equals(slices.get(1).end(), slices.get(2).start()));
    }

    @Test
    void mergeSortedPreservesDistinctVisibilitiesForSameDocument() {
        final DocKey pub = new DocKey("urn:p", "urn:s1", "0000000000000001", "", "", "");
        final DocKey labA = new DocKey("urn:p", "urn:s1", "0000000000000001", "", "", "A");
        final DocKey labB = new DocKey("urn:p", "urn:s1", "0000000000000001", "", "", "B");
        assertTrue(IndexKeys.compareDocKey(pub, labA) < 0);
        assertTrue(IndexKeys.compareDocKey(labA, labB) < 0);
        assertEquals(List.of(pub, labA, labB), drain(IndexSearcher.mergeSorted(List.of(
                List.of(pub, labA, labB).iterator(),
                List.of(pub, labA, labB).iterator()))));
        assertEquals(List.of(labA), drain(IndexSearcher.mergeSorted(List.of(
                List.of(pub, labA).iterator(),
                List.of(labA, labB).iterator()))));
    }
}
