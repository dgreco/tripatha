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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.eclipse.rdf4j.query.impl.EmptyBindingSet;
import org.junit.jupiter.api.Test;

class SliceCancellationTest {
    private final CountDownLatch reading = new CountDownLatch(2);
    private final CountDownLatch release = new CountDownLatch(1);
    private final IRI p = SimpleValueFactory.getInstance().createIRI("urn:p");
    private final QueryEvaluationContext context = new QueryEvaluationContext.Minimal(null);

    @SuppressWarnings("unchecked")
    private <T> CloseableIteration<T> stalledScan() {
        final CloseableIteration<T> scan = mock(CloseableIteration.class);
        when(scan.hasNext()).thenAnswer(call -> {
            reading.countDown();
            release.await(10, TimeUnit.SECONDS);
            return false;
        });
        return scan;
    }

    @Test
    void closingPredicateWakesWaitingConsumer() throws Exception {
        final var source = mock(PredicateSliceSource.class);
        when(source.mergeSlices()).thenReturn(2);
        when(source.predicateBoundaries(p, 2)).thenReturn(List.of(new byte[] {1}));
        when(source.predicateSlice(eq(p), any(), any())).thenAnswer(call -> stalledScan());
        final var pattern = new StatementPattern(Var.of("s"), Var.of("p", p), Var.of("o"));
        checkClose(new PredicateSliceStep(new PredicateSlicePattern(pattern), source, null, context));
    }

    @Test
    void closingMergeWakesWaitingConsumer() throws Exception {
        final var source = mock(SubjectMergeSource.class);
        when(source.mergeSlices()).thenReturn(2);
        when(source.subjectBoundaries(2)).thenReturn(List.of(new byte[] {1}));
        when(source.subjectsInOrder(eq(p), eq(p), any(), any())).thenAnswer(call -> stalledScan());
        final var pattern = new StatementPattern(Var.of("s"), Var.of("p", p), Var.of("o", p));
        checkClose(new SubjectMergeStep(new SubjectMergeJoin("s", List.of(pattern)), source, null, context));
    }

    private void checkClose(final QueryEvaluationStep step) throws Exception {
        final var iteration = step.evaluate(EmptyBindingSet.getInstance());
        final FutureTask<Boolean> next = new FutureTask<>(iteration::hasNext);
        final Thread reader = Thread.ofPlatform().daemon().start(next);
        try {
            assertTrue(reading.await(5, TimeUnit.SECONDS));
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (reader.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(Thread.State.WAITING, reader.getState(), "consumer should be waiting for a chunk");
            final FutureTask<Void> close = new FutureTask<>(iteration::close, null);
            Thread.ofPlatform().daemon().start(close);
            assertFalse(next.get(2, TimeUnit.SECONDS));
            release.countDown();
            close.get(2, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            reader.interrupt();
            iteration.close();
        }
    }

    @Test
    void cancellationBeforeStartupDoesNotNeedAWorkerToFinish() {
        final SliceQueue<Integer> queue = new SliceQueue<>(1, 2);
        queue.cancel();
        queue.finish();
        assertNull(queue.take());
    }

    @Test
    void failureUnblocksAFullQueueAndReachesTheConsumer() throws Exception {
        final SliceQueue<Integer> queue = new SliceQueue<>(1, 2);
        queue.put(List.of(1));
        final FutureTask<Void> blocked = new FutureTask<>(() -> queue.put(List.of(2)), null);
        final Thread producer = Thread.ofPlatform().daemon().start(blocked);
        try {
            final IllegalStateException failure = new IllegalStateException("scan failed");
            queue.fail(failure);
            blocked.get(2, TimeUnit.SECONDS);
            assertSame(failure, assertThrows(IllegalStateException.class, queue::take));
        } finally {
            producer.interrupt();
        }
    }

    @Test
    void consumerInterruptionDoesNotLookLikeExhaustion() {
        final SliceQueue<Integer> queue = new SliceQueue<>(1, 1);
        Thread.currentThread().interrupt();
        try {
            assertThrows(org.eclipse.rdf4j.query.QueryEvaluationException.class, queue::take);
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(queue.stopped());
        } finally {
            Thread.interrupted();
        }
    }
}
