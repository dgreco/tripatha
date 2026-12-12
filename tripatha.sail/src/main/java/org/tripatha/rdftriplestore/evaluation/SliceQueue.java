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
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.eclipse.rdf4j.query.QueryEvaluationException;

/**
 * Bounded chunks from one or more slice workers to one query thread. Each worker finishes with
 * an empty chunk. Cancellation and failure wake an idle reader even if no worker ever started.
 */
final class SliceQueue<T> {
    private final ArrayBlockingQueue<List<T>> chunks;
    private volatile boolean stopped;
    private Throwable failure;
    // Owned by the consumer.
    private int remaining;
    private List<T> chunk = List.of();
    private int index;

    SliceQueue(final int capacity, final int workers) {
        chunks = new ArrayBlockingQueue<>(capacity);
        remaining = workers;
    }

    boolean stopped() {
        return stopped;
    }

    void put(final List<T> batch) {
        try {
            while (!stopped && !chunks.offer(batch, 50, TimeUnit.MILLISECONDS)) {
                // A full queue must not keep a producer alive after the query closes.
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(new QueryEvaluationException("Slice worker interrupted", e));
        }
    }

    void finish() {
        put(List.of());
    }

    void cancel() {
        stop(null);
    }

    void fail(final Throwable cause) {
        stop(cause);
    }

    private synchronized void stop(final Throwable cause) {
        if (!stopped) {
            failure = cause;
            stopped = true;
            chunks.clear();
            // A racing producer may already have filled the queue, also waking the reader.
            chunks.offer(List.of());
        }
    }

    /** Returns null only on cancellation or after the last worker finishes. */
    T take() {
        while (!stopped) {
            if (index < chunk.size()) {
                return chunk.get(index++);
            }
            if (remaining == 0) {
                return null;
            }
            try {
                chunk = chunks.take();
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                cancel();
                throw new QueryEvaluationException("Interrupted waiting for a slice", e);
            }
            index = 0;
            if (chunk.isEmpty()) {
                remaining--;
            }
        }
        if (failure instanceof RuntimeException e) {
            throw e;
        }
        if (failure instanceof Error e) {
            throw e;
        }
        if (failure != null) {
            throw new QueryEvaluationException(failure);
        }
        return null;
    }
}
