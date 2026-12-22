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
package org.tripatha.store;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;

import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.CellWriter;

/**
 * Who must be told that buffered writes were lost. Threads can share a {@link CellWriter}, and when
 * its buffer can't be sent, only one of them sees the failure. Every other thread with writes in the
 * buffer gets the exception from its next write or flush, so none takes a lost write for a stored
 * one. A thread without any is not troubled by it.
 *
 * <p>Not thread-safe: the writer guards it.
 */
public final class LostWrites {
    /** The threads with writes that no flush has confirmed yet. */
    private final Set<Thread> unconfirmed = new HashSet<>();
    /** The threads whose writes were lost in a failure that another thread saw, until they are told. */
    private final Map<Thread, Exception> untold = new WeakHashMap<>();

    /**
     * Call before the current thread buffers a write.
     *
     * @throws RyaDAOException if earlier writes of this thread were lost; it is told once
     */
    public void beforeWrite() {
        tell();
        unconfirmed.add(Thread.currentThread());
    }

    /**
     * Call before the current thread flushes. A thread that wrote nothing may flush for others, so it
     * isn't told that all is written while a loss is untold.
     *
     * @throws RyaDAOException if writes that this flush answers for were lost
     */
    public void beforeFlush() {
        tell();
        if (!unconfirmed.contains(Thread.currentThread())) {
            throwUntold();
        }
    }

    /** Every buffered write is stored. */
    public void confirmed() {
        unconfirmed.clear();
    }

    /** The buffered writes are lost. The caller passes {@code cause} on to the current thread. */
    public void lost(final Exception cause) {
        for (final Thread thread : unconfirmed) {
            untold.put(thread, cause);
        }
        untold.remove(Thread.currentThread());
        unconfirmed.clear();
    }

    /** @throws RyaDAOException if any thread has not been told of its loss */
    public void throwUntold() {
        if (!untold.isEmpty()) {
            throw new RyaDAOException(untold.values().iterator().next());
        }
    }

    private void tell() {
        final Exception loss = untold.remove(Thread.currentThread());
        if (loss != null) {
            throw new RyaDAOException(loss);
        }
    }
}
