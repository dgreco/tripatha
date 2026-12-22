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
package org.tripatha.store.spi;

/**
 * Buffers writes to any number of tables, and sends them together. Not thread-safe.
 */
public interface CellWriter extends AutoCloseable {

    /** The writer of one table (the same object every time for a table). */
    TableWriter table(String table);

    /** Sends every buffered write, of every table, and waits until they are written. */
    void flush();

    /**
     * Drops any locally buffered, unflushed writes (for example when a transactional apply aborts
     * after losing its commit lease). Backends that stream directly may leave this a no-op.
     */
    default void discard() {
    }

    /**
     * Starts a commit that readers see all of, or nothing of, and that a crash leaves whole or
     * absent. Writes buffered before it are flushed first. Until {@link #endAtomic()} or
     * {@link #discard()}, {@link #flush()} does nothing.
     *
     * @param readsOwnWrites whether a delete of this commit may concern a cell written earlier in it
     * @return {@code false} when the backend can't: writes then go on as before
     */
    default boolean beginAtomic(final boolean readsOwnWrites) {
        return false;
    }

    /** Stores the writes since {@link #beginAtomic} as one. */
    default void endAtomic() {
        flush();
    }

    /**
     * {@link Store#deleteVisibleReturningMaxTimestamp} as part of the commit {@link #beginAtomic}
     * started, returning the highest timestamp of any deleted cell (or {@link Long#MIN_VALUE} if
     * none were deleted).
     */
    default long deleteVisible(final String table, final java.util.Collection<KeyRange> ranges, final ScanSpec spec) {
        throw new UnsupportedOperationException("No atomic commit is open");
    }

    /** Flushes, then releases the writer. */
    @Override
    void close();
}
