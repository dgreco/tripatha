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
package org.tripatha.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.hbase.TableNotFoundException;
import org.apache.hadoop.hbase.regionserver.LeaseException;
import org.junit.jupiter.api.Test;
import org.tripatha.api.persist.RyaDAOException;

/** Verifies {@link HBaseStore#retrying}, which {@link HBaseStore#regions} looks regions up with. */
public class HBaseRegionLookupRetryTest {

    /** What a region lookup fails with right after a region server is killed: the client doesn't retry it. */
    private static IOException leaseLost() {
        return new LeaseException("lease '1' does not exist");
    }

    @Test
    public void aLookupThatFailsIsTriedAgain() {
        final AtomicInteger calls = new AtomicInteger();
        final String result = HBaseStore.retrying(() -> {
            if (calls.incrementAndGet() < 3) {
                throw leaseLost();
            }
            return "regions";
        }, 5, 1);
        assertEquals("regions", result);
        assertEquals(3, calls.get());
    }

    @Test
    public void theLastFailureIsThrownWhenEveryTryFails() {
        final AtomicInteger calls = new AtomicInteger();
        final IOException last = leaseLost();
        final RyaDAOException e = assertThrows(RyaDAOException.class, () -> HBaseStore.retrying(() -> {
            throw calls.incrementAndGet() == 4 ? last : leaseLost();
        }, 4, 1));
        assertSame(last, e.getCause());
        assertEquals(4, calls.get());
    }

    @Test
    public void aMissingTableIsNotTriedAgain() {
        final AtomicInteger calls = new AtomicInteger();
        assertThrows(RyaDAOException.class, () -> HBaseStore.retrying(() -> {
            calls.incrementAndGet();
            throw new TableNotFoundException("t");
        }, 5, 1));
        assertEquals(1, calls.get());
    }

    @Test
    public void anInterruptedThreadStopsWaiting() {
        final AtomicInteger calls = new AtomicInteger();
        Thread.currentThread().interrupt();
        try {
            assertThrows(RyaDAOException.class, () -> HBaseStore.retrying(() -> {
                calls.incrementAndGet();
                throw leaseLost();
            }, 5, 60_000));
            assertEquals(1, calls.get());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }
}
