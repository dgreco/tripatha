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
package org.tripatha.rdftriplestore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.ref.Reference;
import java.util.NoSuchElementException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.eclipse.rdf4j.common.iteration.AbstractCloseableIteration;
import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.sail.SailException;
import org.junit.jupiter.api.Test;
import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.api.persist.RyaDAO;
import org.tripatha.rdftriplestore.namespace.NamespaceManager;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Verifies cross-thread iteration close semantics on {@link RdfCloudTripleStoreConnection}:
 * RDF4J's {@code TimeLimitIteration} closes iterations from a timer thread while the query thread
 * may close the same iteration and then close the connection immediately afterward.
 */
class RdfCloudTripleStoreConnectionCloseTest {
    @SuppressWarnings("unchecked")
    private static RdfCloudTripleStoreConnection<StoreRdfConfiguration> newConnection() {
        final RyaDAO<StoreRdfConfiguration> dao = mock(RyaDAO.class);
        when(dao.isInitialized()).thenReturn(true);
        final RdfCloudTripleStore<StoreRdfConfiguration> store = mock(RdfCloudTripleStore.class);
        when(store.getRyaDAO()).thenReturn(dao);
        when(store.getNamespaceManager()).thenReturn(mock(NamespaceManager.class));
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        return new RdfCloudTripleStoreConnection<>(store, conf);
    }

    @Test
    void connectionCloseWaitsForInFlightCrossThreadIterationClose() throws Exception {
        final RdfCloudTripleStoreConnection<StoreRdfConfiguration> conn = newConnection();
        final CountDownLatch insideClose = new CountDownLatch(1);
        final CountDownLatch finishClose = new CountDownLatch(1);
        final AtomicInteger closes = new AtomicInteger();

        final CloseableIteration<String> registered = conn.registerIteration(new AbstractCloseableIteration<>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public String next() {
                throw new NoSuchElementException();
            }

            @Override
            protected void handleClose() {
                closes.incrementAndGet();
                insideClose.countDown();
                try {
                    assertTrue(finishClose.await(10, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        final Thread timer = new Thread(registered::close, "fake-timer");
        timer.start();
        assertTrue(insideClose.await(5, TimeUnit.SECONDS));

        // Release the slow close after 120 ms — well past AbstractSailConnection's 10×1 ms wait loop.
        final Thread releaser = new Thread(() -> {
            try {
                Thread.sleep(120);
            } catch (final InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            finishClose.countDown();
        }, "release-close");
        releaser.start();

        // Must wait for the in-flight close instead of throwing "Connection closed before all iterations were closed."
        conn.close();
        timer.join(5_000);
        releaser.join(5_000);
        assertEquals(1, closes.get());
    }

    @Test
    void concurrentClosesOnlyCloseWrappedIterationOnce() throws Exception {
        for (int round = 0; round < 50; round++) {
            final RdfCloudTripleStoreConnection<StoreRdfConfiguration> conn = newConnection();
            final AtomicInteger closes = new AtomicInteger();
            final CloseableIteration<String> registered = conn.registerIteration(new AbstractCloseableIteration<>() {
                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public String next() {
                    throw new NoSuchElementException();
                }

                @Override
                protected void handleClose() {
                    closes.incrementAndGet();
                }
            });

            final CountDownLatch start = new CountDownLatch(1);
            final Thread other = new Thread(() -> {
                try {
                    start.await(5, TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                registered.close();
            }, "concurrent-closer");
            other.start();
            start.countDown();
            registered.close();
            other.join(5_000);

            assertEquals(1, closes.get(), "round " + round);
            conn.close();
        }
    }

    @Test
    void genuinelyUnclosedIterationStillFailsOnConnectionClose() {
        final RdfCloudTripleStoreConnection<StoreRdfConfiguration> conn = newConnection();
        final CloseableIteration<String> leaked = conn.registerIteration(new AbstractCloseableIteration<String>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public String next() {
                throw new NoSuchElementException();
            }

            @Override
            protected void handleClose() {
            }
        });
        try {
            assertThrows(SailException.class, conn::close);
        } finally {
            leaked.close();
            Reference.reachabilityFence(leaked);
        }
    }
}
