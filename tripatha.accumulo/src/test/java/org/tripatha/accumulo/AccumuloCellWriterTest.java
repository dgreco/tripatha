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
package org.tripatha.accumulo;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.MultiTableBatchWriter;
import org.apache.accumulo.core.client.MutationsRejectedException;
import org.apache.accumulo.core.client.TimedOutException;
import org.apache.accumulo.core.data.Mutation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.TableWriter;

/** A writer whose Accumulo writer failed goes on with another, and no lost write is taken for stored. */
public class AccumuloCellWriterTest {
    private final Cluster cluster = new Cluster();
    private final AccumuloCellWriter writer = new AccumuloCellWriter(cluster::open);
    private final TableWriter table = writer.table("t");
    private final ExecutorService other = Executors.newSingleThreadExecutor();

    @AfterEach
    public void stop() {
        other.shutdownNow();
    }

    @Test
    public void writesGoOnAfterAFailedFlush() {
        table.write(row("a"));
        cluster.down = true;
        assertThrows(RyaDAOException.class, writer::flush);
        cluster.down = false;

        table.write(row("b"));
        writer.flush();
        assertEquals(List.of("b"), cluster.stored);
        assertEquals(2, cluster.opened);
        assertEquals(1, cluster.closed);
        assertDoesNotThrow(writer::close);
    }

    @Test
    public void writesGoOnAfterAFailedWrite() {
        table.write(row("a"));
        cluster.down = true;
        cluster.sendInBackground();
        assertThrows(RyaDAOException.class, () -> table.write(row("b")));
        cluster.down = false;

        table.write(row("c"));
        writer.flush();
        assertEquals(List.of("c"), cluster.stored);
    }

    @Test
    public void aThreadWhoseWritesWereLostIsToldOnceByItsNextFlush() throws Exception {
        other.submit(() -> table.write(row("other"))).get();
        cluster.down = true;
        assertThrows(RyaDAOException.class, writer::flush);
        cluster.down = false;

        // This thread knows, and has written again: its flush is about its own writes.
        table.write(row("mine"));
        writer.flush();
        assertEquals(List.of("mine"), cluster.stored);

        final ExecutionException e = assertThrows(ExecutionException.class, () -> other.submit(writer::flush).get());
        assertEquals(RyaDAOException.class, e.getCause().getClass());
        other.submit(() -> {
            table.write(row("again"));
            writer.flush();
        }).get();
        assertEquals(List.of("mine", "again"), cluster.stored);
    }

    @Test
    public void aThreadWhoseWritesWereLostIsToldByItsNextWrite() throws Exception {
        other.submit(() -> table.write(row("other"))).get();
        cluster.down = true;
        assertThrows(RyaDAOException.class, writer::flush);
        cluster.down = false;
        final ExecutionException e = assertThrows(ExecutionException.class,
                () -> other.submit(() -> table.write(row("more"))).get());
        assertEquals(RyaDAOException.class, e.getCause().getClass());
    }

    @Test
    public void aFlushOnBehalfOfOthersFailsWhileALossIsUntold() throws Exception {
        other.submit(() -> table.write(row("other"))).get();
        cluster.down = true;
        assertThrows(RyaDAOException.class, writer::flush);
        cluster.down = false;
        assertThrows(RyaDAOException.class, writer::flush);
        assertThrows(RyaDAOException.class, writer::close);
    }

    @Test
    public void aClosedWriterStaysClosed() {
        writer.close();
        assertThrows(IllegalStateException.class, () -> table.write(row("a")));
        assertThrows(IllegalStateException.class, writer::flush);
        assertEquals(1, cluster.opened);
    }

    private static RowMutation row(final String row) {
        return new RowMutation(row.getBytes(StandardCharsets.UTF_8)).put(new byte[0], new byte[0], new byte[0], new byte[0]);
    }

    /** Hands out writers that, as Accumulo's do, fail for good once a write could not be sent. */
    private static final class Cluster {
        private final List<String> stored = new ArrayList<>();
        private final List<String> buffered = new ArrayList<>();
        private boolean down;
        private boolean failed;
        private int opened;
        private int closed;

        MultiTableBatchWriter open() {
            opened++;
            failed = false;
            buffered.clear();
            final BatchWriter table = (BatchWriter) Proxy.newProxyInstance(BatchWriter.class.getClassLoader(),
                    new Class<?>[] {BatchWriter.class}, (proxy, method, args) -> {
                        check();
                        buffered.add(new String(((Mutation) args[0]).getRow(), StandardCharsets.UTF_8));
                        return null;
                    });
            return (MultiTableBatchWriter) Proxy.newProxyInstance(MultiTableBatchWriter.class.getClassLoader(),
                    new Class<?>[] {MultiTableBatchWriter.class}, (proxy, method, args) -> {
                        switch (method.getName()) {
                            case "getBatchWriter" -> {
                                return table;
                            }
                            case "flush" -> {
                                sendInBackground();
                                check();
                            }
                            case "close" -> {
                                closed++;
                                sendInBackground();
                                check();
                            }
                            default -> throw new UnsupportedOperationException(method.getName());
                        }
                        return null;
                    });
        }

        void sendInBackground() {
            if (down && !buffered.isEmpty()) {
                failed = true;
            } else if (!failed) {
                stored.addAll(buffered);
                buffered.clear();
            }
        }

        private void check() throws MutationsRejectedException {
            if (failed) {
                throw new MutationsRejectedException((AccumuloClient) null, List.of(), Map.of(), List.of(), 1,
                        new TimedOutException("Failed to obtain metadata"));
            }
        }
    }
}
