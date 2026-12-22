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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.BufferedMutator;
import org.apache.hadoop.hbase.client.BufferedMutatorParams;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.RetriesExhaustedWithDetailsException;
import org.junit.jupiter.api.Test;
import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.TableWriter;
import org.tripatha.store.spi.WriterOptions;

/** {@link HBaseCellWriter} has no periodic flushes that can drop mutations, and a failure stays with its writes. */
public class HBaseCellWriterTest {

    @Test
    public void paramsDisablesPeriodicFlushAndAttachesListener() {
        final AtomicReference<RetriesExhaustedWithDetailsException> err = new AtomicReference<>();
        final BufferedMutatorParams p = HBaseCellWriter.params(TableName.valueOf("t"), WriterOptions.DEFAULT, err);
        assertTrue(p.getWriteBufferPeriodicFlushTimeoutMs() <= 0,
                "periodic flush must be disabled, was " + p.getWriteBufferPeriodicFlushTimeoutMs());
        assertEquals(HBaseCellWriter.perTableWriteBufferSize(WriterOptions.DEFAULT), p.getWriteBufferSize());
        assertEquals(WriterOptions.DEFAULT.maxMemoryBytes() / HBaseCellWriter.PER_TABLE_BUFFER_DIVISOR, p.getWriteBufferSize());
        assertNotNull(p.getListener());
    }

    @Test
    public void aFailureIsNotReportedToTheNextWriter() {
        final Tables hbase = new Tables();
        final HBaseCellWriter writer = hbase.writer();
        final TableWriter spo = writer.table("spo");
        final TableWriter po = writer.table("po");
        spo.write(row("a"));
        po.write(row("a"));
        hbase.down = "po";
        assertThrows(RyaDAOException.class, writer::flush);
        hbase.down = null;

        spo.write(row("b"));
        po.write(row("b"));
        writer.flush();
        assertEquals(List.of("a", "b"), hbase.stored("spo"));
        assertEquals(List.of("b"), hbase.stored("po"));
        writer.close();
    }

    @Test
    public void whatAFailedWriteLeftBufferedIsNotSentLater() {
        final Tables hbase = new Tables();
        final HBaseCellWriter writer = hbase.writer();
        final TableWriter spo = writer.table("spo");
        final TableWriter po = writer.table("po");
        spo.write(row("a"));
        hbase.down = "po";
        hbase.sendAtOnce = true;
        assertThrows(RyaDAOException.class, () -> po.write(row("a")));
        hbase.down = null;
        hbase.sendAtOnce = false;

        spo.write(row("b"));
        writer.flush();
        assertEquals(List.of("b"), hbase.stored("spo"));
        assertEquals(List.of(), hbase.stored("po"));
    }

    @Test
    public void aThreadWhoseWritesWereLostIsTold() throws Exception {
        final Tables hbase = new Tables();
        final HBaseCellWriter writer = hbase.writer();
        final TableWriter po = writer.table("po");
        final ExecutorService other = Executors.newSingleThreadExecutor();
        try {
            other.submit(() -> po.write(row("other"))).get();
            hbase.down = "po";
            assertThrows(RyaDAOException.class, writer::flush);
            hbase.down = null;

            po.write(row("mine"));
            writer.flush();
            final ExecutionException e = assertThrows(ExecutionException.class, () -> other.submit(writer::flush).get());
            assertEquals(RyaDAOException.class, e.getCause().getClass());
            other.submit(writer::flush).get();
            assertEquals(List.of("mine"), hbase.stored("po"));
        } finally {
            other.shutdownNow();
        }
    }

    private static RowMutation row(final String row) {
        return new RowMutation(row.getBytes(StandardCharsets.UTF_8)).put(new byte[0], new byte[0], new byte[0], new byte[0]);
    }

    /** Tables whose mutators, as HBase's do, drop what they could not send and tell the listener too. */
    private static final class Tables {
        private final List<String> stored = new ArrayList<>();
        private volatile String down;
        private volatile boolean sendAtOnce;

        HBaseCellWriter writer() {
            return new HBaseCellWriter(null, WriterOptions.DEFAULT, this::open);
        }

        synchronized List<String> stored(final String table) {
            return stored.stream().filter(s -> s.startsWith(table + ":")).map(s -> s.substring(table.length() + 1)).toList();
        }

        private BufferedMutator open(final BufferedMutatorParams params) {
            final String table = params.getTableName().getNameAsString();
            final List<String> buffered = new ArrayList<>();
            return (BufferedMutator) Proxy.newProxyInstance(BufferedMutator.class.getClassLoader(),
                    new Class<?>[] {BufferedMutator.class}, (proxy, method, args) -> {
                        switch (method.getName()) {
                            case "mutate" -> {
                                for (final Object m : (List<?>) args[0]) {
                                    buffered.add(table + ":" + new String(HBaseCodec.ryaRow(((Mutation) m).getRow()), StandardCharsets.UTF_8));
                                }
                                if (sendAtOnce) {
                                    send(params, (BufferedMutator) proxy, table, buffered);
                                }
                            }
                            case "flush", "close" -> send(params, (BufferedMutator) proxy, table, buffered);
                            default -> throw new UnsupportedOperationException(method.getName());
                        }
                        return null;
                    });
        }

        private synchronized void send(final BufferedMutatorParams params, final BufferedMutator mutator, final String table,
                final List<String> buffered) throws IOException {
            if (buffered.isEmpty()) {
                return;
            }
            final List<String> rows = List.copyOf(buffered);
            buffered.clear();
            if (table.equals(down)) {
                params.getListener().onException(new RetriesExhaustedWithDetailsException(List.of(new IOException("down")),
                        List.of(new org.apache.hadoop.hbase.client.Put(new byte[] {1})), List.of("server")), mutator);
            }
            stored.addAll(rows);
        }
    }
}
