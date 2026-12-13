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
package org.tripatha.sparql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

class TraceChannelTest {
    @Test
    void lateSubscriberReceivesStatusEvenAfterOverflow() throws Exception {
        final TraceChannel channel = new TraceChannel();
        for (int i = 0; i < TraceChannel.BUFFER + 3; i++) {
            channel.publish("note", i / 2);
        }
        channel.finish("ok");
        final CountDownLatch complete = new CountDownLatch(1);
        final List<Object> events = new ArrayList<>();
        channel.attach(new SseEmitter() {
            @Override
            public void send(final SseEventBuilder event) {
                event.build().stream().map(item -> item.getData())
                        .filter(data -> !(data instanceof String)).forEach(events::add);
            }

            @Override
            public void complete() {
                complete.countDown();
            }
        });
        assertTrue(complete.await(5, TimeUnit.SECONDS));
        assertEquals(TraceChannel.BUFFER + 1, events.size());
        for (int i = 0; i < TraceChannel.BUFFER; i++) {
            assertEquals(i / 2, events.get(i), "even identical events have their own frames");
        }
        assertEquals(Map.of("status", "ok", "dropped", 3L), events.getLast());
    }

    @Test
    void blockedSendDoesNotBlockPublishingOrFinishing() throws Exception {
        final TraceChannel channel = new TraceChannel();
        final CountDownLatch sending = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);
        final CountDownLatch complete = new CountDownLatch(1);
        final List<Object> events = new ArrayList<>();
        channel.attach(new SseEmitter() {
            @Override
            public void send(final SseEventBuilder event) {
                sending.countDown();
                try {
                    assertTrue(resume.await(10, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    throw new AssertionError(e);
                }
                event.build().stream().map(item -> item.getData())
                        .filter(data -> !(data instanceof String)).forEach(events::add);
            }

            @Override
            public void complete() {
                complete.countDown();
            }
        });
        try {
            final FutureTask<Void> query = new FutureTask<>(() -> {
                channel.publish("note", 1);
                assertTrue(sending.await(5, TimeUnit.SECONDS));
                channel.publish("note", 2);
                channel.finish("timeout");
                return null;
            });
            Thread.startVirtualThread(query);
            query.get(5, TimeUnit.SECONDS);
        } finally {
            resume.countDown();
        }
        assertTrue(complete.await(5, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2, Map.of("status", "timeout", "dropped", 0L)), events);
    }
}
