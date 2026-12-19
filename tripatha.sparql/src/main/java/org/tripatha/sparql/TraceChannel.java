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

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Map;

import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * A request and its trace stream may arrive in either order. The query only enqueues data.
 * A single virtual thread owns the connected stream and performs all sends outside the monitor.
 */
final class TraceChannel {
    /** Pending data events per stream. The terminal event has its own slot. */
    static final int BUFFER = 5000;

    private final ArrayDeque<SseEmitter.SseEventBuilder> buffer = new ArrayDeque<>();
    private final long createdNanos = System.nanoTime();
    private boolean attached;
    private boolean requested;
    private boolean finished;
    private boolean readerGone;
    private boolean cancelled;
    private Runnable cancelHook;
    private long finishedNanos;
    private long dropped;

    synchronized boolean claimRequest() {
        if (requested || finished || readerGone) {
            return false;
        }
        requested = true;
        return true;
    }

    synchronized boolean attach(final SseEmitter reader) {
        if (attached || readerGone) {
            return false;
        }
        attached = true;
        Thread.ofVirtual().name("tripatha-trace-reader").start(() -> deliver(reader));
        return true;
    }

    synchronized void publish(final String name, final Object data) {
        if (finished || readerGone) {
            return;
        }
        if (buffer.size() >= BUFFER) {
            dropped++;
            return;
        }
        enqueue(name, data);
    }

    private void enqueue(final String name, final Object data) {
        buffer.add(SseEmitter.event().name(name).data(data, MediaType.APPLICATION_JSON));
        notifyAll();
    }

    /** Registers a hook invoked when a client cancels this running request; runs immediately if already cancelled. */
    void setCancelHook(final Runnable hook) {
        final boolean runNow;
        synchronized (this) {
            if (finished) {
                return;
            }
            this.cancelHook = hook;
            runNow = cancelled && hook != null;
        }
        if (runNow) {
            hook.run();
        }
    }

    /** Clears the cancellation hook once the request has completed. */
    synchronized void clearCancelHook() {
        this.cancelHook = null;
    }

    /** Cancels this request if still running; returns true if the request was active. */
    boolean cancel() {
        final Runnable hook;
        synchronized (this) {
            if (finished || !requested) {
                return false;
            }
            cancelled = true;
            hook = cancelHook;
        }
        if (hook != null) {
            hook.run();
        }
        return true;
    }

    synchronized boolean isCancelled() {
        return cancelled;
    }

    synchronized void finish(final String status) {
        if (!finished) {
            finished = true;
            cancelHook = null;
            finishedNanos = System.nanoTime();
            if (!readerGone) {
                enqueue("end", Map.of("status", status, "dropped", dropped));
            }
        }
    }

    private synchronized SseEmitter.SseEventBuilder next() throws InterruptedException {
        while (buffer.isEmpty() && !finished && !readerGone) {
            wait();
        }
        return buffer.poll();
    }

    private void deliver(final SseEmitter reader) {
        try {
            SseEmitter.SseEventBuilder event;
            while ((event = next()) != null) {
                reader.send(event);
            }
            if (shouldComplete()) {
                reader.complete();
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (final IOException | IllegalStateException ignored) {
            // The servlet container handles disconnected clients.
        } finally {
            readerGone();
        }
    }

    private synchronized boolean shouldComplete() {
        return finished && !readerGone;
    }

    synchronized void readerGone() {
        readerGone = true;
        buffer.clear();
        notifyAll();
    }

    /** Expire only unmatched halves. An attached stream may still be draining its final events. */
    synchronized boolean expire(final long now, final long maxWaitNanos) {
        if (readerGone) {
            return true;
        }
        if (!requested && now - createdNanos > maxWaitNanos) {
            finish("no request");
            return true;
        }
        if (!attached && finished && now - finishedNanos > maxWaitNanos) {
            readerGone();
            return true;
        }
        return false;
    }
}
