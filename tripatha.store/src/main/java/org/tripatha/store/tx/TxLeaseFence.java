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
package org.tripatha.store.tx;

/**
 * Thread-scoped fencing guard for active transactional commits and crash-recovery replays.
 *
 * <p>Installed by {@link TxCoordinator#commit} and {@link TxJournal#recoverEntry} around batch
 * application so that {@code RyaStoreDAO} and backend writers/deleters automatically stop before
 * writing if the transaction's commit lease was lost or expired (for example after a long GC pause
 * or network partition). Non-transactional writes see {@code null} in the {@link ThreadLocal} and
 * incur negligible overhead.
 */
public final class TxLeaseFence {
    private static final ThreadLocal<TxLockManager.HeldLeases> ACTIVE = new ThreadLocal<>();

    private TxLeaseFence() {
    }

    /** Attaches {@code held} as the active lease fence on the current thread until closed. */
    public static Guard attach(final TxLockManager.HeldLeases held) {
        final TxLockManager.HeldLeases previous = ACTIVE.get();
        ACTIVE.set(held);
        return () -> {
            if (previous == null) {
                ACTIVE.remove();
            } else {
                ACTIVE.set(previous);
            }
        };
    }

    /** Returns the active {@link TxLockManager.HeldLeases} on this thread, or {@code null}. */
    public static TxLockManager.HeldLeases current() {
        return ACTIVE.get();
    }

    /**
     * Fast in-memory check (no store I/O): throws {@link TxConflictException} if the current
     * thread's transaction lease has been marked lost or passed its expiry timestamp.
     */
    public static void checkFast() {
        final TxLockManager.HeldLeases held = ACTIVE.get();
        if (held != null) {
            held.assertFast();
        }
    }

    /**
     * Full store-backed fencing check before a flush, batch delete, or graph drop: verifies the
     * lease has not expired and is still owned in {@code <prefix>txlog}, throwing
     * {@link TxConflictException} if lost or stolen.
     */
    public static void checkBeforeWrite() {
        final TxLockManager.HeldLeases held = ACTIVE.get();
        if (held != null) {
            held.assertHeld();
        }
    }

    /** Auto-closeable scope handle that does not throw checked exceptions. */
    @FunctionalInterface
    public interface Guard extends AutoCloseable {
        @Override
        void close();
    }
}
