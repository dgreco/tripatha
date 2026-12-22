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
package org.tripatha.rocksdb;

import org.rocksdb.Snapshot;
import org.tripatha.store.spi.StoreSnapshot;

/**
 * Reference-counted handle around a native RocksDB {@link Snapshot} for Level 4a Snapshot
 * Isolation. Starts with 1 reference owned by the transaction; scanners borrowing it call
 * {@link #retain()} and {@link #release()} so the native snapshot is never freed while an active
 * iterator still references it.
 */
final class RocksSnapshot implements StoreSnapshot {
    private final RocksDatabase database;
    private final Snapshot snapshot;
    /** The snapshot this one shares, or {@code null} when it has its own. */
    private final RocksSnapshot shared;
    private int refs = 1;
    private boolean ownerClosed;

    RocksSnapshot(final RocksDatabase database) {
        this.database = database;
        database.retain();
        this.snapshot = database.db().getSnapshot();
        this.shared = null;
    }

    /** Another handle on an open snapshot, closed on its own. */
    RocksSnapshot(final RocksSnapshot shared) {
        if (!shared.retain()) {
            throw new IllegalStateException("The snapshot is closed");
        }
        this.database = shared.database;
        database.retain();
        this.snapshot = shared.snapshot;
        this.shared = shared;
    }

    Snapshot snapshot() {
        return snapshot;
    }

    boolean belongsTo(final RocksDatabase db) {
        return this.database == db;
    }

    /** Borrows this snapshot for a scanner; returns {@code false} if already released. */
    synchronized boolean retain() {
        if (refs <= 0) {
            return false;
        }
        refs++;
        return true;
    }

    /** Returns a borrowed reference; releases the native snapshot when the last reference drops. */
    synchronized void release() {
        if (refs <= 0) {
            return;
        }
        if (--refs == 0) {
            if (shared != null) {
                shared.release();
            } else {
                database.db().releaseSnapshot(snapshot);
                snapshot.close();
            }
            database.release();
        }
    }

    /** Drops the owner's reference (idempotent). */
    @Override
    public synchronized void close() {
        if (ownerClosed) {
            return;
        }
        ownerClosed = true;
        release();
    }
}
