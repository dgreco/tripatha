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

import java.nio.file.Path;
import java.util.Properties;

import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.StoreProvider;

/**
 * Opens {@link RocksStore}s. Settings:
 * <ul>
 *   <li>{@value #PATH}: the directory of the database, created if it doesn't exist.</li>
 *   <li>{@value #BLOCK_CACHE_MB}: optional shared off-heap LRU block cache size in MiB (positive
 *       integer; unset or empty uses the default 32–256 MiB auto-sized cache).</li>
 * </ul>
 */
public final class RocksStoreProvider implements StoreProvider {
    /** The directory of the database. */
    public static final String PATH = "rocksdb.path";
    /** Optional shared off-heap LRU block cache size in MiB. */
    public static final String BLOCK_CACHE_MB = "rocksdb.block-cache-mb";

    @Override
    public String id() {
        return RocksStore.ID;
    }

    @Override
    public Store open(final Properties settings) {
        final String path = settings.getProperty(PATH, "").trim();
        if (path.isEmpty()) {
            throw new IllegalArgumentException("The RocksDB backend needs the directory of its database (" + PATH + ")");
        }
        long blockCacheBytes = 0L;
        final String rawCache = settings.getProperty(BLOCK_CACHE_MB, "").trim();
        if (!rawCache.isEmpty()) {
            final long mb;
            try {
                mb = Long.parseLong(rawCache);
            } catch (final NumberFormatException e) {
                throw new IllegalArgumentException(BLOCK_CACHE_MB + " must be a positive integer (MiB): " + rawCache, e);
            }
            if (mb <= 0L || mb > Long.MAX_VALUE / (1024L * 1024L)) {
                throw new IllegalArgumentException(BLOCK_CACHE_MB + " must be a positive integer (MiB): " + rawCache);
            }
            blockCacheBytes = mb * 1024L * 1024L;
        }
        return RocksStore.open(Path.of(path), blockCacheBytes);
    }
}
