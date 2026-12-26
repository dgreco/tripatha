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

import java.io.PrintStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;

import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.Stores;
import org.tripatha.store.spi.TableAdmin;

/**
 * Offline RocksDB store maintenance subcommands ({@code tripatha backup ...} and
 * {@code tripatha compact ...}) using only the backend-agnostic {@link Store} SPI.
 */
final class StoreAdminCli {
    private static final String[] TABLE_SUFFIXES = {
            "spo", "po", "osp", "eval", "graphs", "ns", "entity", "text", "textcount", "geo", "txlog"
    };

    private StoreAdminCli() {
    }

    static int runBackup(final String[] args, final PrintStream out, final PrintStream err) {
        Path rocksdbPath = null;
        Path target = null;
        for (int i = 0; i < args.length; i++) {
            final String arg = args[i];
            if ("-h".equals(arg) || "--help".equals(arg)) {
                out.println("Usage: tripatha backup --rocksdb-path DIR --to TARGET_DIR");
                return 0;
            }
            if (("--rocksdb-path".equals(arg) || "--path".equals(arg)) && i + 1 < args.length) {
                rocksdbPath = Path.of(args[++i]);
            } else if (arg.startsWith("--rocksdb-path=")) {
                rocksdbPath = Path.of(arg.substring("--rocksdb-path=".length()));
            } else if (arg.startsWith("--path=")) {
                rocksdbPath = Path.of(arg.substring("--path=".length()));
            } else if (("--to".equals(arg) || "--target".equals(arg)) && i + 1 < args.length) {
                target = Path.of(args[++i]);
            } else if (arg.startsWith("--to=")) {
                target = Path.of(arg.substring("--to=".length()));
            } else if (arg.startsWith("--target=")) {
                target = Path.of(arg.substring("--target=".length()));
            } else {
                err.println("Error: unknown option: " + arg);
                return 2;
            }
        }
        if (rocksdbPath == null || target == null) {
            err.println("Error: --rocksdb-path and --to are required");
            err.println("Usage: tripatha backup --rocksdb-path DIR --to TARGET_DIR");
            return 2;
        }
        final Properties settings = new Properties();
        settings.setProperty("rocksdb.path", rocksdbPath.toString());
        final long t0 = System.nanoTime();
        try (Store store = Stores.open("rocksdb", settings)) {
            if (!store.checkpoint(target)) {
                err.println("Error: backend does not support checkpoints");
                return 1;
            }
            out.printf(Locale.ROOT, "Created checkpoint at %s in %.2f s.%n",
                    target.toAbsolutePath(), (System.nanoTime() - t0) / 1e9);
            return 0;
        } catch (final Exception e) {
            err.println("Error: backup failed: " + e.getMessage());
            return 1;
        }
    }

    static int runCompact(final String[] args, final PrintStream out, final PrintStream err) {
        Path rocksdbPath = null;
        String prefix = "tripatha_";
        for (int i = 0; i < args.length; i++) {
            final String arg = args[i];
            if ("-h".equals(arg) || "--help".equals(arg)) {
                out.println("Usage: tripatha compact --rocksdb-path DIR [--table-prefix tripatha_]");
                return 0;
            }
            if (("--rocksdb-path".equals(arg) || "--path".equals(arg)) && i + 1 < args.length) {
                rocksdbPath = Path.of(args[++i]);
            } else if (arg.startsWith("--rocksdb-path=")) {
                rocksdbPath = Path.of(arg.substring("--rocksdb-path=".length()));
            } else if (arg.startsWith("--path=")) {
                rocksdbPath = Path.of(arg.substring("--path=".length()));
            } else if ("--table-prefix".equals(arg) && i + 1 < args.length) {
                prefix = args[++i];
            } else if (arg.startsWith("--table-prefix=")) {
                prefix = arg.substring("--table-prefix=".length());
            } else {
                err.println("Error: unknown option: " + arg);
                return 2;
            }
        }
        if (rocksdbPath == null) {
            err.println("Error: --rocksdb-path is required");
            err.println("Usage: tripatha compact --rocksdb-path DIR [--table-prefix tripatha_]");
            return 2;
        }
        final Properties settings = new Properties();
        settings.setProperty("rocksdb.path", rocksdbPath.toString());
        final long t0 = System.nanoTime();
        try (Store store = Stores.open("rocksdb", settings)) {
            final TableAdmin admin = store.tables();
            final List<String> compacted = new ArrayList<>();
            for (final String suffix : TABLE_SUFFIXES) {
                final String table = prefix + suffix;
                if (admin.exists(table)) {
                    admin.compact(table, true);
                    compacted.add(table);
                }
            }
            out.printf(Locale.ROOT, "Compacted %d table(s) (%s) in %.2f s.%n",
                    compacted.size(), String.join(", ", compacted), (System.nanoTime() - t0) / 1e9);
            return 0;
        } catch (final Exception e) {
            err.println("Error: compact failed: " + e.getMessage());
            return 1;
        }
    }
}
