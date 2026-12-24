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
import java.io.PrintStream;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Properties;
import java.util.function.Function;

import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.RDFParseException;
import org.eclipse.rdf4j.rio.RDFParser;
import org.eclipse.rdf4j.rio.Rio;
import org.eclipse.rdf4j.rio.helpers.AbstractRDFHandler;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.resolver.RdfToRyaConversions;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.bulk.FastBulkFileLoader;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.Stores;

/**
 * Offline bulk-load subcommand ({@code tripatha bulk-load ...}) that writes N-Triples or N-Quads
 * (plain or {@code .gz}) directly into a local RocksDB store via {@link FastBulkFileLoader}
 * without starting Spring Boot or the HTTP server.
 */
final class BulkLoadCli {

    private BulkLoadCli() {
    }

    static int run(final String[] args, final PrintStream out, final PrintStream err) {
        final Options opts;
        try {
            opts = parse(args);
        } catch (final IllegalArgumentException e) {
            err.println("Error: " + e.getMessage());
            err.println(usage());
            return 2;
        }
        if (opts.help) {
            out.print(usage());
            return 0;
        }
        if (!Files.isRegularFile(opts.file)) {
            err.println("Error: input file not found: " + opts.file);
            return 2;
        }

        final Properties settings = new Properties();
        settings.setProperty("rocksdb.path", opts.rocksdbPath.toString());
        if (opts.blockCacheMb != null) {
            settings.setProperty("rocksdb.block-cache-mb", Integer.toString(opts.blockCacheMb));
        }

        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix(opts.tablePrefix);
        conf.setEntityIndex(opts.entityIndex);
        if (opts.entityShards != null) {
            conf.setEntityIndexShards(opts.entityShards);
        }
        conf.setMaintainStats(opts.stats);
        conf.setUseStats(opts.stats);
        conf.setFlush(false);

        final RyaIRI defaultGraph = opts.graph == null ? null
                : RdfToRyaConversions.convertResource(SimpleValueFactory.getInstance().createIRI(opts.graph));
        final RDFFormat format = detectFormat(opts.file, opts.format);

        try (Store store = Stores.open("rocksdb", settings)) {
            if (!(store instanceof FastBulkFileLoader loader)) {
                err.println("Error: the rocksdb store does not support FastBulkFileLoader");
                return 1;
            }
            final FastBulkFileLoader.Result stats = loader.bulkLoadFile(
                    conf, opts.file, defaultGraph, opts.forceGraph, opts.visibility,
                    opts.threads, opts.tempDir, opts.buckets, rioLineFallback(format));
            out.printf(Locale.ROOT,
                    "Loaded %,d statements in %.2f s (%,.0f statements/s; parse/partition=%.2fs, sort/sst=%.2fs, ingest=%.2fs).%n",
                    stats.statements(), stats.totalSeconds(), stats.statementsPerSecond(),
                    stats.parseAndPartitionSeconds(), stats.sortAndSstSeconds(), stats.ingestSeconds());
            return 0;
        } catch (final Exception e) {
            err.println("Error: bulk load failed: " + e.getMessage());
            return 1;
        }
    }

    static RDFFormat detectFormat(final Path file, final String explicit) {
        if (explicit != null && !explicit.isBlank()) {
            return switch (explicit.trim().toLowerCase(Locale.ROOT)) {
                case "nt", "ntriples", "n-triples" -> RDFFormat.NTRIPLES;
                case "nq", "nquads", "n-quads" -> RDFFormat.NQUADS;
                default -> throw new IllegalArgumentException(
                        "Unsupported --format '" + explicit + "' (use ntriples or nquads)");
            };
        }
        final String name = file.getFileName().toString().toLowerCase(Locale.ROOT);
        if (name.endsWith(".nq") || name.endsWith(".nq.gz")) {
            return RDFFormat.NQUADS;
        }
        return RDFFormat.NTRIPLES;
    }

    private static Function<String, RyaStatement> rioLineFallback(final RDFFormat format) {
        final ThreadLocal<RDFParser> parserLocal = ThreadLocal.withInitial(() -> Rio.createParser(format));
        return line -> {
            final RDFParser parser = parserLocal.get();
            final RyaStatement[] out = { null };
            parser.setRDFHandler(new AbstractRDFHandler() {
                @Override
                public void handleStatement(final Statement st) {
                    out[0] = RdfToRyaConversions.convertStatement(st);
                }
            });
            try {
                parser.parse(new StringReader(line), "");
            } catch (final RDFParseException e) {
                throw new IllegalArgumentException("Malformed " + format.getName() + " line: " + e.getMessage(), e);
            } catch (final IOException e) {
                throw new UncheckedIOException(e);
            }
            return out[0];
        };
    }

    static Options parse(final String[] args) {
        final Options opts = new Options();
        for (int i = 0; i < args.length; i++) {
            final String arg = args[i];
            if ("-h".equals(arg) || "--help".equals(arg)) {
                opts.help = true;
                return opts;
            }
            final String key;
            final String inlineVal;
            final int eq = arg.indexOf('=');
            if (arg.startsWith("--") && eq > 2) {
                key = arg.substring(0, eq);
                inlineVal = arg.substring(eq + 1);
            } else {
                key = arg;
                inlineVal = null;
            }
            switch (key) {
                case "--file" -> opts.file = Path.of(nextValue(key, inlineVal, args, ++i));
                case "--rocksdb-path", "--path" -> opts.rocksdbPath = Path.of(nextValue(key, inlineVal, args, ++i));
                case "--table-prefix" -> opts.tablePrefix = nextValue(key, inlineVal, args, ++i);
                case "--graph" -> opts.graph = nextValue(key, inlineVal, args, ++i);
                case "--format" -> opts.format = nextValue(key, inlineVal, args, ++i);
                case "--visibility" -> opts.visibility = nextValue(key, inlineVal, args, ++i);
                case "--temp-dir" -> opts.tempDir = Path.of(nextValue(key, inlineVal, args, ++i));
                case "--threads" -> opts.threads = parsePositiveInt(key, nextValue(key, inlineVal, args, ++i));
                case "--buckets" -> opts.buckets = parsePositiveInt(key, nextValue(key, inlineVal, args, ++i));
                case "--entity-shards" -> opts.entityShards = parsePositiveInt(key, nextValue(key, inlineVal, args, ++i));
                case "--block-cache-mb" -> opts.blockCacheMb = parsePositiveInt(key, nextValue(key, inlineVal, args, ++i));
                case "--entity-index" -> {
                    if (inlineVal != null) {
                        opts.entityIndex = parseBoolean(key, inlineVal);
                    } else {
                        opts.entityIndex = true;
                    }
                    continue;
                }
                case "--force-graph" -> {
                    if (inlineVal != null) {
                        opts.forceGraph = parseBoolean(key, inlineVal);
                    } else {
                        opts.forceGraph = true;
                    }
                    continue;
                }
                case "--stats" -> {
                    if (inlineVal != null) {
                        opts.stats = parseBoolean(key, inlineVal);
                    } else {
                        opts.stats = parseBoolean(key, nextValue(key, null, args, ++i));
                        continue;
                    }
                    continue;
                }
                default -> throw new IllegalArgumentException("Unknown option: " + arg);
            }
            if (inlineVal != null) {
                // Value was inline (--key=val), so undo the ++i increment.
                i--;
            }
        }
        if (opts.file == null) {
            throw new IllegalArgumentException("--file is required");
        }
        if (opts.rocksdbPath == null) {
            throw new IllegalArgumentException("--rocksdb-path is required");
        }
        return opts;
    }

    private static String nextValue(final String key, final String inlineVal, final String[] args, final int idx) {
        if (inlineVal != null) {
            if (inlineVal.isEmpty()) {
                throw new IllegalArgumentException(key + " requires a value");
            }
            return inlineVal;
        }
        if (idx >= args.length) {
            throw new IllegalArgumentException(key + " requires a value");
        }
        return args[idx];
    }

    private static int parsePositiveInt(final String key, final String raw) {
        final int v;
        try {
            v = Integer.parseInt(raw);
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be a positive integer: " + raw, e);
        }
        if (v <= 0) {
            throw new IllegalArgumentException(key + " must be a positive integer: " + raw);
        }
        return v;
    }

    private static boolean parseBoolean(final String key, final String raw) {
        if ("true".equalsIgnoreCase(raw)) {
            return true;
        }
        if ("false".equalsIgnoreCase(raw)) {
            return false;
        }
        throw new IllegalArgumentException(key + " must be true or false: " + raw);
    }

    static String usage() {
        return """
                Usage: tripatha bulk-load --file FILE.nt[.gz]|FILE.nq[.gz] --rocksdb-path DIR [options]

                Offline parallel SST bulk loader for local RocksDB stores (O56).
                The store directory must not be open in another process.

                Options:
                  --file PATH           Input N-Triples or N-Quads file (plain or .gz) [required]
                  --rocksdb-path DIR    Target RocksDB store directory (alias: --path) [required]
                  --table-prefix STR    Table prefix (default: tripatha_)
                  --entity-index        Build the entity index (default: false; accepts =true|false)
                  --entity-shards N     Entity index shard count (default: 16)
                  --stats BOOL          Maintain cardinality statistics & histograms (default: true)
                  --graph IRI           Default named graph IRI for triples without a graph
                  --force-graph         Override quad graphs in N-Quads with --graph
                  --visibility EXPR     Cell visibility expression applied to all loaded statements
                  --format FMT          Override input format: ntriples or nquads
                  --threads N           Worker threads (default: auto, up to 12)
                  --buckets N           Range-partition buckets per table (default: auto 64–512)
                  --temp-dir DIR        Parent directory for temporary sort/SST files (default: store dir)
                  --block-cache-mb N    RocksDB off-heap LRU block cache in MiB (default: auto 32–256)
                  -h, --help            Show this help message
                """;
    }

    static final class Options {
        boolean help;
        Path file;
        Path rocksdbPath;
        String tablePrefix = "tripatha_";
        String graph;
        boolean forceGraph;
        String format;
        String visibility;
        boolean entityIndex;
        Integer entityShards;
        boolean stats = true;
        int threads;
        int buckets;
        Path tempDir;
        Integer blockCacheMb;
    }
}
