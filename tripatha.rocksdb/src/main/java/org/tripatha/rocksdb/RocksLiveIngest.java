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

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.layout.TableLayoutStrategy;
import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.api.resolver.RyaContext;
import org.tripatha.api.resolver.RyaTypeResolver;
import org.tripatha.api.resolver.RyaTypeResolverException;
import org.tripatha.api.resolver.impl.RyaIRIResolver;
import org.tripatha.api.resolver.impl.RyaTypeResolverImpl;
import org.tripatha.store.DatatypeMarkers;
import org.tripatha.store.EvalStatsMutations;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.ValueHistograms;
import org.tripatha.store.bulk.FastNTriplesParser;
import org.tripatha.store.index.EntityIndex;
import org.tripatha.store.visibility.VisibilityExpression;

import com.google.common.hash.Hashing;

/**
 * High-throughput live parallel streaming ingester for RocksDB (O56).
 *
 * <p>Accelerates live HTTP {@code POST /sparql/data} and Graph Store Protocol uploads while
 * keeping full RocksDB WAL durability and concurrent-read safety:
 * <ul>
 *   <li>Small payloads (fitting in one {@value #CHUNK_BYTES}-byte chunk) execute inline on the
 *       calling thread with zero thread handoff overhead.</li>
 *   <li>Larger payloads fan out line-aligned chunks across a bounded daemon worker pool. Each
 *       worker parses via {@link FastNTriplesParser#parseChunkRaw}, encodes {@link RocksCodec}
 *       keys directly into a reusable off-heap {@link ByteBuffer} (zero {@code RyaStatement},
 *       {@code RowMutation}, or intermediate {@code byte[]} allocations), accumulates thread-local
 *       cardinality counters / datatype markers / value histograms, and commits one WAL-backed
 *       {@link WriteBatch} via RocksDB's concurrent pipelined {@code DB::Write}.</li>
 * </ul>
 */
final class RocksLiveIngest {
    private static final int CHUNK_BYTES = 2 << 20;
    private static final int WORKERS = Math.max(2, Math.min(8, Runtime.getRuntime().availableProcessors()));
    private static final int COUNTER_FLUSH_THRESHOLD = 150_000;

    private static final byte[] EMPTY = new byte[0];
    private static final byte SEP_ZERO = 0;
    private static final byte SEP_ONE = 1;
    private static final byte ESC_FF = (byte) 0xFF;
    private static final byte[] TYPE_MARKER_IRI = { 1, (byte) RyaIRIResolver.URI_MARKER };
    private static final byte[] TYPE_MARKER_STR = { 1, (byte) RyaTypeResolverImpl.PLAIN_LITERAL_MARKER };
    private static final String IRI_DT_STR = XMLSchema.ANYURI.stringValue();
    private static final String STR_DT_STR = XMLSchema.STRING.stringValue();
    private static final byte[] GRAPH_CF = EvalStatsMutations.GRAPH_CF.getBytes(StandardCharsets.UTF_8);
    private static final byte[] DATATYPE_CF = DatatypeMarkers.FAMILY.getBytes(StandardCharsets.UTF_8);
    private static final byte[] HISTOGRAM_CF = ValueHistograms.FAMILY.getBytes(StandardCharsets.UTF_8);

    private static final AtomicInteger THREAD_SEQ = new AtomicInteger();
    private static final ExecutorService POOL = Executors.newFixedThreadPool(WORKERS, r -> {
        final Thread t = new Thread(r, "tripatha-rocks-ingest-" + THREAD_SEQ.incrementAndGet());
        t.setDaemon(true);
        return t;
    });

    private static final ThreadLocal<WorkerScratch> SCRATCH = ThreadLocal.withInitial(WorkerScratch::new);

    private RocksLiveIngest() {
    }

    static long ingestLines(final RocksDatabase database, final StoreRdfConfiguration conf,
            final InputStream input, final RyaIRI defaultGraph, final boolean forceGraph,
            final byte[] visibility, final Function<String, RyaStatement> fallback) throws IOException {
        if (conf.isTextIndex() || conf.isGeoIndex() || Boolean.TRUE.equals(conf.isPrefixRowsWithHash())) {
            return -1L;
        }
        final byte[] vis = visibility == null ? EMPTY : visibility;
        if (vis.length > 0) {
            VisibilityExpression.parse(vis);
        }
        if (defaultGraph != null && defaultGraph.getData().indexOf('\u0000') >= 0) {
            throw new RyaDAOException("A graph IRI may not contain the character U+0000");
        }
        final boolean entityOn = conf.isEntityIndex();
        if (entityOn && defaultGraph != null && defaultGraph.getData().indexOf('\u0001') >= 0) {
            throw new IllegalArgumentException(
                    "With the entity index on, a graph IRI or statement qualifier may not contain the character U+0001");
        }
        final byte[] defaultGraphBytes = defaultGraph == null
                ? EMPTY : defaultGraph.getData().getBytes(StandardCharsets.UTF_8);

        final TableLayoutStrategy tables = conf.getTableLayoutStrategy();
        final ColumnFamilyHandle cfSpo = database.family(tables.getSpo());
        final ColumnFamilyHandle cfPo = database.family(tables.getPo());
        final ColumnFamilyHandle cfOsp = database.family(tables.getOsp());
        final ColumnFamilyHandle cfEval = database.family(tables.getEval());
        final ColumnFamilyHandle cfGraphs = database.family(tables.getGraphs());
        final ColumnFamilyHandle cfEntity = entityOn ? database.family(tables.getEntity()) : null;
        final int entityShards = entityOn ? conf.getEntityIndexShards() : 0;
        final byte[][] shardRows = entityOn ? new EntityIndex(entityShards).shardRows().toArray(new byte[0][]) : null;
        final boolean statsOn = conf.isMaintainStats();
        final RocksDB db = database.db();

        final Context ctx = new Context(db, cfSpo, cfPo, cfOsp, cfEval, cfGraphs, cfEntity,
                entityOn, entityShards, shardRows, statsOn, defaultGraph, defaultGraphBytes, forceGraph, vis, fallback);

        // Read chunks: run inline if the entire stream is 1 chunk, otherwise fan out across POOL with bounded permits.
        final List<Future<?>> futures = new ArrayList<>();
        final Semaphore permits = new Semaphore(WORKERS * 2);
        final AtomicLong totalCount = new AtomicLong();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final byte[][] pendingFirst = { null };

        FastNTriplesParser.readLineChunks(input, CHUNK_BYTES, chunk -> {
            rethrowIfFailed(failure.get());
            if (pendingFirst[0] == null && futures.isEmpty()) {
                // Hold the first chunk until we see whether a second chunk arrives.
                pendingFirst[0] = chunk;
                return;
            }
            if (pendingFirst[0] != null) {
                final byte[] first = pendingFirst[0];
                pendingFirst[0] = null;
                submitChunk(ctx, first, permits, futures, totalCount, failure);
            }
            submitChunk(ctx, chunk, permits, futures, totalCount, failure);
        });

        if (pendingFirst[0] != null) {
            // Single-chunk payload: execute directly on the calling thread (zero pool overhead).
            return processChunk(ctx, pendingFirst[0]);
        }
        for (final Future<?> f : futures) {
            try {
                f.get();
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RyaDAOException("Interrupted during live ingest", e);
            } catch (final Exception e) {
                rethrowCause(e.getCause() != null ? e.getCause() : e);
            }
        }
        rethrowIfFailed(failure.get());
        return totalCount.get();
    }

    private static void submitChunk(final Context ctx, final byte[] chunk, final Semaphore permits,
            final List<Future<?>> futures, final AtomicLong totalCount, final AtomicReference<Throwable> failure) {
        try {
            permits.acquire();
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RyaDAOException("Interrupted during live ingest", e);
        }
        futures.add(POOL.submit(() -> {
            try {
                if (failure.get() == null) {
                    totalCount.addAndGet(processChunk(ctx, chunk));
                }
            } catch (final Throwable t) {
                failure.compareAndSet(null, t);
                throw t;
            } finally {
                permits.release();
            }
        }));
    }

    private static void rethrowIfFailed(final Throwable t) {
        if (t != null) {
            rethrowCause(t);
        }
    }

    private static void rethrowCause(final Throwable t) {
        if (t instanceof RuntimeException re) {
            throw re;
        }
        if (t instanceof Error err) {
            throw err;
        }
        throw new RyaDAOException("Live ingest failed", t);
    }

    private record Context(RocksDB db, ColumnFamilyHandle cfSpo, ColumnFamilyHandle cfPo,
            ColumnFamilyHandle cfOsp, ColumnFamilyHandle cfEval, ColumnFamilyHandle cfGraphs,
            ColumnFamilyHandle cfEntity, boolean entityOn, int entityShards, byte[][] shardRows,
            boolean statsOn, RyaIRI defaultGraph, byte[] defaultGraphBytes, boolean forceGraph,
            byte[] vis, Function<String, RyaStatement> fallback) {
    }

    private record DatatypeKey(String predicate, String datatype) {
    }

    private record HistogramKey(String predicate, String qualifier) {
    }

    private static long processChunk(final Context ctx, final byte[] chunk) {
        final WorkerScratch sc = SCRATCH.get();
        final long ts = System.currentTimeMillis();
        final byte[] emptyCellVal = RocksCodec.value(ts, EMPTY);
        sc.setEmptyVal(emptyCellVal);

        final EvalStatsMutations.CounterBatch counters = ctx.statsOn ? sc.counters : null;
        final Set<String> graphs = sc.graphs;
        final Set<DatatypeKey> datatypes = sc.datatypes;
        final Map<HistogramKey, Long> histograms = sc.histograms;
        graphs.clear();
        datatypes.clear();
        histograms.clear();

        final byte[][] lastPredCache = { null };
        final String[] lastPredStr = { null };
        final boolean[] sawDefaultGraph = { false };
        final long[] count = { 0L };

        try (WriteBatch batch = new WriteBatch(8 << 20);
                WriteOptions writeOpts = new WriteOptions()) {
            FastNTriplesParser.parseChunkRaw(chunk, ctx.defaultGraph, ctx.forceGraph, ctx.vis, ctx.fallback,
                    (buf, sOff, sLen, pOff, pLen, oOff, oLen, objIsIri, gOff, gLen) -> {
                        count[0]++;
                        final byte[] gBuf;
                        final int gStart;
                        final int gLength;
                        final byte[] gArrForStats;
                        if (gLen > 0) {
                            gBuf = buf;
                            gStart = gOff;
                            gLength = gLen;
                            graphs.add(new String(buf, gOff, gLen, StandardCharsets.UTF_8));
                            gArrForStats = Arrays.copyOfRange(buf, gOff, gOff + gLen);
                        } else {
                            gBuf = ctx.defaultGraphBytes;
                            gStart = 0;
                            gLength = ctx.defaultGraphBytes.length;
                            if (gLength > 0 && !sawDefaultGraph[0]) {
                                sawDefaultGraph[0] = true;
                                graphs.add(ctx.defaultGraph.getData());
                            }
                            gArrForStats = ctx.defaultGraphBytes;
                        }
                        final byte[] marker = objIsIri ? TYPE_MARKER_IRI : TYPE_MARKER_STR;
                        try {
                            final int spoLen = sc.encodeSpo(buf, sOff, sLen, buf, pOff, pLen, buf, oOff, oLen,
                                    marker, gBuf, gStart, gLength, ctx.vis);
                            sc.putDirect(batch, ctx.cfSpo, spoLen);

                            final int poLen = sc.encodePo(buf, sOff, sLen, buf, pOff, pLen, buf, oOff, oLen,
                                    marker, gBuf, gStart, gLength, ctx.vis);
                            sc.putDirect(batch, ctx.cfPo, poLen);

                            final int ospLen = sc.encodeOsp(buf, sOff, sLen, buf, pOff, pLen, buf, oOff, oLen,
                                    marker, gBuf, gStart, gLength, ctx.vis);
                            sc.putDirect(batch, ctx.cfOsp, ospLen);

                            if (ctx.entityOn) {
                                final int shard = (Hashing.murmur3_32_fixed().hashBytes(buf, sOff, sLen).asInt()
                                        & 0x7fffffff) % ctx.entityShards;
                                final int entLen = sc.encodeEntity(ctx.shardRows[shard], buf, sOff, sLen,
                                        buf, pOff, pLen, buf, oOff, oLen, marker, gBuf, gStart, gLength, ctx.vis);
                                sc.putDirect(batch, ctx.cfEntity, entLen);
                            }
                        } catch (final RocksDBException e) {
                            throw new RyaDAOException(e);
                        }

                        final String pStr;
                        if (lastPredCache[0] != null && lastPredCache[0].length == pLen
                                && Arrays.equals(lastPredCache[0], 0, pLen, buf, pOff, pOff + pLen)) {
                            pStr = lastPredStr[0];
                        } else {
                            lastPredCache[0] = Arrays.copyOfRange(buf, pOff, pOff + pLen);
                            pStr = new String(buf, pOff, pLen, StandardCharsets.UTF_8);
                            lastPredStr[0] = pStr;
                        }
                        datatypes.add(new DatatypeKey(pStr, objIsIri ? IRI_DT_STR : STR_DT_STR));

                        if (counters != null) {
                            counters.addAllRaw(buf, sOff, sLen, buf, pOff, pLen, buf, oOff, oLen,
                                    gArrForStats, ctx.vis, 1L);
                            if (counters.size() >= COUNTER_FLUSH_THRESHOLD) {
                                drainCountersToBatch(counters, batch, ctx.cfEval, sc.counterVal);
                            }
                        }
                    },
                    st -> {
                        count[0]++;
                        checkStorable(st);
                        if (ctx.entityOn) {
                            EntityIndex.checkIndexable(st);
                        }
                        final byte[] s = st.getSubject().getData().getBytes(StandardCharsets.UTF_8);
                        final byte[] p = st.getPredicate().getData().getBytes(StandardCharsets.UTF_8);
                        final byte[] g = st.getContext() == null ? EMPTY
                                : st.getContext().getData().getBytes(StandardCharsets.UTF_8);
                        final RyaType obj = st.getObject();
                        final byte[] rawObj = obj.getData().getBytes(StandardCharsets.UTF_8);
                        final byte[] objData;
                        final byte[] objMarker;
                        if (obj instanceof RyaIRI && !hasControlByte(rawObj)) {
                            objData = rawObj;
                            objMarker = TYPE_MARKER_IRI;
                        } else if (XMLSchema.STRING.equals(obj.getDataType()) && !hasControlByte(rawObj)) {
                            objData = rawObj;
                            objMarker = TYPE_MARKER_STR;
                        } else {
                            final byte[][] parts = serializeObj(obj);
                            objData = parts[0];
                            objMarker = parts[1];
                        }
                        final int totalRowLen = s.length + 1 + p.length + 1 + objData.length + objMarker.length;
                        final byte[] spoRow = join3(s, p, objData, objMarker, totalRowLen);
                        final byte[] poRow = join3(p, objData, s, objMarker, totalRowLen);
                        final byte[] ospRow = join3(objData, s, p, objMarker, totalRowLen);
                        try {
                            batch.put(ctx.cfSpo, RocksCodec.key(spoRow, g, EMPTY, ctx.vis), emptyCellVal);
                            batch.put(ctx.cfPo, RocksCodec.key(poRow, g, EMPTY, ctx.vis), emptyCellVal);
                            batch.put(ctx.cfOsp, RocksCodec.key(ospRow, g, EMPTY, ctx.vis), emptyCellVal);
                            if (ctx.entityOn) {
                                final int shard = (Hashing.murmur3_32_fixed().hashBytes(s).asInt() & 0x7fffffff)
                                        % ctx.entityShards;
                                final int entLen = sc.encodeEntity(ctx.shardRows[shard], s, 0, s.length,
                                        p, 0, p.length, objData, 0, objData.length, objMarker,
                                        g, 0, g.length, ctx.vis);
                                sc.putDirect(batch, ctx.cfEntity, entLen);
                            }
                        } catch (final RocksDBException e) {
                            throw new RyaDAOException(e);
                        }
                        if (st.getContext() != null) {
                            graphs.add(st.getContext().getData());
                        }
                        final String dtStr = datatypeForMarker(obj, objMarker[objMarker.length - 1]);
                        datatypes.add(new DatatypeKey(st.getPredicate().getData(), dtStr));
                        if (counters != null) {
                            final String hq = ValueHistograms.qualifier(obj);
                            if (hq != null) {
                                histograms.merge(new HistogramKey(st.getPredicate().getData(), hq), 1L, Long::sum);
                            }
                            counters.addAllRaw(s, 0, s.length, p, 0, p.length, rawObj, 0, rawObj.length,
                                    g, ctx.vis, 1L);
                            if (counters.size() >= COUNTER_FLUSH_THRESHOLD) {
                                drainCountersToBatch(counters, batch, ctx.cfEval, sc.counterVal);
                            }
                        }
                    });

            // Flush graphs, datatype markers, value histograms, and accumulated counters into the same WAL WriteBatch.
            for (final String g : graphs) {
                batch.put(ctx.cfGraphs,
                        RocksCodec.key(g.getBytes(StandardCharsets.UTF_8), GRAPH_CF, EMPTY, ctx.vis), emptyCellVal);
            }
            for (final DatatypeKey dk : datatypes) {
                batch.merge(ctx.cfEval,
                        RocksCodec.key(dk.predicate().getBytes(StandardCharsets.UTF_8), DATATYPE_CF,
                                dk.datatype().getBytes(StandardCharsets.UTF_8), ctx.vis),
                        RocksCodec.counter(1L));
            }
            for (final Map.Entry<HistogramKey, Long> e : histograms.entrySet()) {
                final long c = e.getValue();
                if (c > 0L) {
                    batch.merge(ctx.cfEval,
                            RocksCodec.key(e.getKey().predicate().getBytes(StandardCharsets.UTF_8), HISTOGRAM_CF,
                                    e.getKey().qualifier().getBytes(StandardCharsets.UTF_8), ctx.vis),
                            RocksCodec.counter(c));
                }
            }
            if (counters != null && counters.size() > 0) {
                drainCountersToBatch(counters, batch, ctx.cfEval, sc.counterVal);
            }
            if (batch.count() > 0) {
                ctx.db.write(writeOpts, batch);
            }
            return count[0];
        } catch (final RocksDBException e) {
            throw new RyaDAOException(e);
        } finally {
            if (counters != null && counters.size() > 0) {
                counters.drainRaw((r, f, g, v, s) -> { });
            }
        }
    }

    private static void drainCountersToBatch(final EvalStatsMutations.CounterBatch counters,
            final WriteBatch batch, final ColumnFamilyHandle cfEval, final byte[] counterVal) {
        counters.drainRaw((row, fam, g, v, sum) -> {
            try {
                writeCounterLE(counterVal, sum);
                batch.merge(cfEval, RocksCodec.key(row, fam, g, v), counterVal);
            } catch (final RocksDBException e) {
                throw new RyaDAOException(e);
            }
        });
    }

    private static void writeCounterLE(final byte[] dst, final long value) {
        dst[0] = (byte) value;
        dst[1] = (byte) (value >>> 8);
        dst[2] = (byte) (value >>> 16);
        dst[3] = (byte) (value >>> 24);
        dst[4] = (byte) (value >>> 32);
        dst[5] = (byte) (value >>> 40);
        dst[6] = (byte) (value >>> 48);
        dst[7] = (byte) (value >>> 56);
    }

    private static byte[] join3(final byte[] a, final byte[] b, final byte[] c, final byte[] marker, final int total) {
        final byte[] out = new byte[total];
        int pos = 0;
        System.arraycopy(a, 0, out, pos, a.length);
        pos += a.length;
        out[pos++] = SEP_ZERO;
        System.arraycopy(b, 0, out, pos, b.length);
        pos += b.length;
        out[pos++] = SEP_ZERO;
        System.arraycopy(c, 0, out, pos, c.length);
        pos += c.length;
        System.arraycopy(marker, 0, out, pos, marker.length);
        return out;
    }

    private static void checkStorable(final RyaStatement stmt) {
        if (stmt.getContext() != null && stmt.getContext().getData().indexOf('\u0000') >= 0) {
            throw new RyaDAOException("A graph IRI may not contain the character U+0000");
        }
        if (stmt.getQualifer() != null && stmt.getQualifer().indexOf('\u0000') >= 0) {
            throw new RyaDAOException("A statement qualifier may not contain the character U+0000");
        }
    }

    private static String datatypeForMarker(final RyaType obj, final byte actualMarker) {
        final IRI dt = obj.getDataType();
        if (dt == null) {
            return "";
        }
        final RyaTypeResolver expected = RyaContext.getInstance().retrieveResolver(dt);
        if (expected != null && actualMarker != expected.getMarkerByte()) {
            return "";
        }
        return dt.stringValue();
    }

    private static byte[][] serializeObj(final RyaType obj) {
        try {
            return RyaContext.getInstance().serializeType(obj);
        } catch (final RyaTypeResolverException e) {
            throw new RyaDAOException(e);
        }
    }

    private static boolean hasControlByte(final byte[] bytes) {
        for (final byte b : bytes) {
            if (b == 0 || b == 1) {
                return true;
            }
        }
        return false;
    }

    /** Per-thread reusable buffers + off-heap ByteBuffers for zero-allocation direct WriteBatch puts. */
    private static final class WorkerScratch {
        byte[] buf = new byte[4096];
        ByteBuffer keyBuf = ByteBuffer.allocateDirect(64 * 1024);
        final ByteBuffer valBuf = ByteBuffer.allocateDirect(16);
        final byte[] counterVal = new byte[Long.BYTES];
        int valLen;
        final EvalStatsMutations.CounterBatch counters = new EvalStatsMutations.CounterBatch();
        final Set<String> graphs = new HashSet<>();
        final Set<DatatypeKey> datatypes = new HashSet<>();
        final Map<HistogramKey, Long> histograms = new HashMap<>();

        void setEmptyVal(final byte[] emptyCellVal) {
            valLen = emptyCellVal.length;
            valBuf.clear();
            valBuf.put(emptyCellVal).flip();
        }

        void putDirect(final WriteBatch batch, final ColumnFamilyHandle cf, final int keyLen) throws RocksDBException {
            if (keyLen > keyBuf.capacity()) {
                keyBuf = ByteBuffer.allocateDirect(Math.max(keyLen, keyBuf.capacity() * 2));
            }
            keyBuf.clear();
            keyBuf.put(buf, 0, keyLen).flip();
            valBuf.position(0).limit(valLen);
            batch.put(cf, keyBuf, valBuf);
        }

        private void ensure(final int need) {
            if (buf.length < need) {
                buf = new byte[Math.max(need, buf.length * 2)];
            }
        }

        int encodeSpo(final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int total = sLen + 2 + pLen + 2 + oLen + marker.length + 2 + gLen + 2 + vis.length;
            ensure(total);
            final byte[] out = buf;
            int pos = 0;
            System.arraycopy(s, sOff, out, pos, sLen);
            pos += sLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(p, pOff, out, pos, pLen);
            pos += pLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(o, oOff, out, pos, oLen);
            pos += oLen;
            System.arraycopy(marker, 0, out, pos, marker.length);
            pos += marker.length;
            return appendTail(out, pos, g, gOff, gLen, vis);
        }

        int encodePo(final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int total = pLen + 2 + oLen + 2 + sLen + marker.length + 2 + gLen + 2 + vis.length;
            ensure(total);
            final byte[] out = buf;
            int pos = 0;
            System.arraycopy(p, pOff, out, pos, pLen);
            pos += pLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(o, oOff, out, pos, oLen);
            pos += oLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(s, sOff, out, pos, sLen);
            pos += sLen;
            System.arraycopy(marker, 0, out, pos, marker.length);
            pos += marker.length;
            return appendTail(out, pos, g, gOff, gLen, vis);
        }

        int encodeOsp(final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int total = oLen + 2 + sLen + 2 + pLen + marker.length + 2 + gLen + 2 + vis.length;
            ensure(total);
            final byte[] out = buf;
            int pos = 0;
            System.arraycopy(o, oOff, out, pos, oLen);
            pos += oLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(s, sOff, out, pos, sLen);
            pos += sLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(p, pOff, out, pos, pLen);
            pos += pLen;
            System.arraycopy(marker, 0, out, pos, marker.length);
            pos += marker.length;
            return appendTail(out, pos, g, gOff, gLen, vis);
        }

        int encodeEntity(final byte[] shardRow, final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int total = shardRow.length + 2 + pLen + 1 + oLen + marker.length + 1
                    + sLen + 1 + gLen + 1 + 1 + vis.length;
            ensure(total);
            final byte[] out = buf;
            int pos = 0;
            System.arraycopy(shardRow, 0, out, pos, shardRow.length);
            pos += shardRow.length;
            out[pos++] = SEP_ZERO;
            out[pos++] = SEP_ONE;
            System.arraycopy(p, pOff, out, pos, pLen);
            pos += pLen;
            out[pos++] = SEP_ONE;
            System.arraycopy(o, oOff, out, pos, oLen);
            pos += oLen;
            System.arraycopy(marker, 0, out, pos, marker.length);
            pos += marker.length;
            out[pos++] = SEP_ZERO;
            System.arraycopy(s, sOff, out, pos, sLen);
            pos += sLen;
            out[pos++] = SEP_ONE;
            if (gLen > 0) {
                System.arraycopy(g, gOff, out, pos, gLen);
                pos += gLen;
            }
            out[pos++] = SEP_ONE;
            out[pos++] = SEP_ZERO;
            if (vis.length > 0) {
                System.arraycopy(vis, 0, out, pos, vis.length);
                pos += vis.length;
            }
            return pos;
        }

        private static int appendTail(final byte[] out, int pos, final byte[] g, final int gOff, final int gLen,
                final byte[] vis) {
            out[pos++] = SEP_ZERO;
            out[pos++] = SEP_ONE;
            if (gLen > 0) {
                System.arraycopy(g, gOff, out, pos, gLen);
                pos += gLen;
            }
            out[pos++] = SEP_ZERO;
            out[pos++] = SEP_ZERO;
            if (vis.length > 0) {
                System.arraycopy(vis, 0, out, pos, vis.length);
                pos += vis.length;
            }
            return pos;
        }
    }
}
