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
package org.tripatha.loader.bench;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import org.apache.accumulo.core.client.rfile.RFile;
import org.apache.accumulo.core.client.rfile.RFileWriter;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.RDFParser;
import org.eclipse.rdf4j.rio.Rio;
import org.eclipse.rdf4j.rio.helpers.AbstractRDFHandler;
import org.tripatha.api.RdfCloudTripleStoreConstants.TABLE_LAYOUT;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.resolver.RdfToRyaConversions;
import org.tripatha.api.resolver.RyaTripleContext;
import org.tripatha.api.resolver.triple.TripleRow;
import org.tripatha.loader.gen.EntityGenerator;
import org.tripatha.loader.gen.GenConfig;
import org.tripatha.rocksdb.RocksStore;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.TableKind;
import org.tripatha.store.spi.WriterOptions;

/**
 * O11 Dictionary-Encoding Spike (docs/ARCH.md §20.8).
 *
 * <p>Compares three statement-table encodings head-to-head on identical datasets (Tripatha's
 * 1B-shaped {@link EntityGenerator} — both unlabelled and with 3 visibility labels — plus
 * real-world WatDiv and BSBM N-Triples):
 * <ol>
 *   <li><b>Inline (Baseline):</b> Tripatha's current {@code WholeRowTripleResolver} ({@code spo},
 *       {@code po}, {@code osp}) with full inline IRIs and literals.</li>
 *   <li><b>Hash128 Dictionary (Variant A):</b> 16-byte content-hash IDs for IRIs &amp; string/lang
 *       literals (collision-free to 10^12, zero ID-coordination hotspot, no {@code term2id} table
 *       needed) + inline numbers/dates/booleans + {@code id2term} table (with per-visibility cells
 *       when labelled).</li>
 *   <li><b>Seq64 Dictionary (Variant B — theoretical lower bound):</b> 8-byte sequential integer IDs
 *       for IRIs &amp; string/lang literals + inline numbers/dates/booleans + {@code id2term} +
 *       {@code term2id} tables (best-case disk bound; ignores write hotspot &amp; coordination).</li>
 * </ol>
 *
 * <p>Measures both <b>compacted disk bytes/triple</b> (Accumulo RFile {@code gz} AND compacted
 * RocksDB SST) and <b>scan + hash-join + decode speed</b> (RocksDB warm cache, cold-ish lookup,
 * intermediate-only vs full output materialization) against the §20.8 decision bar:
 * <em>go only for &ge; 30% less disk OR &ge; 2.0&times; scan speed, with the label design accepted.</em>
 */
public final class DictionarySpike {
    private static final byte[] EMPTY = new byte[0];
    private static final byte[] CF_D = "d".getBytes(StandardCharsets.UTF_8);

    private static final Set<IRI> INLINE_DATATYPES = Set.of(
            XSD.INT, XSD.INTEGER, XSD.LONG, XSD.SHORT, XSD.BYTE,
            XSD.DOUBLE, XSD.FLOAT, XSD.DECIMAL,
            XSD.DATETIME, XSD.DATE, XSD.BOOLEAN);

    private DictionarySpike() {
    }

    public static void main(final String[] args) throws Exception {
        final Path workDir = args.length > 0 ? Path.of(args[0]) : Path.of("/tmp/tripatha-o11-spike");
        final int synEntities = args.length > 1 ? Integer.parseInt(args[1]) : 200_000; // ~1.5M triples
        final int externalLimit = args.length > 2 ? Integer.parseInt(args[2]) : 1_500_000;
        Files.createDirectories(workDir);

        System.out.println("=== O11 DICTIONARY ENCODING SPIKE ===");
        System.out.println("Decision bar (docs/ARCH.md §20.8): >= 30% less disk OR >= 2.0x scan speed.\n");

        // 1. Synthetic 1B-shaped dataset (unlabelled)
        runDataset("Synthetic-1B-shaped (unlabelled)", workDir.resolve("syn-unlabelled"),
                generateSynthetic(synEntities, List.of()), true);

        // 2. Synthetic 1B-shaped dataset (3 visibility labels: PUBLIC, TENANT_A, TENANT_B)
        runDataset("Synthetic-1B-shaped (3 labels: PUBLIC/TENANT_A/TENANT_B)", workDir.resolve("syn-labelled"),
                generateSynthetic(synEntities, List.of("PUBLIC", "TENANT_A", "TENANT_B")), false);

        // 3. WatDiv 10M sample (high IRI reuse) if cached
        final Path watdiv = Path.of("tripatha.loader/target/compare/watdiv-100/watdiv.100.nt.gz");
        if (Files.exists(watdiv)) {
            runDataset("WatDiv-SF100 (first " + externalLimit + " triples)", workDir.resolve("watdiv"),
                    loadNtGz(watdiv, externalLimit), true);
        } else {
            final Path watdivAlt = findFirst(Path.of("tripatha.loader/target/compare"), "watdiv", ".nt");
            if (watdivAlt != null) {
                runDataset("WatDiv (" + watdivAlt.getFileName() + ", first " + externalLimit + ")",
                        workDir.resolve("watdiv"), loadNtGz(watdivAlt, externalLimit), true);
            }
        }

        // 4. BSBM 10M sample (rich text literals + numeric/date values) if cached
        final Path bsbm = Path.of("tripatha.loader/target/compare/bsbm-28500/data.nt.gz");
        if (Files.exists(bsbm)) {
            runDataset("BSBM-10M (first " + externalLimit + " triples)", workDir.resolve("bsbm"),
                    loadNtGz(bsbm, externalLimit), true);
        }
    }

    private static Path findFirst(final Path root, final String dirHint, final String ext) throws Exception {
        if (!Files.exists(root)) return null;
        try (var s = Files.walk(root, 3)) {
            return s.filter(Files::isRegularFile)
                    .filter(p -> p.toString().contains(dirHint) && p.getFileName().toString().contains(ext))
                    .findFirst().orElse(null);
        }
    }

    private static List<RyaStatement> generateSynthetic(final int entities, final List<String> labels) {
        final GenConfig cfg = new GenConfig(42L, entities, 1_767_225_600_000L, "urn:tripatha-gen:", 8, 0.2,
                labels, labels.isEmpty() ? 0.0 : 0.5, 1.0, 0.25, 1.0, 0.8, 1.0, GenConfig.defaultWeights());
        final EntityGenerator gen = new EntityGenerator(cfg);
        final List<RyaStatement> out = new ArrayList<>(entities * 8);
        for (long i = 0; i < entities; i++) {
            out.addAll(gen.generate(i));
        }
        return out;
    }

    private static List<RyaStatement> loadNtGz(final Path file, final int limit) throws Exception {
        final List<RyaStatement> out = new ArrayList<>(Math.min(limit, 500_000));
        final RDFParser parser = Rio.createParser(RDFFormat.NTRIPLES);
        final RuntimeException stop = new RuntimeException("STOP");
        parser.setRDFHandler(new AbstractRDFHandler() {
            @Override
            public void handleStatement(final Statement st) {
                out.add(RdfToRyaConversions.convertStatement(st));
                if (out.size() >= limit) {
                    throw stop;
                }
            }
        });
        try (InputStream raw = new BufferedInputStream(Files.newInputStream(file), 1 << 16);
                InputStream in = file.toString().endsWith(".gz") ? new GZIPInputStream(raw, 1 << 16) : raw) {
            parser.parse(in, "http://example.org/");
        } catch (final RuntimeException e) {
            if (e != stop) throw e;
        }
        return out;
    }

    private static boolean isInlineObject(final RyaType obj) {
        return obj != null && INLINE_DATATYPES.contains(obj.getDataType());
    }

    private static byte[] termBytes(final RyaType t) {
        final String dt = t.getDataType().stringValue();
        final String data = t.getData();
        // Compact canonical term payload for dictionary storage: dt \0 data
        return (dt + "\0" + data).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] hash128(final MessageDigest md, final byte[] data) {
        md.reset();
        final byte[] full = md.digest(data);
        return Arrays.copyOf(full, 16);
    }

    private static byte[] longBE(final long v) {
        return ByteBuffer.allocate(8).putLong(v).array();
    }

    private static byte[] concat3(final byte[] a, final byte[] b, final byte[] c) {
        final byte[] r = new byte[a.length + b.length + c.length + 2];
        System.arraycopy(a, 0, r, 0, a.length);
        r[a.length] = 0;
        System.arraycopy(b, 0, r, a.length + 1, b.length);
        r[a.length + 1 + b.length] = 0;
        System.arraycopy(c, 0, r, a.length + 2 + b.length, c.length);
        return r;
    }

    private static byte[] concat3Fixed(final byte[] a, final byte[] b, final byte[] c) {
        // Fixed-length binary key (16+16+o or 8+8+o) — no delimiter escaping needed for fixed IDs!
        final byte[] r = new byte[a.length + b.length + c.length];
        System.arraycopy(a, 0, r, 0, a.length);
        System.arraycopy(b, 0, r, a.length, b.length);
        System.arraycopy(c, 0, r, a.length + b.length, c.length);
        return r;
    }

    private record DictKey(byte[] bytes) {
        @Override public int hashCode() { return Arrays.hashCode(bytes); }
        @Override public boolean equals(Object o) { return o instanceof DictKey k && Arrays.equals(bytes, k.bytes); }
    }

    private record LabelledDictKey(byte[] id, byte[] vis) {
        @Override public int hashCode() { return 31 * Arrays.hashCode(id) + Arrays.hashCode(vis); }
        @Override public boolean equals(Object o) {
            return o instanceof LabelledDictKey k && Arrays.equals(id, k.id) && Arrays.equals(vis, k.vis);
        }
    }

    private static void runDataset(final String label, final Path dir, final List<RyaStatement> stmts,
            final boolean runSpeedBench) throws Exception {
        deleteDir(dir);
        Files.createDirectories(dir);
        final int n = stmts.size();
        final RyaTripleContext ctx = RyaTripleContext.getInstance(new StoreRdfConfiguration());
        final MessageDigest sha = MessageDigest.getInstance("SHA-256");

        // Collect dictionary statistics
        final Map<DictKey, Long> termToSeq = new HashMap<>(n);
        final Map<DictKey, byte[]> termToHash = new HashMap<>(n);
        final List<byte[]> seqToTerm = new ArrayList<>(n / 2);
        final Map<LabelledDictKey, byte[]> hashIdVisToTerm = new HashMap<>(n);
        final Map<LabelledDictKey, byte[]> seqIdVisToTerm = new HashMap<>(n);
        long inlineObjCount = 0;
        long dictObjCount = 0;
        long rawInlineWireBytes = 0;
        long rawHashWireBytes = 0;
        long rawSeqWireBytes = 0;

        // Build all rows in memory for exact RocksDB SST + Accumulo RFile (gz) measurement
        final List<byte[]> inlineSpo = new ArrayList<>(n);
        final List<byte[]> inlinePo = new ArrayList<>(n);
        final List<byte[]> inlineOsp = new ArrayList<>(n);
        final List<byte[]> hashSpo = new ArrayList<>(n);
        final List<byte[]> hashPo = new ArrayList<>(n);
        final List<byte[]> hashOsp = new ArrayList<>(n);
        final List<byte[]> seqSpo = new ArrayList<>(n);
        final List<byte[]> seqPo = new ArrayList<>(n);
        final List<byte[]> seqOsp = new ArrayList<>(n);
        final List<byte[]> visList = new ArrayList<>(n);

        for (final RyaStatement st : stmts) {
            final byte[] vis = st.getColumnVisibility() == null ? EMPTY : st.getColumnVisibility();
            visList.add(vis);

            // 1. Inline (exact Tripatha WholeRowTripleResolver)
            final Map<TABLE_LAYOUT, TripleRow> rows = ctx.serializeTriple(st);
            final byte[] rSpo = rows.get(TABLE_LAYOUT.SPO).getRow();
            final byte[] rPo = rows.get(TABLE_LAYOUT.PO).getRow();
            final byte[] rOsp = rows.get(TABLE_LAYOUT.OSP).getRow();
            inlineSpo.add(rSpo);
            inlinePo.add(rPo);
            inlineOsp.add(rOsp);
            rawInlineWireBytes += rSpo.length + rPo.length + rOsp.length + 3L * vis.length;

            // 2. Subject & Predicate IDs (always dictionary-encoded)
            final byte[] sBytes = termBytes(st.getSubject());
            final byte[] pBytes = termBytes(st.getPredicate());
            final byte[] sHash = internHash(sBytes, termToHash, sha);
            final byte[] pHash = internHash(pBytes, termToHash, sha);
            final byte[] sSeq = longBE(internSeq(sBytes, termToSeq, seqToTerm));
            final byte[] pSeq = longBE(internSeq(pBytes, termToSeq, seqToTerm));

            hashIdVisToTerm.putIfAbsent(new LabelledDictKey(sHash, vis), sBytes);
            hashIdVisToTerm.putIfAbsent(new LabelledDictKey(pHash, vis), pBytes);
            seqIdVisToTerm.putIfAbsent(new LabelledDictKey(sSeq, vis), sBytes);
            seqIdVisToTerm.putIfAbsent(new LabelledDictKey(pSeq, vis), pBytes);

            // 3. Object: inline for numbers/dates/booleans, dictionary for IRIs & strings
            final byte[] oHash;
            final byte[] oSeq;
            if (isInlineObject(st.getObject())) {
                inlineObjCount++;
                // Extract encoded object suffix from SPO row (after 2nd 0x00)
                final byte[] encObj = extractInlineObj(rSpo);
                oHash = prefixTag((byte) 1, encObj);
                oSeq = oHash;
            } else {
                dictObjCount++;
                final byte[] oBytes = termBytes(st.getObject());
                final byte[] oh = internHash(oBytes, termToHash, sha);
                final byte[] os = longBE(internSeq(oBytes, termToSeq, seqToTerm));
                hashIdVisToTerm.putIfAbsent(new LabelledDictKey(oh, vis), oBytes);
                seqIdVisToTerm.putIfAbsent(new LabelledDictKey(os, vis), oBytes);
                oHash = prefixTag((byte) 0, oh);
                oSeq = prefixTag((byte) 0, os);
            }

            final byte[] hs = concat3Fixed(sHash, pHash, oHash);
            final byte[] hp = concat3Fixed(pHash, oHash, sHash);
            final byte[] ho = concat3Fixed(oHash, sHash, pHash);
            hashSpo.add(hs);
            hashPo.add(hp);
            hashOsp.add(ho);
            rawHashWireBytes += hs.length + hp.length + ho.length + 3L * vis.length;

            final byte[] ss = concat3Fixed(sSeq, pSeq, oSeq);
            final byte[] sp = concat3Fixed(pSeq, oSeq, sSeq);
            final byte[] so = concat3Fixed(oSeq, sSeq, pSeq);
            seqSpo.add(ss);
            seqPo.add(sp);
            seqOsp.add(so);
            rawSeqWireBytes += ss.length + sp.length + so.length + 3L * vis.length;
        }

        // Write compacted RocksDB stores AND Accumulo RFiles (gz)
        final Path rfileDir = dir.resolve("rfiles");
        Files.createDirectories(rfileDir);

        final long rfInlineSpo = writeRFile(rfileDir.resolve("inline_spo.rf"), inlineSpo, visList, null);
        final long rfInlinePo = writeRFile(rfileDir.resolve("inline_po.rf"), inlinePo, visList, null);
        final long rfInlineOsp = writeRFile(rfileDir.resolve("inline_osp.rf"), inlineOsp, visList, null);
        final long rfInlineTotal = rfInlineSpo + rfInlinePo + rfInlineOsp;

        final long rfHashSpo = writeRFile(rfileDir.resolve("hash_spo.rf"), hashSpo, visList, null);
        final long rfHashPo = writeRFile(rfileDir.resolve("hash_po.rf"), hashPo, visList, null);
        final long rfHashOsp = writeRFile(rfileDir.resolve("hash_osp.rf"), hashOsp, visList, null);
        final long rfHashDict = writeDictRFile(rfileDir.resolve("hash_id2term.rf"), hashIdVisToTerm, false);
        final long rfHashTotal = rfHashSpo + rfHashPo + rfHashOsp + rfHashDict;

        final long rfSeqSpo = writeRFile(rfileDir.resolve("seq_spo.rf"), seqSpo, visList, null);
        final long rfSeqPo = writeRFile(rfileDir.resolve("seq_po.rf"), seqPo, visList, null);
        final long rfSeqOsp = writeRFile(rfileDir.resolve("seq_osp.rf"), seqOsp, visList, null);
        final long rfSeqId2Term = writeDictRFile(rfileDir.resolve("seq_id2term.rf"), seqIdVisToTerm, false);
        final long rfSeqTerm2Id = writeDictRFile(rfileDir.resolve("seq_term2id.rf"), seqIdVisToTerm, true);
        final long rfSeqTotal = rfSeqSpo + rfSeqPo + rfSeqOsp + rfSeqId2Term + rfSeqTerm2Id;

        // Compacted RocksDB stores (also used for scan/join/decode speed benchmark)
        final Path rdbInline = dir.resolve("rdb_inline");
        final Path rdbHash = dir.resolve("rdb_hash");
        final Path rdbSeq = dir.resolve("rdb_seq");

        final long rdbInlineBytes = buildRocks(rdbInline, inlineSpo, inlinePo, inlineOsp, visList, null, false);
        final long rdbHashBytes = buildRocks(rdbHash, hashSpo, hashPo, hashOsp, visList, hashIdVisToTerm, false);
        final long rdbSeqBytes = buildRocks(rdbSeq, seqSpo, seqPo, seqOsp, visList, seqIdVisToTerm, true);

        final int distinctTerms = termToSeq.size();
        final int dictCells = hashIdVisToTerm.size();
        System.out.println("====================================================================================");
        System.out.printf(Locale.ROOT, "DATASET: %s%n", label);
        System.out.printf(Locale.ROOT, "Triples: %,d | Distinct dict terms: %,d (%.2f triples/term) | Dict cells (incl. vis): %,d (%.2fx) | Inline objs: %.1f%%%n",
                n, distinctTerms, (double) n / distinctTerms, dictCells, (double) dictCells / distinctTerms,
                100.0 * inlineObjCount / n);
        System.out.println("------------------------------------------------------------------------------------");
        System.out.printf(Locale.ROOT, "%-24s | %10s | %10s | %10s | %10s | %10s%n",
                "Encoding", "Wire B/t", "RFile B/t", "vs Inline", "Rocks B/t", "vs Inline");
        System.out.println("------------------------------------------------------------------------------------");
        printDiskRow("Inline (baseline)", rawInlineWireBytes, rfInlineTotal, rfInlineTotal, rdbInlineBytes, rdbInlineBytes, n);
        printDiskRow("Hash128 + id2term", rawHashWireBytes, rfHashTotal, rfInlineTotal, rdbHashBytes, rdbInlineBytes, n);
        printDiskRow("Seq64 + id2term+t2id", rawSeqWireBytes, rfSeqTotal, rfInlineTotal, rdbSeqBytes, rdbInlineBytes, n);
        System.out.println("------------------------------------------------------------------------------------");
        System.out.printf(Locale.ROOT, "RFile breakdown (B/triple):%n");
        System.out.printf(Locale.ROOT, "  Inline  : spo=%.1f  po=%.1f  osp=%.1f  total=%.1f%n",
                (double) rfInlineSpo / n, (double) rfInlinePo / n, (double) rfInlineOsp / n, (double) rfInlineTotal / n);
        System.out.printf(Locale.ROOT, "  Hash128 : spo=%.1f  po=%.1f  osp=%.1f  id2term=%.1f  total=%.1f%n",
                (double) rfHashSpo / n, (double) rfHashPo / n, (double) rfHashOsp / n, (double) rfHashDict / n, (double) rfHashTotal / n);
        System.out.printf(Locale.ROOT, "  Seq64   : spo=%.1f  po=%.1f  osp=%.1f  id2term=%.1f  term2id=%.1f  total=%.1f%n",
                (double) rfSeqSpo / n, (double) rfSeqPo / n, (double) rfSeqOsp / n, (double) rfSeqId2Term / n, (double) rfSeqTerm2Id / n, (double) rfSeqTotal / n);

        if (runSpeedBench) {
            runSpeedBenchmark(rdbInline, rdbHash, rdbSeq, inlineSpo, hashSpo, seqSpo, n);
        }
        System.out.println();
        deleteDir(dir);
    }

    private static void printDiskRow(final String name, final long wire, final long rf, final long rfBase,
            final long rdb, final long rdbBase, final int n) {
        final double rfPct = 100.0 * (rf - rfBase) / rfBase;
        final double rdbPct = 100.0 * (rdb - rdbBase) / rdbBase;
        System.out.printf(Locale.ROOT, "%-24s | %10.1f | %10.1f | %+9.1f%% | %10.1f | %+9.1f%%%n",
                name, (double) wire / n, (double) rf / n, rfPct, (double) rdb / n, rdbPct);
    }

    private static void runSpeedBenchmark(final Path rdbInline, final Path rdbHash, final Path rdbSeq,
            final List<byte[]> inlineSpo, final List<byte[]> hashSpo, final List<byte[]> seqSpo, final int n)
            throws Exception {
        final int scanLimit = Math.min(200_000, n);
        final int lookupCount = Math.min(20_000, n / 10);

        // Pick deterministic subject prefixes for 20k point-range lookups (simulating batched star joins)
        final List<KeyRange> inlineRanges = new ArrayList<>(lookupCount);
        final List<KeyRange> hashRanges = new ArrayList<>(lookupCount);
        final List<KeyRange> seqRanges = new ArrayList<>(lookupCount);
        final int step = Math.max(1, n / lookupCount);
        for (int i = 0; i < n && inlineRanges.size() < lookupCount; i += step) {
            final byte[] ir = inlineSpo.get(i);
            final int sep = indexOf(ir, (byte) 0, 0);
            inlineRanges.add(KeyRange.prefix(Arrays.copyOf(ir, sep + 1)));
            hashRanges.add(KeyRange.prefix(Arrays.copyOf(hashSpo.get(i), 16)));
            seqRanges.add(KeyRange.prefix(Arrays.copyOf(seqSpo.get(i), 8)));
        }

        final double tInlineScan = measureScan(rdbInline, "spo", scanLimit, false, 0);
        final double tHashScanNoDecode = measureScan(rdbHash, "spo", scanLimit, false, 16);
        final double tHashScanDecode = measureScan(rdbHash, "spo", scanLimit, true, 16);
        final double tSeqScanNoDecode = measureScan(rdbSeq, "spo", scanLimit, false, 8);
        final double tSeqScanDecode = measureScan(rdbSeq, "spo", scanLimit, true, 8);

        final double tInlineJoin = measureBatchLookup(rdbInline, "spo", inlineRanges, false, 0);
        final double tHashJoinNoDecode = measureBatchLookup(rdbHash, "spo", hashRanges, false, 16);
        final double tHashJoinDecode = measureBatchLookup(rdbHash, "spo", hashRanges, true, 16);
        final double tSeqJoinNoDecode = measureBatchLookup(rdbSeq, "spo", seqRanges, false, 8);
        final double tSeqJoinDecode = measureBatchLookup(rdbSeq, "spo", seqRanges, true, 8);

        System.out.println("------------------------------------------------------------------------------------");
        System.out.printf(Locale.ROOT, "SPEED BENCHMARK (RocksDB compacted, 1 warm-up + 3 timed median):%n");
        System.out.printf(Locale.ROOT, "  1) Sequential SPO scan (%,d rows):%n", scanLimit);
        System.out.printf(Locale.ROOT, "     Inline (full terms decoded)   : %7.1f ms (1.00x)%n", tInlineScan);
        System.out.printf(Locale.ROOT, "     Hash128 (IDs only, no decode) : %7.1f ms (%.2fx)%n", tHashScanNoDecode, tInlineScan / tHashScanNoDecode);
        System.out.printf(Locale.ROOT, "     Hash128 (+ id2term decode)    : %7.1f ms (%.2fx)%n", tHashScanDecode, tInlineScan / tHashScanDecode);
        System.out.printf(Locale.ROOT, "     Seq64   (IDs only, no decode) : %7.1f ms (%.2fx)%n", tSeqScanNoDecode, tInlineScan / tSeqScanNoDecode);
        System.out.printf(Locale.ROOT, "     Seq64   (+ id2term decode)    : %7.1f ms (%.2fx)%n", tSeqScanDecode, tInlineScan / tSeqScanDecode);
        System.out.printf(Locale.ROOT, "  2) Batched star lookups (%,d subject ranges on SPO):%n", lookupCount);
        System.out.printf(Locale.ROOT, "     Inline (full terms decoded)   : %7.1f ms (1.00x)%n", tInlineJoin);
        System.out.printf(Locale.ROOT, "     Hash128 (IDs only, no decode) : %7.1f ms (%.2fx)%n", tHashJoinNoDecode, tInlineJoin / tHashJoinNoDecode);
        System.out.printf(Locale.ROOT, "     Hash128 (+ id2term decode)    : %7.1f ms (%.2fx)%n", tHashJoinDecode, tInlineJoin / tHashJoinDecode);
        System.out.printf(Locale.ROOT, "     Seq64   (IDs only, no decode) : %7.1f ms (%.2fx)%n", tSeqJoinNoDecode, tInlineJoin / tSeqJoinNoDecode);
        System.out.printf(Locale.ROOT, "     Seq64   (+ id2term decode)    : %7.1f ms (%.2fx)%n", tSeqJoinDecode, tInlineJoin / tSeqJoinDecode);
    }

    private static double measureScan(final Path dir, final String table, final int limit,
            final boolean decodeDict, final int idLen) {
        try (RocksStore store = RocksStore.open(dir)) {
            final double[] times = new double[4];
            for (int r = 0; r < 4; r++) {
                final long t0 = System.nanoTime();
                long checksum = 0;
                final List<KeyRange> toDecode = decodeDict ? new ArrayList<>(4096) : null;
                final Set<DictKey> seen = decodeDict ? new HashSet<>(8192) : null;
                try (CellScanner sc = store.scan(table, KeyRange.all(), ScanSpec.builder(Auths.NONE).build())) {
                    int count = 0;
                    while (sc.hasNext() && count < limit) {
                        final byte[] row = sc.next().row();
                        checksum += row.length;
                        if (decodeDict) {
                            // Collect unique subject IDs (and dict object IDs) for batched id2term decode
                            final byte[] sid = Arrays.copyOf(row, idLen);
                            if (seen.add(new DictKey(sid))) {
                                toDecode.add(KeyRange.row(sid));
                            }
                            if (row.length > 2 * idLen && row[2 * idLen] == 0) {
                                final byte[] oid = Arrays.copyOfRange(row, 2 * idLen + 1, 3 * idLen + 1);
                                if (seen.add(new DictKey(oid))) {
                                    toDecode.add(KeyRange.row(oid));
                                }
                            }
                            if (toDecode.size() >= 4096) {
                                checksum += decodeBatch(store, toDecode);
                                toDecode.clear();
                            }
                        } else if (idLen == 0) {
                            // Inline string extraction (subject + predicate + object)
                            final int s1 = indexOf(row, (byte) 0, 0);
                            final int s2 = indexOf(row, (byte) 0, s1 + 1);
                            checksum += new String(row, 0, s1, StandardCharsets.UTF_8).length()
                                    + new String(row, s2 + 1, Math.max(0, row.length - s2 - 3), StandardCharsets.UTF_8).length();
                        }
                        count++;
                    }
                }
                if (decodeDict && !toDecode.isEmpty()) {
                    checksum += decodeBatch(store, toDecode);
                }
                if (checksum == -1) System.out.println(checksum);
                times[r] = (System.nanoTime() - t0) / 1e6;
            }
            final double[] timed = Arrays.copyOfRange(times, 1, 4);
            Arrays.sort(timed);
            return timed[1];
        }
    }

    private static double measureBatchLookup(final Path dir, final String table, final List<KeyRange> ranges,
            final boolean decodeDict, final int idLen) {
        try (RocksStore store = RocksStore.open(dir)) {
            final double[] times = new double[4];
            for (int r = 0; r < 4; r++) {
                final long t0 = System.nanoTime();
                long checksum = 0;
                final List<KeyRange> toDecode = decodeDict ? new ArrayList<>(4096) : null;
                final Set<DictKey> seen = decodeDict ? new HashSet<>(8192) : null;
                try (CellScanner sc = store.batchScan(table, ranges, ScanSpec.builder(Auths.NONE).build())) {
                    while (sc.hasNext()) {
                        final byte[] row = sc.next().row();
                        checksum += row.length;
                        if (decodeDict) {
                            if (row.length > 2 * idLen && row[2 * idLen] == 0) {
                                final byte[] oid = Arrays.copyOfRange(row, 2 * idLen + 1, 3 * idLen + 1);
                                if (seen.add(new DictKey(oid))) {
                                    toDecode.add(KeyRange.row(oid));
                                }
                            }
                            if (toDecode.size() >= 4096) {
                                checksum += decodeBatch(store, toDecode);
                                toDecode.clear();
                            }
                        } else if (idLen == 0) {
                            final int s1 = indexOf(row, (byte) 0, 0);
                            final int s2 = indexOf(row, (byte) 0, s1 + 1);
                            checksum += new String(row, s2 + 1, Math.max(0, row.length - s2 - 3), StandardCharsets.UTF_8).length();
                        }
                    }
                }
                if (decodeDict && !toDecode.isEmpty()) {
                    checksum += decodeBatch(store, toDecode);
                }
                if (checksum == -1) System.out.println(checksum);
                times[r] = (System.nanoTime() - t0) / 1e6;
            }
            final double[] timed = Arrays.copyOfRange(times, 1, 4);
            Arrays.sort(timed);
            return timed[1];
        }
    }

    private static long decodeBatch(final RocksStore store, final List<KeyRange> ids) {
        long sum = 0;
        try (CellScanner sc = store.batchScan("id2term", ids, ScanSpec.builder(Auths.NONE).build())) {
            while (sc.hasNext()) {
                final byte[] v = sc.next().value();
                sum += new String(v, StandardCharsets.UTF_8).length();
            }
        }
        return sum;
    }

    private static long buildRocks(final Path dir, final List<byte[]> spo, final List<byte[]> po,
            final List<byte[]> osp, final List<byte[]> visList,
            final Map<LabelledDictKey, byte[]> idVisToTerm, final boolean withTerm2Id) throws Exception {
        Files.createDirectories(dir);
        try (RocksStore store = RocksStore.open(dir)) {
            for (final String t : List.of("spo", "po", "osp")) {
                store.tables().create(t, TableKind.STATEMENTS);
            }
            if (idVisToTerm != null) {
                store.tables().create("id2term", TableKind.METADATA);
                if (withTerm2Id) {
                    store.tables().create("term2id", TableKind.METADATA);
                }
            }
            try (CellWriter w = store.newWriter(WriterOptions.DEFAULT)) {
                for (int i = 0; i < spo.size(); i++) {
                    final byte[] vis = visList.get(i);
                    w.table("spo").write(new RowMutation(spo.get(i)).put(EMPTY, EMPTY, vis, EMPTY));
                    w.table("po").write(new RowMutation(po.get(i)).put(EMPTY, EMPTY, vis, EMPTY));
                    w.table("osp").write(new RowMutation(osp.get(i)).put(EMPTY, EMPTY, vis, EMPTY));
                    if ((i & 0x3FFF) == 0x3FFF) {
                        w.flush();
                    }
                }
                if (idVisToTerm != null) {
                    int c = 0;
                    for (final Map.Entry<LabelledDictKey, byte[]> e : idVisToTerm.entrySet()) {
                        final byte[] id = e.getKey().id();
                        final byte[] vis = e.getKey().vis();
                        final byte[] term = e.getValue();
                        w.table("id2term").write(new RowMutation(id).put(CF_D, EMPTY, vis, term));
                        if (withTerm2Id) {
                            w.table("term2id").write(new RowMutation(term).put(CF_D, EMPTY, vis, id));
                        }
                        if ((++c & 0x3FFF) == 0) {
                            w.flush();
                        }
                    }
                }
                w.flush();
            }
            for (final String t : store.tables().list()) {
                store.compact(t);
            }
        }
        return dirSize(dir);
    }

    private static long writeRFile(final Path file, final List<byte[]> rows, final List<byte[]> visList,
            final List<byte[]> vals) throws Exception {
        final Integer[] idx = new Integer[rows.size()];
        for (int i = 0; i < idx.length; i++) idx[i] = i;
        Arrays.sort(idx, (a, b) -> {
            final int c = Arrays.compareUnsigned(rows.get(a), rows.get(b));
            return c != 0 ? c : Arrays.compareUnsigned(visList.get(a), visList.get(b));
        });
        final Configuration conf = new Configuration();
        final FileSystem fs = FileSystem.getLocal(conf);
        try (RFileWriter w = RFile.newWriter().to(file.toString()).withFileSystem(fs).build()) {
            w.startDefaultLocalityGroup();
            Key prev = null;
            for (final int i : idx) {
                final Key k = new Key(rows.get(i), EMPTY, EMPTY, visList.get(i), 1L);
                if (prev != null && k.equals(prev)) continue;
                prev = k;
                w.append(k, vals == null ? new Value(EMPTY) : new Value(vals.get(i)));
            }
        }
        return Files.size(file);
    }

    private static long writeDictRFile(final Path file, final Map<LabelledDictKey, byte[]> idVisToTerm,
            final boolean reverse) throws Exception {
        final List<Map.Entry<LabelledDictKey, byte[]>> list = new ArrayList<>(idVisToTerm.entrySet());
        list.sort((a, b) -> {
            final byte[] ka = reverse ? a.getValue() : a.getKey().id();
            final byte[] kb = reverse ? b.getValue() : b.getKey().id();
            final int c = Arrays.compareUnsigned(ka, kb);
            return c != 0 ? c : Arrays.compareUnsigned(a.getKey().vis(), b.getKey().vis());
        });
        final Configuration conf = new Configuration();
        final FileSystem fs = FileSystem.getLocal(conf);
        try (RFileWriter w = RFile.newWriter().to(file.toString()).withFileSystem(fs).build()) {
            w.startDefaultLocalityGroup();
            Key prev = null;
            for (final Map.Entry<LabelledDictKey, byte[]> e : list) {
                final byte[] row = reverse ? e.getValue() : e.getKey().id();
                final byte[] val = reverse ? e.getKey().id() : e.getValue();
                final Key k = new Key(row, CF_D, EMPTY, e.getKey().vis(), 1L);
                if (prev != null && k.equals(prev)) continue;
                prev = k;
                w.append(k, new Value(val));
            }
        }
        return Files.size(file);
    }

    private static byte[] internHash(final byte[] term, final Map<DictKey, byte[]> map, final MessageDigest md) {
        final DictKey dk = new DictKey(term);
        byte[] id = map.get(dk);
        if (id == null) {
            id = hash128(md, term);
            map.put(dk, id);
        }
        return id;
    }

    private static long internSeq(final byte[] term, final Map<DictKey, Long> map, final List<byte[]> list) {
        final DictKey dk = new DictKey(term);
        Long id = map.get(dk);
        if (id == null) {
            id = (long) list.size();
            list.add(term);
            map.put(dk, id);
        }
        return id;
    }

    private static byte[] extractInlineObj(final byte[] spoRow) {
        final int s1 = indexOf(spoRow, (byte) 0, 0);
        final int s2 = indexOf(spoRow, (byte) 0, s1 + 1);
        return Arrays.copyOfRange(spoRow, s2 + 1, spoRow.length);
    }

    private static byte[] prefixTag(final byte tag, final byte[] body) {
        final byte[] out = new byte[body.length + 1];
        out[0] = tag;
        System.arraycopy(body, 0, out, 1, body.length);
        return out;
    }

    private static int indexOf(final byte[] arr, final byte target, final int from) {
        for (int i = from; i < arr.length; i++) {
            if (arr[i] == target) return i;
        }
        return arr.length;
    }

    private static long dirSize(final Path dir) throws Exception {
        try (var s = Files.walk(dir)) {
            return s.filter(Files::isRegularFile).mapToLong(p -> {
                try { return Files.size(p); } catch (Exception e) { return 0L; }
            }).sum();
        }
    }

    private static void deleteDir(final Path dir) throws Exception {
        if (!Files.exists(dir)) return;
        try (var s = Files.walk(dir)) {
            for (final Path p : s.sorted((a, b) -> b.compareTo(a)).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }
}
