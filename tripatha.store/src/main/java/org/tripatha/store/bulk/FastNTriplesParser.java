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
package org.tripatha.store.bulk;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.GEO;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaSchema;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.domain.StatementMetadata;
import org.tripatha.api.utils.LiteralLanguageUtils;

/**
 * High-throughput, zero-regex UTF-8 byte-slice parser for N-Triples and N-Quads (O56).
 *
 * <p>Avoids per-line {@code BufferedReader} and RDF4J {@code Statement}/{@code SimpleLiteral}
 * allocations on the hot path while remaining 100% faithful to Tripatha's {@link RyaStatement}
 * representation (blank-node IRI namespace, directional language tags, XSD datatypes, full
 * Unicode {@code U+XXXX}/{@code U+XXXXXXXX} unescaping). Lines containing RDF 1.2 triple terms
 * ({@code <<(...)>>}) or non-trivial escapes inside IRIs delegate cleanly to the supplied
 * {@code fallback} parser (typically RDF4J Rio).
 */
public final class FastNTriplesParser {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final StatementMetadata EMPTY_META = new StatementMetadata();

    private static final Map<String, IRI> COMMON_DATATYPES = Map.ofEntries(
            Map.entry(XMLSchema.STRING.stringValue(), XMLSchema.STRING),
            Map.entry(XMLSchema.INTEGER.stringValue(), XMLSchema.INTEGER),
            Map.entry(XMLSchema.INT.stringValue(), XMLSchema.INT),
            Map.entry(XMLSchema.LONG.stringValue(), XMLSchema.LONG),
            Map.entry(XMLSchema.SHORT.stringValue(), XMLSchema.SHORT),
            Map.entry(XMLSchema.BYTE.stringValue(), XMLSchema.BYTE),
            Map.entry(XMLSchema.DOUBLE.stringValue(), XMLSchema.DOUBLE),
            Map.entry(XMLSchema.FLOAT.stringValue(), XMLSchema.FLOAT),
            Map.entry(XMLSchema.DECIMAL.stringValue(), XMLSchema.DECIMAL),
            Map.entry(XMLSchema.BOOLEAN.stringValue(), XMLSchema.BOOLEAN),
            Map.entry(XMLSchema.DATETIME.stringValue(), XMLSchema.DATETIME),
            Map.entry(XMLSchema.DATE.stringValue(), XMLSchema.DATE),
            Map.entry(XMLSchema.ANYURI.stringValue(), XMLSchema.ANYURI),
            Map.entry(GEO.WKT_LITERAL.stringValue(), GEO.WKT_LITERAL));

    private FastNTriplesParser() {
    }

    /**
     * Reads {@code in} into line-aligned UTF-8 {@code byte[]} chunks of approximately
     * {@code targetChunkBytes} and hands each chunk to {@code onChunk}. Each chunk ends on a
     * newline boundary (or EOF), so worker threads can parse chunks independently in parallel.
     */
    public static void readLineChunks(final InputStream in, final int targetChunkBytes,
            final Consumer<byte[]> onChunk) throws IOException {
        byte[] buf = new byte[targetChunkBytes + 65_536];
        int filled = 0;
        while (true) {
            if (filled == buf.length) {
                buf = Arrays.copyOf(buf, buf.length * 2);
            }
            final int n = in.read(buf, filled, buf.length - filled);
            if (n < 0) {
                if (filled > 0) {
                    onChunk.accept(Arrays.copyOf(buf, filled));
                }
                return;
            }
            filled += n;
            if (filled >= targetChunkBytes) {
                int split = filled - 1;
                while (split >= 0 && buf[split] != '\n') {
                    split--;
                }
                if (split >= 0) {
                    final int chunkLen = split + 1;
                    onChunk.accept(Arrays.copyOf(buf, chunkLen));
                    final int rem = filled - chunkLen;
                    if (rem > 0) {
                        System.arraycopy(buf, chunkLen, buf, 0, rem);
                    }
                    filled = rem;
                }
            }
        }
    }

    /**
     * Zero-allocation callback for fast-path lines whose subject and predicate are plain IRIs,
     * whose object is a plain IRI ({@code objectIsIri == true}) or an unescaped {@code xsd:string}
     * literal ({@code objectIsIri == false}) free of control bytes ({@code 0x00}/{@code 0x01}),
     * and whose optional graph is a plain IRI ({@code gLen > 0}) or absent ({@code gLen == 0}).
     */
    @FunctionalInterface
    public interface RawTripleConsumer {
        void accept(byte[] buf, int sOff, int sLen, int pOff, int pLen,
                int oOff, int oLen, boolean objectIsIri, int gOff, int gLen);
    }

    /**
     * Parses a line-aligned UTF-8 chunk with zero {@code String} or {@code RyaStatement}
     * allocations on standard IRI and plain-string triples, delegating blank nodes, typed/lang
     * literals, escapes, and RDF 1.2 triple terms to {@code slowOut}.
     */
    public static void parseChunkRaw(final byte[] chunk, final RyaIRI defaultGraph, final boolean forceGraph,
            final byte[] visibility, final Function<String, RyaStatement> fallback,
            final RawTripleConsumer fastOut, final Consumer<RyaStatement> slowOut) {
        final int len = chunk.length;
        int lineStart = 0;
        final StringBuilder unescapeBuf = new StringBuilder(128);
        while (lineStart < len) {
            int lineEnd = lineStart;
            while (lineEnd < len && chunk[lineEnd] != '\n') {
                lineEnd++;
            }
            final int nextLine = lineEnd < len ? lineEnd + 1 : len;
            if (lineEnd > lineStart && chunk[lineEnd - 1] == '\r') {
                lineEnd--;
            }
            final int p = skipWs(chunk, lineStart, lineEnd);
            if (p < lineEnd && chunk[p] != '#') {
                if (!tryParseRaw(chunk, p, lineEnd, forceGraph, fastOut)) {
                    final RyaStatement stmt = parseLine(chunk, p, lineEnd, defaultGraph, forceGraph,
                            visibility, unescapeBuf, fallback);
                    if (stmt != null) {
                        slowOut.accept(stmt);
                    }
                }
            }
            lineStart = nextLine;
        }
    }

    private static boolean tryParseRaw(final byte[] b, int pos, final int end, final boolean forceGraph,
            final RawTripleConsumer fastOut) {
        // Subject: <iri> with no escape and no 0x00/0x01
        if (b[pos] != '<') {
            return false;
        }
        final int sOff = pos + 1;
        final int sEnd = findCleanIriEnd(b, sOff, end);
        if (sEnd < 0) {
            return false;
        }
        pos = skipWs(b, sEnd + 1, end);
        if (pos >= end || b[pos] != '<') {
            return false;
        }

        // Predicate: <iri>
        final int pOff = pos + 1;
        final int pEnd = findCleanIriEnd(b, pOff, end);
        if (pEnd < 0) {
            return false;
        }
        pos = skipWs(b, pEnd + 1, end);
        if (pos >= end) {
            return false;
        }

        // Object: <iri> or unescaped plain "string"
        final int oOff;
        final int oEnd;
        final boolean objectIsIri;
        final byte ob = b[pos];
        if (ob == '<') {
            if (pos + 1 < end && b[pos + 1] == '<') {
                return false;
            }
            oOff = pos + 1;
            oEnd = findCleanIriEnd(b, oOff, end);
            if (oEnd < 0) {
                return false;
            }
            objectIsIri = true;
            pos = oEnd + 1;
        } else if (ob == '"') {
            oOff = pos + 1;
            int q = oOff;
            while (q < end) {
                final byte c = b[q];
                if (c == '"') {
                    break;
                }
                if (c == '\\' || c == 0 || c == 1) {
                    return false;
                }
                q++;
            }
            if (q >= end) {
                return false;
            }
            oEnd = q;
            pos = q + 1;
            if (pos < end && (b[pos] == '^' || b[pos] == '@')) {
                return false;
            }
            objectIsIri = false;
        } else {
            return false;
        }

        // Optional Graph and trailing '.'
        pos = skipWs(b, pos, end);
        int gOff = 0;
        int gLen = 0;
        if (pos < end && b[pos] != '.') {
            if (b[pos] != '<') {
                return false;
            }
            final int gStart = pos + 1;
            final int gEnd = findCleanIriEnd(b, gStart, end);
            if (gEnd < 0) {
                return false;
            }
            if (!forceGraph) {
                gOff = gStart;
                gLen = gEnd - gStart;
            }
            pos = skipWs(b, gEnd + 1, end);
        }
        if (pos >= end || b[pos] != '.') {
            return false;
        }
        fastOut.accept(b, sOff, sEnd - sOff, pOff, pEnd - pOff, oOff, oEnd - oOff, objectIsIri, gOff, gLen);
        return true;
    }

    private static int findCleanIriEnd(final byte[] b, int pos, final int end) {
        while (pos < end) {
            final byte c = b[pos];
            if (c == '>') {
                return pos;
            }
            if (c == '\\' || c == 0 || c == 1) {
                return -1;
            }
            pos++;
        }
        return -1;
    }

    /**
     * Parses every non-empty, non-comment statement in a line-aligned UTF-8 chunk.
     *
     * @param chunk line-aligned UTF-8 bytes
     * @param defaultGraph optional default graph (used when a line has no 4th term)
     * @param forceGraph if {@code true}, overrides any quad graph with {@code defaultGraph}
     * @param visibility optional cell visibility bytes (shared across emitted statements)
     * @param fallback optional single-line parser for RDF 1.2 triple terms or exotic syntax
     * @param out receives each parsed {@link RyaStatement}
     */
    public static void parseChunk(final byte[] chunk, final RyaIRI defaultGraph, final boolean forceGraph,
            final byte[] visibility, final Function<String, RyaStatement> fallback,
            final Consumer<RyaStatement> out) {
        final int len = chunk.length;
        int lineStart = 0;
        final StringBuilder unescapeBuf = new StringBuilder(128);
        while (lineStart < len) {
            int lineEnd = lineStart;
            while (lineEnd < len && chunk[lineEnd] != '\n') {
                lineEnd++;
            }
            final int nextLine = lineEnd < len ? lineEnd + 1 : len;
            if (lineEnd > lineStart && chunk[lineEnd - 1] == '\r') {
                lineEnd--;
            }
            final int p = skipWs(chunk, lineStart, lineEnd);
            if (p < lineEnd && chunk[p] != '#') {
                final RyaStatement stmt = parseLine(chunk, p, lineEnd, defaultGraph, forceGraph,
                        visibility, unescapeBuf, fallback);
                if (stmt != null) {
                    out.accept(stmt);
                }
            }
            lineStart = nextLine;
        }
    }

    /** Parses a single trimmed line starting at {@code pos} (non-whitespace, non-comment). */
    public static RyaStatement parseLine(final byte[] b, int pos, final int end,
            final RyaIRI defaultGraph, final boolean forceGraph, final byte[] visibility,
            final StringBuilder unescapeBuf, final Function<String, RyaStatement> fallback) {
        // ---- Subject ----
        final String subjStr;
        final byte sb = b[pos];
        if (sb == '<') {
            final int close = findIriEnd(b, pos + 1, end);
            if (close < 0) {
                return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
            }
            subjStr = new String(b, pos + 1, close - (pos + 1), StandardCharsets.UTF_8);
            pos = close + 1;
        } else if (sb == '_' && pos + 1 < end && b[pos + 1] == ':') {
            final int ws = findTokenEnd(b, pos + 2, end);
            subjStr = RyaSchema.BNODE_NAMESPACE + new String(b, pos + 2, ws - (pos + 2), StandardCharsets.UTF_8);
            pos = ws;
        } else {
            return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
        }

        pos = skipWs(b, pos, end);
        if (pos >= end || b[pos] != '<') {
            return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
        }

        // ---- Predicate ----
        final int predClose = findIriEnd(b, pos + 1, end);
        if (predClose < 0) {
            return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
        }
        final String predStr = new String(b, pos + 1, predClose - (pos + 1), StandardCharsets.UTF_8);
        pos = skipWs(b, predClose + 1, end);
        if (pos >= end) {
            return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
        }

        // ---- Object ----
        final RyaType obj;
        final byte ob = b[pos];
        if (ob == '<') {
            if (pos + 1 < end && b[pos + 1] == '<') {
                // RDF 1.2 triple term <<( ... )>>: delegate to Rio fallback.
                return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
            }
            final int close = findIriEnd(b, pos + 1, end);
            if (close < 0) {
                return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
            }
            obj = new RyaIRI(new String(b, pos + 1, close - (pos + 1), StandardCharsets.UTF_8));
            pos = close + 1;
        } else if (ob == '"') {
            final int litStart = pos + 1;
            int q = litStart;
            boolean hasEscape = false;
            while (q < end) {
                final byte c = b[q];
                if (c == '"') {
                    break;
                }
                if (c == '\\') {
                    hasEscape = true;
                    q += 2;
                    continue;
                }
                q++;
            }
            if (q >= end) {
                return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
            }
            final String lexical = hasEscape
                    ? unescapeLiteral(b, litStart, q, unescapeBuf)
                    : new String(b, litStart, q - litStart, StandardCharsets.UTF_8);
            if (lexical == null) {
                return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
            }
            pos = q + 1;
            if (pos + 1 < end && b[pos] == '^' && b[pos + 1] == '^') {
                pos += 2;
                if (pos >= end || b[pos] != '<') {
                    return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
                }
                final int dtClose = findIriEnd(b, pos + 1, end);
                if (dtClose < 0) {
                    return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
                }
                final String dtStr = new String(b, pos + 1, dtClose - (pos + 1), StandardCharsets.UTF_8);
                IRI dtIri = COMMON_DATATYPES.get(dtStr);
                if (dtIri == null) {
                    dtIri = VF.createIRI(dtStr);
                }
                obj = new RyaType(dtIri, lexical);
                pos = dtClose + 1;
            } else if (pos < end && b[pos] == '@') {
                final int tagStart = pos + 1;
                final int tagEnd = findTokenEnd(b, tagStart, end);
                final String tag = new String(b, tagStart, tagEnd - tagStart, StandardCharsets.UTF_8);
                final int dirIdx = tag.indexOf("--");
                if (dirIdx > 0) {
                    obj = new RyaType(RDF.DIRLANGSTRING, lexical, tag);
                } else {
                    obj = new RyaType(RDF.LANGSTRING, lexical, tag);
                }
                pos = tagEnd;
            } else {
                obj = new RyaType(lexical);
            }
        } else if (ob == '_' && pos + 1 < end && b[pos + 1] == ':') {
            final int ws = findTokenEnd(b, pos + 2, end);
            obj = new RyaIRI(RyaSchema.BNODE_NAMESPACE + new String(b, pos + 2, ws - (pos + 2), StandardCharsets.UTF_8));
            pos = ws;
        } else {
            return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
        }

        // ---- Optional Graph (N-Quads) and trailing '.' ----
        pos = skipWs(b, pos, end);
        RyaIRI context = defaultGraph;
        if (pos < end && b[pos] != '.') {
            final byte gb = b[pos];
            if (gb == '<') {
                final int close = findIriEnd(b, pos + 1, end);
                if (close < 0) {
                    return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
                }
                if (!forceGraph) {
                    context = new RyaIRI(new String(b, pos + 1, close - (pos + 1), StandardCharsets.UTF_8));
                }
                pos = skipWs(b, close + 1, end);
            } else if (gb == '_' && pos + 1 < end && b[pos + 1] == ':') {
                final int ws = findTokenEnd(b, pos + 2, end);
                if (!forceGraph) {
                    context = new RyaIRI(RyaSchema.BNODE_NAMESPACE
                            + new String(b, pos + 2, ws - (pos + 2), StandardCharsets.UTF_8));
                }
                pos = skipWs(b, ws, end);
            } else {
                return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
            }
        }
        if (pos >= end || b[pos] != '.') {
            return useFallback(b, pos, end, defaultGraph, forceGraph, visibility, fallback);
        }
        return new RyaStatement(new RyaIRI(subjStr), new RyaIRI(predStr), obj, context, null, EMPTY_META, visibility);
    }

    private static RyaStatement useFallback(final byte[] b, final int pos, final int end,
            final RyaIRI defaultGraph, final boolean forceGraph, final byte[] visibility,
            final Function<String, RyaStatement> fallback) {
        if (fallback == null) {
            throw new IllegalArgumentException("Malformed N-Triples/N-Quads line: "
                    + new String(b, Math.max(0, pos), Math.min(end - Math.max(0, pos), 200), StandardCharsets.UTF_8));
        }
        // Recover full line start for Rio fallback.
        int ls = pos;
        while (ls > 0 && b[ls - 1] != '\n') {
            ls--;
        }
        final String line = new String(b, ls, end - ls, StandardCharsets.UTF_8);
        final RyaStatement st = fallback.apply(line);
        if (st == null) {
            return null;
        }
        if (forceGraph || (st.getContext() == null && defaultGraph != null)) {
            st.setContext(defaultGraph);
        }
        if (visibility != null && visibility.length > 0) {
            st.setColumnVisibility(visibility);
        }
        return st;
    }

    private static int skipWs(final byte[] b, int pos, final int end) {
        while (pos < end) {
            final byte c = b[pos];
            if (c != ' ' && c != '\t') {
                break;
            }
            pos++;
        }
        return pos;
    }

    /** Finds closing {@code >} of an IRI; returns -1 if missing or if an escape backslash is present. */
    private static int findIriEnd(final byte[] b, int pos, final int end) {
        while (pos < end) {
            final byte c = b[pos];
            if (c == '>') {
                return pos;
            }
            if (c == '\\' || c == '<' || c == ' ' || c == '\t') {
                return -1;
            }
            pos++;
        }
        return -1;
    }

    private static int findTokenEnd(final byte[] b, int pos, final int end) {
        while (pos < end) {
            final byte c = b[pos];
            if (c == ' ' || c == '\t' || c == '.') {
                break;
            }
            pos++;
        }
        return pos;
    }

    /** Unescapes N-Triples string literal escapes; returns null if malformed (triggers Rio fallback). */
    private static String unescapeLiteral(final byte[] b, final int start, final int end, final StringBuilder out) {
        final String raw = new String(b, start, end - start, StandardCharsets.UTF_8);
        out.setLength(0);
        final int n = raw.length();
        for (int i = 0; i < n; i++) {
            final char c = raw.charAt(i);
            if (c != '\\') {
                out.append(c);
                continue;
            }
            if (++i >= n) {
                return null;
            }
            switch (raw.charAt(i)) {
                case 't' -> out.append('\t');
                case 'b' -> out.append('\b');
                case 'n' -> out.append('\n');
                case 'r' -> out.append('\r');
                case 'f' -> out.append('\f');
                case '"' -> out.append('"');
                case '\'' -> out.append('\'');
                case '\\' -> out.append('\\');
                case 'u' -> {
                    if (i + 4 >= n) {
                        return null;
                    }
                    final int cp = parseHex(raw, i + 1, 4);
                    if (cp < 0) {
                        return null;
                    }
                    out.append((char) cp);
                    i += 4;
                }
                case 'U' -> {
                    if (i + 8 >= n) {
                        return null;
                    }
                    final int cp = parseHex(raw, i + 1, 8);
                    if (cp < 0 || !Character.isValidCodePoint(cp)) {
                        return null;
                    }
                    out.appendCodePoint(cp);
                    i += 8;
                }
                default -> {
                    return null;
                }
            }
        }
        return out.toString();
    }

    private static int parseHex(final String s, final int offset, final int count) {
        int v = 0;
        for (int i = 0; i < count; i++) {
            final int d = Character.digit(s.charAt(offset + i), 16);
            if (d < 0) {
                return -1;
            }
            v = (v << 4) | d;
        }
        return v;
    }
}
