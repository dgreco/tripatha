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
package org.tripatha.store.index;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;

import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.resolver.RyaContext;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.RowMutation;

/**
 * Key layout shared by the text and geo index tables:
 * <pre>
 * row        term-or-cell 0x00 predicate 0x00 subject 0x00 objectHash
 * family     graph IRI (empty for the default graph), as in spo
 * qualifier  spo qualifier (empty if none)
 * visibility the statement's visibility label
 * timestamp  the statement's timestamp (puts and deletes alike, as in spo)
 * value      empty
 * </pre>
 * Rows hold the subject, so no row grows without bound and tablets can split; the literal itself
 * is never copied (only its hash). Every hit is resolved against spo, so an index entry left
 * behind can cost time but never return a statement that isn't there.
 */
public final class IndexKeys {
    public static final char SEP = '\u0000';
    private static final byte[] EMPTY = new byte[0];
    private static final HexFormat HEX = HexFormat.of();

    private IndexKeys() {
    }

    /** A fresh SHA-256 digest instance for reuse across many {@link #docKey(RyaStatement, MessageDigest)} calls. */
    public static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** First 8 bytes of SHA-256 of the object's Tripatha encoding (value and type), as 16 hex digits. */
    public static String objectHash(final RyaType object) {
        return objectHash(object, sha256());
    }

    /** Same as {@link #objectHash(RyaType)}, reusing {@code sha} to avoid JCA lookups on every hit. */
    static String objectHash(final RyaType object, final MessageDigest sha) {
        try {
            final byte[][] parts = RyaContext.getInstance().serializeType(object);
            sha.reset();
            sha.update(parts[0]);
            sha.update(parts[1]);
            final byte[] digest = sha.digest();
            return HEX.formatHex(digest, 0, 8);
        } catch (final Exception e) {
            throw new IllegalArgumentException("Cannot encode " + object, e);
        }
    }

    public static DocKey docKey(final RyaStatement st) {
        return docKey(st, sha256());
    }

    static DocKey docKey(final RyaStatement st, final MessageDigest sha) {
        return new DocKey(st.getPredicate().getData(), st.getSubject().getData(), objectHash(st.getObject(), sha),
                st.getContext() == null ? "" : st.getContext().getData(),
                st.getQualifer() == null ? "" : st.getQualifer());
    }

    /**
     * Compares two {@link DocKey}s in the exact key order of a single-term index scan:
     * {@code predicate 0x00 subject 0x00 objectHash}, then family ({@code graph}), then qualifier.
     */
    static int compareDocKey(final DocKey a, final DocKey b) {
        int c = compareUnsignedUtf8(a.predicate(), b.predicate());
        if (c != 0) {
            return c;
        }
        c = compareUnsignedUtf8(a.subject(), b.subject());
        if (c != 0) {
            return c;
        }
        c = compareUnsignedUtf8(a.objectHash(), b.objectHash());
        if (c != 0) {
            return c;
        }
        c = compareUnsignedUtf8(a.graph(), b.graph());
        if (c != 0) {
            return c;
        }
        c = compareUnsignedUtf8(a.qualifier(), b.qualifier());
        return c != 0 ? c : compareUnsignedUtf8(a.visibility(), b.visibility());
    }

    /** Unsigned UTF-8 byte comparison without allocating when the first differing character is below U+D800. */
    static int compareUnsignedUtf8(final String a, final String b) {
        if (a == b) {
            return 0;
        }
        final int n = Math.min(a.length(), b.length());
        for (int i = 0; i < n; i++) {
            final char c1 = a.charAt(i);
            final char c2 = b.charAt(i);
            if (c1 != c2) {
                if (c1 < 0xD800 && c2 < 0xD800) {
                    return c1 - c2;
                }
                return Arrays.compareUnsigned(utf8(a), utf8(b));
            }
        }
        return Integer.compare(a.length(), b.length());
    }

    public static String row(final String termOrCell, final DocKey doc) {
        return termOrCell + SEP + doc.predicate() + SEP + doc.subject() + SEP + doc.objectHash();
    }

    /** The term or cell an index entry belongs to. */
    public static String term(final Cell cell) {
        final String row = new String(cell.row(), StandardCharsets.UTF_8);
        return row.substring(0, row.indexOf(SEP));
    }

    public static DocKey docKey(final Cell cell) {
        return docKey(cell, null);
    }

    static DocKey docKey(final Cell cell, final String knownPredicate) {
        return docKey(cell, knownPredicate, false);
    }

    static DocKey docKey(final Cell cell, final String knownPredicate, final boolean includeVisibility) {
        final String row = new String(cell.row(), StandardCharsets.UTF_8);
        final int a = row.indexOf(SEP);
        final int b = row.indexOf(SEP, a + 1);
        final int c = row.indexOf(SEP, b + 1);
        if (a < 0 || b < 0 || c < 0) {
            throw new IllegalArgumentException("Not an index row: " + row);
        }
        final String pred = knownPredicate != null ? knownPredicate : row.substring(a + 1, b);
        final byte[] cf = cell.family();
        final byte[] cq = cell.qualifier();
        final byte[] cv = includeVisibility ? cell.visibility() : EMPTY;
        return new DocKey(pred, row.substring(b + 1, c), row.substring(c + 1),
                cf.length == 0 ? "" : new String(cf, StandardCharsets.UTF_8),
                cq.length == 0 ? "" : new String(cq, StandardCharsets.UTF_8),
                cv.length == 0 ? "" : new String(cv, StandardCharsets.ISO_8859_1));
    }

    /** Puts (or deletes) for a statement indexed under {@code terms}. */
    public static List<RowMutation> mutations(final Collection<String> terms, final RyaStatement st, final boolean delete) {
        return mutations(terms, st, delete, EMPTY);
    }

    /** Puts (or deletes) for a statement indexed under {@code terms}, with {@code value} on puts. */
    public static List<RowMutation> mutations(final Collection<String> terms, final RyaStatement st,
            final boolean delete, final byte[] value) {
        if (terms.isEmpty()) {
            return List.of();
        }
        final DocKey doc = docKey(st);
        final byte[] cf = doc.graph().isEmpty() ? EMPTY : utf8(doc.graph());
        final byte[] cq = doc.qualifier().isEmpty() ? EMPTY : utf8(doc.qualifier());
        final byte[] cv = st.getColumnVisibility();
        final long ts = st.getTimestamp();
        final byte[] val = value == null ? EMPTY : value;
        final List<RowMutation> out = new ArrayList<>(terms.size());
        for (final String term : terms) {
            final RowMutation m = new RowMutation(utf8(row(term, doc)));
            if (delete) {
                m.delete(cf, cq, cv, ts);
            } else {
                m.put(cf, cq, cv, ts, val);
            }
            out.add(m);
        }
        return out;
    }

    /** Every entry of one exact term (or cell), optionally only for one predicate. */
    public static KeyRange termRange(final String term, final String predicate) {
        return KeyRange.prefix(utf8(predicate == null ? term + SEP : term + SEP + predicate + SEP));
    }

    /**
     * Entries of one exact term and predicate whose subject lies in {@code [fromSubject, toSubject)}
     * in unsigned UTF-8 byte order; a null bound is open. Used to slice a sorted text merge across
     * threads at {@code spo}'s split points (ARCH.md 20.3.11, O66a).
     */
    public static KeyRange termSubjectRange(final String term, final String predicate,
            final byte[] fromSubject, final byte[] toSubject) {
        if (predicate == null) {
            throw new IllegalArgumentException("predicate is required for a subject-sliced term range");
        }
        final byte[] prefix = utf8(term + SEP + predicate + SEP);
        if (fromSubject == null && toSubject == null) {
            return KeyRange.prefix(prefix);
        }
        final byte[] start = fromSubject == null ? prefix : concatWithZero(prefix, fromSubject);
        final byte[] end = toSubject == null ? KeyRange.prefix(prefix).end() : concatWithZero(prefix, toSubject);
        return KeyRange.rows(start, true, end, false);
    }

    private static byte[] concatWithZero(final byte[] prefix, final byte[] subject) {
        final byte[] out = new byte[prefix.length + subject.length + 1];
        System.arraycopy(prefix, 0, out, 0, prefix.length);
        System.arraycopy(subject, 0, out, prefix.length, subject.length);
        return out;
    }

    /** Every entry whose term (or cell) starts with {@code prefix}. */
    public static KeyRange prefixRange(final String prefix) {
        return KeyRange.prefix(utf8(prefix));
    }

    /** The entry of one term for one stored statement (any visibility). */
    public static KeyRange entryRange(final String term, final DocKey doc) {
        return KeyRange.cell(utf8(row(term, doc)), utf8(doc.graph()), utf8(doc.qualifier()));
    }

    private static byte[] utf8(final String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
