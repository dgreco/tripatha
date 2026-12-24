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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.api.resolver.RyaContext;
import org.tripatha.api.resolver.RyaTypeResolverException;

/**
 * Self-contained binary codec for {@link TxBatch} records stored in {@code <prefix>txlog}. Uses
 * length-prefixed UTF-8 strings (no 64 KB {@code writeUTF} limit) and delegates object encoding to
 * {@link RyaContext} so RDF 1.2 triple terms, directional language strings, custom datatypes, and
 * escaped control bytes round-trip losslessly.
 *
 * <p>Format v2 appends {@code lockScopes}, {@code bumpScopes}, and {@code preCommitVersions} so
 * crash recovery enforces the exact lock and version invariants of the original commit; v1 records
 * remain readable for rolling upgrades.
 *
 * <p>Format v3 is the <em>head</em> of a large entry: the transaction's id, labels, scopes and
 * versions and the number of its operations, without the operations. {@link TxJournal} stores it
 * where the entry goes and the whole entry (v2) in a row of its own, so that the many readers
 * which only need to know what a running commit touches don't read what it writes.
 */
public final class TxSerializer {
    private static final byte FORMAT_VERSION_V1 = 1;
    private static final byte FORMAT_VERSION_V2 = 2;
    private static final byte FORMAT_VERSION_HEAD = 3;
    /** The first byte of a head. */
    static final byte HEAD_VERSION = FORMAT_VERSION_HEAD;
    private static final byte TAG_ADD = 1;
    private static final byte TAG_DELETE = 2;
    private static final byte TAG_CLEAR = 3;

    private TxSerializer() {
    }

    /** Returns {@code true} if {@code payload} begins with a format version supported by this code. */
    public static boolean isKnownFormatVersion(final byte[] payload) {
        return payload != null && payload.length > 0
                && (payload[0] == FORMAT_VERSION_V1 || payload[0] == FORMAT_VERSION_V2
                        || payload[0] == FORMAT_VERSION_HEAD);
    }

    /** Whether {@code payload} is the head of an entry whose operations are stored elsewhere. */
    public static boolean isHead(final byte[] payload) {
        return payload != null && payload.length > 0 && payload[0] == FORMAT_VERSION_HEAD;
    }

    /**
     * What a head says about its entry.
     *
     * @param batch the entry's id, labels, scopes and versions, with no operations: never apply it
     * @param operations how many operations the entry has
     */
    public record Head(TxBatch batch, int operations) {
    }

    /** The head of {@code batch}: everything but its operations. */
    public static byte[] serializeHead(final TxBatch batch) {
        try {
            final ByteArrayOutputStream baos = new ByteArrayOutputStream(256);
            final DataOutputStream out = new DataOutputStream(baos);
            out.writeByte(FORMAT_VERSION_HEAD);
            writeString(out, batch.txId());
            writeString(out, batch.auths());
            out.writeInt(batch.entries().size());
            writeCoordination(out, batch);
            out.flush();
            return baos.toByteArray();
        } catch (final IOException e) {
            throw new RyaDAOException("Failed to serialize the head of transaction batch " + batch.txId(), e);
        }
    }

    /** Reads what {@link #serializeHead} wrote. */
    public static Head deserializeHead(final byte[] bytes) {
        try {
            final DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            final byte version = in.readByte();
            if (version != FORMAT_VERSION_HEAD) {
                throw new RyaDAOException("Not the head of a txlog entry: format version " + version);
            }
            final String txId = readString(in);
            final String auths = readString(in);
            final int operations = in.readInt();
            return new Head(readCoordination(in, txId, auths, List.of()), operations);
        } catch (final IOException e) {
            throw new RyaDAOException("Failed to deserialize the head of a transaction batch", e);
        }
    }

    private static void writeCoordination(final DataOutputStream out, final TxBatch batch) throws IOException {
        out.writeInt(batch.lockScopes().size());
        for (final String scope : batch.lockScopes()) {
            writeString(out, scope);
        }
        out.writeInt(batch.bumpScopes().size());
        for (final String scope : batch.bumpScopes()) {
            writeString(out, scope);
        }
        out.writeInt(batch.preCommitVersions().size());
        for (final Map.Entry<String, Long> e : batch.preCommitVersions().entrySet()) {
            writeString(out, e.getKey());
            out.writeLong(e.getValue());
        }
    }

    private static TxBatch readCoordination(final DataInputStream in, final String txId, final String auths,
            final List<TxBatch.Entry> entries) throws IOException {
        final int lockCount = in.readInt();
        final List<String> lockScopes = new ArrayList<>(lockCount);
        for (int i = 0; i < lockCount; i++) {
            lockScopes.add(readString(in));
        }
        final int bumpCount = in.readInt();
        final List<String> bumpScopes = new ArrayList<>(bumpCount);
        for (int i = 0; i < bumpCount; i++) {
            bumpScopes.add(readString(in));
        }
        final int verCount = in.readInt();
        final Map<String, Long> preCommitVersions = new LinkedHashMap<>(verCount);
        for (int i = 0; i < verCount; i++) {
            preCommitVersions.put(readString(in), in.readLong());
        }
        return new TxBatch(txId, auths, entries, lockScopes, bumpScopes, preCommitVersions);
    }

    public static byte[] serialize(final TxBatch batch) {
        try {
            final ByteArrayOutputStream baos = new ByteArrayOutputStream(256);
            final DataOutputStream out = new DataOutputStream(baos);
            out.writeByte(FORMAT_VERSION_V2);
            writeString(out, batch.txId());
            writeString(out, batch.auths());
            out.writeInt(batch.entries().size());
            for (final TxBatch.Entry entry : batch.entries()) {
                switch (entry) {
                    case TxBatch.Add add -> {
                        out.writeByte(TAG_ADD);
                        writeStatement(out, add.statement());
                    }
                    case TxBatch.Delete del -> {
                        out.writeByte(TAG_DELETE);
                        writeStatement(out, del.statement());
                    }
                    case TxBatch.Clear clear -> {
                        out.writeByte(TAG_CLEAR);
                        out.writeInt(clear.graphs().size());
                        for (final RyaIRI graph : clear.graphs()) {
                            writeNullableString(out, graph == null ? null : graph.getData());
                        }
                    }
                }
            }
            writeCoordination(out, batch);
            out.flush();
            return baos.toByteArray();
        } catch (final IOException | RyaTypeResolverException e) {
            throw new RyaDAOException("Failed to serialize transaction batch " + batch.txId(), e);
        }
    }

    public static TxBatch deserialize(final byte[] bytes) {
        try {
            final DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            final byte version = in.readByte();
            if (version == FORMAT_VERSION_HEAD) {
                // Never as a batch: it would look like a commit that changes nothing.
                throw new RyaDAOException("A txlog entry's head has no operations: read it with deserializeHead");
            }
            if (version != FORMAT_VERSION_V1 && version != FORMAT_VERSION_V2) {
                throw new RyaDAOException("Unsupported txlog format version: " + version);
            }
            final String txId = readString(in);
            final String auths = readString(in);
            final int count = in.readInt();
            final List<TxBatch.Entry> entries = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                final byte tag = in.readByte();
                switch (tag) {
                    case TAG_ADD -> entries.add(new TxBatch.Add(readStatement(in)));
                    case TAG_DELETE -> entries.add(new TxBatch.Delete(readStatement(in)));
                    case TAG_CLEAR -> {
                        final int graphsCount = in.readInt();
                        final List<RyaIRI> graphs = new ArrayList<>(graphsCount);
                        for (int g = 0; g < graphsCount; g++) {
                            final String iri = readNullableString(in);
                            graphs.add(iri == null ? null : new RyaIRI(iri));
                        }
                        entries.add(new TxBatch.Clear(graphs));
                    }
                    default -> throw new RyaDAOException("Unknown txlog entry tag: " + tag);
                }
            }
            if (version == FORMAT_VERSION_V1) {
                return new TxBatch(txId, auths, entries);
            }
            return readCoordination(in, txId, auths, entries);
        } catch (final IOException | RyaTypeResolverException e) {
            throw new RyaDAOException("Failed to deserialize transaction batch", e);
        }
    }

    private static void writeStatement(final DataOutputStream out, final RyaStatement stmt)
            throws IOException, RyaTypeResolverException {
        writeString(out, stmt.getSubject().getData());
        writeString(out, stmt.getPredicate().getData());
        final byte[] objBytes = RyaContext.getInstance().serialize(stmt.getObject());
        writeBytes(out, objBytes);
        writeNullableString(out, stmt.getContext() == null ? null : stmt.getContext().getData());
        writeNullableString(out, stmt.getQualifer());
        writeBytes(out, stmt.getColumnVisibility());
        writeBytes(out, stmt.getValue());
        final Long ts = stmt.getTimestamp();
        out.writeBoolean(ts != null);
        if (ts != null) {
            out.writeLong(ts);
        }
    }

    private static RyaStatement readStatement(final DataInputStream in)
            throws IOException, RyaTypeResolverException {
        final RyaIRI subject = new RyaIRI(readString(in));
        final RyaIRI predicate = new RyaIRI(readString(in));
        final byte[] objBytes = readBytes(in);
        final RyaType object = RyaContext.getInstance().deserialize(objBytes);
        final String ctx = readNullableString(in);
        final RyaIRI context = ctx == null ? null : new RyaIRI(ctx);
        final String qualifier = readNullableString(in);
        final byte[] cv = readBytes(in);
        final byte[] value = readBytes(in);
        final Long ts = in.readBoolean() ? in.readLong() : null;
        return new RyaStatement(subject, predicate, object, context, qualifier, cv, value, ts);
    }

    private static void writeNullableString(final DataOutputStream out, final String value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        writeString(out, value);
    }

    private static String readNullableString(final DataInputStream in) throws IOException {
        final int len = in.readInt();
        if (len < 0) {
            return null;
        }
        final byte[] buf = in.readNBytes(len);
        if (buf.length != len) {
            throw new IOException("Truncated UTF-8 string in txlog");
        }
        return new String(buf, StandardCharsets.UTF_8);
    }

    private static void writeString(final DataOutputStream out, final String value) throws IOException {
        final byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(utf8.length);
        out.write(utf8);
    }

    private static String readString(final DataInputStream in) throws IOException {
        final String s = readNullableString(in);
        if (s == null) {
            throw new IOException("Unexpected null string in txlog");
        }
        return s;
    }

    private static void writeBytes(final DataOutputStream out, final byte[] bytes) throws IOException {
        if (bytes == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static byte[] readBytes(final DataInputStream in) throws IOException {
        final int len = in.readInt();
        if (len < 0) {
            return null;
        }
        final byte[] buf = in.readNBytes(len);
        if (buf.length != len) {
            throw new IOException("Truncated byte array in txlog");
        }
        return buf;
    }
}
