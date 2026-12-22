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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;

/**
 * An ordered, concrete set of mutations ready to be journaled in {@code <prefix>txlog} and applied
 * to the store. Every {@link Add} carries a fixed timestamp and every {@link Delete} carries the
 * exact stored statement (timestamp and visibility included), so replaying a batch after a crash
 * is deterministic and idempotent across {@code spo}, {@code po}, {@code osp}, {@code graphs}, and
 * secondary indexes.
 *
 * <p>Journal format v2 also records the {@code lockScopes}, {@code bumpScopes}, and
 * {@code preCommitVersions} observed under the commit locks so crash recovery acquires the same
 * locks, advances the same optimistic versions, and refuses to replay superseded transactions.
 */
public record TxBatch(
        String txId,
        String auths,
        List<Entry> entries,
        List<String> lockScopes,
        List<String> bumpScopes,
        Map<String, Long> preCommitVersions) {

    public TxBatch {
        Objects.requireNonNull(txId, "txId");
        auths = auths == null ? "" : auths;
        entries = List.copyOf(entries);
        lockScopes = lockScopes == null ? List.of() : List.copyOf(lockScopes);
        bumpScopes = bumpScopes == null ? List.of() : List.copyOf(bumpScopes);
        preCommitVersions = preCommitVersions == null || preCommitVersions.isEmpty()
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(preCommitVersions));
    }

    /** Convenience constructor for batches without explicit coordination scopes (e.g. v1 records or tests). */
    public TxBatch(final String txId, final String auths, final List<Entry> entries) {
        this(txId, auths, entries, List.of(), List.of(), Map.of());
    }

    /** Returns a copy of this batch enriched with the commit's lock scopes, bump scopes, and pre-commit versions. */
    public TxBatch withCoordination(final Collection<String> locks, final Collection<String> bumps,
            final Map<String, Long> versions) {
        return new TxBatch(txId, auths, entries,
                locks == null ? List.of() : List.copyOf(locks),
                bumps == null ? List.of() : List.copyOf(bumps),
                versions == null ? Map.of() : versions);
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }

    /**
     * Returns the highest timestamp carried by any {@link Add} entry in this batch, or
     * {@link Long#MIN_VALUE} if the batch has no timestamped {@link Add} entries.
     */
    public long maxAddTimestamp() {
        long max = Long.MIN_VALUE;
        for (final Entry entry : entries) {
            if (entry instanceof Add add && add.statement().getTimestamp() != null) {
                final long ts = add.statement().getTimestamp();
                if (ts > max) {
                    max = ts;
                }
            }
        }
        return max;
    }

    /** The graphs this batch adds statements to; {@code null} stands for the default graph. */
    public Set<RyaIRI> addedGraphs() {
        final Set<RyaIRI> graphs = new LinkedHashSet<>();
        for (final Entry entry : entries) {
            if (entry instanceof Add add) {
                graphs.add(add.statement().getContext());
            }
        }
        return graphs;
    }

    /**
     * Returns a batch identical to this one except every {@link Add} entry whose timestamp is
     * below {@code minTimestamp} is stamped with {@code minTimestamp}. {@link Delete} entries keep
     * their exact original timestamps so deletes remain idempotent.
     */
    public TxBatch withMinAddTimestamp(final long minTimestamp) {
        if (minTimestamp == Long.MIN_VALUE) {
            return this;
        }
        boolean changed = false;
        final List<Entry> updated = new ArrayList<>(entries.size());
        for (final Entry entry : entries) {
            if (entry instanceof Add add) {
                final RyaStatement orig = add.statement();
                if (orig.getTimestamp() == null || orig.getTimestamp() < minTimestamp) {
                    final RyaStatement copy = new RyaStatement(orig.getSubject(), orig.getPredicate(),
                            orig.getObject(), orig.getContext(), orig.getQualifer(),
                            orig.getColumnVisibility(), orig.getValue(), minTimestamp);
                    updated.add(new Add(copy));
                    changed = true;
                    continue;
                }
            }
            updated.add(entry);
        }
        return changed ? new TxBatch(txId, auths, updated, lockScopes, bumpScopes, preCommitVersions) : this;
    }

    /**
     * Returns the lock scopes governing this batch: the explicitly recorded {@link #lockScopes()}
     * when present, or graph/wildcard scopes inferred from {@link #entries()} for legacy v1 or
     * synthetic journal records.
     */
    public Set<String> effectiveLockScopes() {
        if (!lockScopes.isEmpty()) {
            return new LinkedHashSet<>(lockScopes);
        }
        return inferGraphScopes();
    }

    /**
     * Returns the version scopes that must advance when this batch completes: the explicitly
     * recorded {@link #bumpScopes()} when present, or {@link #effectiveLockScopes()} otherwise.
     */
    public Set<String> effectiveBumpScopes() {
        if (!bumpScopes.isEmpty()) {
            return new LinkedHashSet<>(bumpScopes);
        }
        final Set<String> scopes = effectiveLockScopes();
        if (!scopes.isEmpty()) {
            final LinkedHashSet<String> visibilities = new LinkedHashSet<>();
            for (final Entry entry : entries) {
                if (entry instanceof Add add) {
                    visibilities.add(visibilityOf(add.statement()));
                } else if (entry instanceof Delete del) {
                    visibilities.add(visibilityOf(del.statement()));
                }
            }
            if (visibilities.isEmpty()) {
                visibilities.add("");
            }
            for (final String vis : visibilities) {
                scopes.add(TxLockManager.anyWriteScope(vis));
            }
        }
        return scopes;
    }

    private Set<String> inferGraphScopes() {
        final LinkedHashSet<String> scopes = new LinkedHashSet<>();
        final LinkedHashSet<String> visibilities = new LinkedHashSet<>();
        for (final Entry entry : entries) {
            if (entry instanceof Add add) {
                final String vis = visibilityOf(add.statement());
                visibilities.add(vis);
                scopes.add(TxLockManager.graphScope(add.statement().getContext(), vis));
            } else if (entry instanceof Delete del) {
                final String vis = visibilityOf(del.statement());
                visibilities.add(vis);
                scopes.add(TxLockManager.graphScope(del.statement().getContext(), vis));
            }
        }
        if (visibilities.isEmpty()) {
            visibilities.add("");
        }
        for (final Entry entry : entries) {
            if (entry instanceof Clear clear) {
                if (clear.graphs().isEmpty()) {
                    for (final String vis : visibilities) {
                        scopes.add(TxLockManager.allGraphsScope(vis));
                    }
                } else {
                    for (final RyaIRI graph : clear.graphs()) {
                        for (final String vis : visibilities) {
                            scopes.add(TxLockManager.graphScope(graph, vis));
                        }
                    }
                }
            }
        }
        return scopes;
    }

    private static String visibilityOf(final RyaStatement stmt) {
        final byte[] cv = stmt.getColumnVisibility();
        return cv == null || cv.length == 0 ? "" : new String(cv, StandardCharsets.UTF_8);
    }

    /** One ordered mutation inside a committed batch. */
    public sealed interface Entry permits Add, Delete, Clear {
    }

    /** Insert one concrete statement (timestamp fixed before journaling). */
    public record Add(RyaStatement statement) implements Entry {
        public Add {
            Objects.requireNonNull(statement, "statement");
        }
    }

    /** Delete one concrete stored statement (exact timestamp and visibility). */
    public record Delete(RyaStatement statement) implements Entry {
        public Delete {
            Objects.requireNonNull(statement, "statement");
        }
    }

    /**
     * Clear graphs: empty {@code graphs} clears all visible graphs; a {@code null} element clears
     * the default graph; non-null elements clear those named graphs.
     */
    public record Clear(List<RyaIRI> graphs) implements Entry {
        public Clear {
            // Preserve null elements (default graph) by copying into an unmodifiable ArrayList.
            graphs = Collections.unmodifiableList(new ArrayList<>(graphs));
        }
    }
}
