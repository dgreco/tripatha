package org.tripatha.rdftriplestore.evaluation;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Value;

/**
 * One statement lookup, exactly as RDF4J passes it to
 * {@code TripleSource.getStatements(subject, predicate, object, contexts...)}. Null subject,
 * predicate or object are wildcards. Contexts follow RDF4J: empty means every graph, a
 * {@code null} element means the default graph.
 *
 * <p>Caches its {@link #hashCode()} at construction so repeated lookups across window dedup sets,
 * batch groups, result maps and the query-scoped lookup cache don't re-hash the component IRIs
 * and literals (ARCH.md 20.3.19, O51b).
 */
public final class LookupKey {
    private final Resource subject;
    private final IRI predicate;
    private final Value object;
    private final List<Resource> contexts;
    private final int hash;

    public LookupKey(final Resource subject, final IRI predicate, final Value object, final List<Resource> contexts) {
        this.subject = subject;
        this.predicate = predicate;
        this.object = object;
        this.contexts = contexts;
        int h = subject == null ? 0 : subject.hashCode();
        h = 31 * h + (predicate == null ? 0 : predicate.hashCode());
        h = 31 * h + (object == null ? 0 : object.hashCode());
        h = 31 * h + (contexts == null || contexts.isEmpty() ? 1 : contexts.hashCode());
        this.hash = h;
    }

    public Resource subject() {
        return subject;
    }

    public IRI predicate() {
        return predicate;
    }

    public Value object() {
        return object;
    }

    public List<Resource> contexts() {
        return contexts;
    }

    public static LookupKey of(final Resource subject, final IRI predicate, final Value object,
            final Resource... contexts) {
        final List<Resource> ctx = contexts == null || contexts.length == 0
                ? Collections.emptyList()
                : Collections.unmodifiableList(Arrays.asList(contexts.clone()));
        return new LookupKey(subject, predicate, object, ctx);
    }

    @Override
    public int hashCode() {
        return hash;
    }

    @Override
    public boolean equals(final Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof LookupKey other)) {
            return false;
        }
        return hash == other.hash
                && Objects.equals(subject, other.subject)
                && Objects.equals(predicate, other.predicate)
                && Objects.equals(object, other.object)
                && Objects.equals(contexts, other.contexts);
    }

    @Override
    public String toString() {
        return "LookupKey[subject=" + subject + ", predicate=" + predicate
                + ", object=" + object + ", contexts=" + contexts + ']';
    }
}
