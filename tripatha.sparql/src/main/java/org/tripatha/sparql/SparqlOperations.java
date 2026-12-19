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
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.query.Operation;
import org.eclipse.rdf4j.query.Query;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.Update;
import org.eclipse.rdf4j.query.impl.SimpleDataset;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.RDFParseException;
import org.eclipse.rdf4j.rio.RDFParser;
import org.eclipse.rdf4j.rio.Rio;
import org.eclipse.rdf4j.rio.helpers.AbstractRDFHandler;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.StatementMetadata;
import org.tripatha.api.persist.RyaDAO;
import org.tripatha.api.resolver.RdfToRyaConversions;
import org.tripatha.rdftriplestore.RdfCloudTripleStore;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection;
import org.tripatha.store.trace.StoreTrace;

/** Owns each connection through evaluation, including streaming the last result. */
@Service
final class SparqlOperations {
    private final SailRepository repository;
    private final boolean adaptiveLookups;
    private final AtomicInteger activeQueries = new AtomicInteger();

    SparqlOperations(final SailRepository repository, final RyaProperties properties) {
        this.repository = repository;
        this.adaptiveLookups = properties.adaptiveLookups();
    }

    void query(final String text, final SparqlRequest request, final SparqlResults results) throws IOException {
        query(text, request, results, null);
    }

    void query(final String text, final SparqlRequest request, final SparqlResults results, final TraceChannel channel)
            throws IOException {
        try (SailRepositoryConnection conn = repository.getConnection()) {
            final Thread owner = Thread.currentThread();
            if (channel != null) {
                channel.setCancelHook(() -> {
                    try {
                        conn.close();
                    } catch (final RuntimeException ignored) {
                    }
                    owner.interrupt();
                });
            }
            try {
                final var conf = configureConnection(conn, request, false);
                final Query query = conn.prepareQuery(QueryLanguage.SPARQL, text);
                configureOperation(query, request);
                if (!adaptiveLookups) {
                    results.write(query);
                    return;
                }
                final int active = activeQueries.incrementAndGet();
                try {
                    final int processors = Runtime.getRuntime().availableProcessors();
                    conf.setJoinLookupThreads(lookupThreads(conf.getJoinLookupThreads(), processors, active));
                    conf.setJoinMergeSlices(lookupThreads(conf.getJoinMergeSlices(), processors, active));
                    results.write(query);
                } finally {
                    activeQueries.decrementAndGet();
                }
            } finally {
                if (channel != null) {
                    channel.clearCancelHook();
                    Thread.interrupted();
                }
            }
        }
    }

    /** A per-connection hint at evaluation time. A busy server can always run the lookup inline. */
    static int lookupThreads(final int maximum, final int processors, final int active) {
        return Math.min(maximum, Math.max(1, processors / active));
    }

    void update(final String text, final SparqlRequest request) {
        update(text, request, null);
    }

    void update(final String text, final SparqlRequest request, final TraceChannel channel) {
        try (SailRepositoryConnection conn = repository.getConnection()) {
            final Thread owner = Thread.currentThread();
            if (channel != null) {
                channel.setCancelHook(() -> {
                    try {
                        conn.close();
                    } catch (final RuntimeException ignored) {
                    }
                    owner.interrupt();
                });
            }
            try {
                configureConnection(conn, request, true);
                final Update update = conn.prepareUpdate(QueryLanguage.SPARQL, text);
                configureOperation(update, request);
                update.execute();
            } finally {
                if (channel != null) {
                    channel.clearCancelHook();
                    Thread.interrupted();
                }
            }
        }
    }

    private static final int INGEST_BATCH_SIZE = 50_000;

    /**
     * Streams RDF statements directly from {@code input} into {@link RyaDAO#add(java.util.Iterator)}
     * in {@value #INGEST_BATCH_SIZE}-statement batches (using {@code CounterBatch} O35), bypassing
     * per-statement Sail/SPARQL UPDATE parsing overhead.
     */
    long ingest(final InputStream input, final RDFFormat format, final String baseUri,
            final IRI defaultGraph, final String visibility) throws IOException {
        if (!(repository.getSail() instanceof RdfCloudTripleStore<?> sail)) {
            throw new IllegalStateException("Not a Tripatha repository");
        }
        final RyaDAO<?> dao = sail.getRyaDAO();
        final String cvString = visibility != null ? visibility : sail.getConf().getCv();
        final byte[] cv = cvString == null ? null : cvString.getBytes(StandardCharsets.UTF_8);
        final List<RyaStatement> batch = new ArrayList<>(Math.min(INGEST_BATCH_SIZE, 4096));
        final long[] count = { 0L };
        final RDFParser parser = Rio.createParser(format);
        parser.setRDFHandler(new AbstractRDFHandler() {
            @Override
            public void handleStatement(final Statement st) {
                final Resource ctx = st.getContext() != null ? st.getContext() : defaultGraph;
                batch.add(new RyaStatement(
                        RdfToRyaConversions.convertResource(st.getSubject()),
                        RdfToRyaConversions.convertIRI(st.getPredicate()),
                        RdfToRyaConversions.convertValue(st.getObject()),
                        RdfToRyaConversions.convertResource(ctx),
                        null, new StatementMetadata(), cv));
                count[0]++;
                if (batch.size() >= INGEST_BATCH_SIZE) {
                    dao.add(batch.iterator());
                    batch.clear();
                }
            }

            @Override
            public void endRDF() {
                if (!batch.isEmpty()) {
                    dao.add(batch.iterator());
                    batch.clear();
                }
            }
        });
        try {
            parser.parse(input, baseUri);
            dao.flush();
            return count[0];
        } catch (final RDFParseException e) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Malformed " + format.getName() + ": " + e.getMessage());
        }
    }

    private static RdfCloudTripleStoreConfiguration configureConnection(final SailRepositoryConnection conn,
            final SparqlRequest request, final boolean write) {
        if (!(conn.getSailConnection() instanceof RdfCloudTripleStoreConnection<?> tripatha)) {
            throw new IllegalStateException("Not a Tripatha repository");
        }
        final var conf = tripatha.getConf();
        conf.setAuths(request.authorizations().toArray(String[]::new));
        if (request.visibility() != null) {
            conf.setCv(request.visibility());
        }
        StoreTrace.note("settings", () -> "authorizations "
                + (request.authorizations().isEmpty() ? "none" : String.join(",", request.authorizations()))
                + (write && conf.getCv() != null ? ", writes labelled " + conf.getCv() : ""));
        return conf;
    }

    private static void configureOperation(final Operation operation, final SparqlRequest request) {
        if (request.timeoutSeconds() > 0) {
            operation.setMaxExecutionTime(request.timeoutSeconds());
        }
        if (!request.defaultGraphs().isEmpty() || !request.namedGraphs().isEmpty()) {
            final SimpleDataset dataset = new SimpleDataset();
            request.defaultGraphs().forEach(dataset::addDefaultGraph);
            request.namedGraphs().forEach(dataset::addNamedGraph);
            operation.setDataset(dataset);
        }
    }
}
