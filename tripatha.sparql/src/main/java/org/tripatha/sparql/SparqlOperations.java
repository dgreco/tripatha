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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

import org.eclipse.rdf4j.common.exception.ValidationException;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.impl.LinkedHashModel;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDF4J;
import org.eclipse.rdf4j.model.vocabulary.SHACL;
import org.eclipse.rdf4j.query.Operation;
import org.eclipse.rdf4j.query.Query;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.Update;
import org.eclipse.rdf4j.query.impl.EmptyBindingSet;
import org.eclipse.rdf4j.query.impl.SimpleDataset;
import org.eclipse.rdf4j.query.parser.ParsedQuery;
import org.eclipse.rdf4j.query.parser.QueryParserUtil;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.repository.RepositoryResult;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.RDFHandler;
import org.eclipse.rdf4j.rio.RDFParseException;
import org.eclipse.rdf4j.rio.RDFParser;
import org.eclipse.rdf4j.rio.Rio;
import org.eclipse.rdf4j.rio.helpers.AbstractRDFHandler;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.eclipse.rdf4j.sail.shacl.ShaclSail;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import jakarta.servlet.http.HttpServletResponse;
import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.StatementMetadata;
import org.tripatha.api.persist.RyaDAO;
import org.tripatha.api.resolver.RdfToRyaConversions;
import org.tripatha.rdftriplestore.RdfCloudTripleStore;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.trace.StoreTrace;

/** Owns each connection through evaluation, including streaming the last result. */
@Service
final class SparqlOperations {
    private final SailRepository repository;
    private final boolean adaptiveLookups;
    private final RyaProperties.Tx txSettings;
    private final Semaphore queryPermits;
    private final MetricsCollector metrics;
    private final QueryResultCache resultCache;
    private final AtomicInteger activeQueries = new AtomicInteger();

    SparqlOperations(final SailRepository repository, final RyaProperties properties,
            final MetricsCollector metrics, final QueryResultCache resultCache) {
        this.repository = repository;
        this.adaptiveLookups = properties.adaptiveLookups();
        this.txSettings = properties.tx() != null ? properties.tx() : RyaProperties.Tx.defaults();
        final int max = properties.sparql().maxConcurrentQueries();
        this.queryPermits = max > 0 ? new Semaphore(max) : null;
        this.metrics = metrics;
        this.resultCache = resultCache;
    }

    void query(final String text, final SparqlRequest request, final SparqlResults results) throws IOException {
        query(text, request, results, null);
    }

    void query(final String text, final SparqlRequest request, final SparqlResults results, final TraceChannel channel)
            throws IOException {
        if (queryPermits != null && !queryPermits.tryAcquire()) {
            metrics.queryRejected();
            throw new SparqlRequestException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Too many concurrent SPARQL queries (tripatha.sparql.max-concurrent-queries)");
        }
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
        } finally {
            if (queryPermits != null) {
                queryPermits.release();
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
        runWithConflictRetry(() -> {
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
                    if (txSettings.enabled()) {
                        conn.begin();
                        try {
                            update.execute();
                            conn.commit();
                        } catch (final RuntimeException e) {
                            rollbackQuietly(conn);
                            throw e;
                        }
                    } else {
                        update.execute();
                    }
                    resultCache.invalidate();
                } finally {
                    if (channel != null) {
                        channel.clearCancelHook();
                        Thread.interrupted();
                    }
                }
            }
            return null;
        });
    }

    private static final int INGEST_BATCH_SIZE = 50_000;

    /**
     * Streams RDF statements directly from {@code input} into {@link RyaDAO#add(java.util.Iterator)}
     * in {@value #INGEST_BATCH_SIZE}-statement batches (using {@code CounterBatch} O35), bypassing
     * per-statement Sail/SPARQL UPDATE parsing overhead.
     */
    long ingest(final InputStream input, final RDFFormat format, final String baseUri,
            final IRI defaultGraph, final String visibility) throws IOException {
        return ingest(input, format, baseUri, defaultGraph, false, visibility);
    }

    /**
     * Streams RDF statements directly from {@code input} into {@link RyaDAO#add(java.util.Iterator)}.
     *
     * @param forceGraph when {@code true} (W3C Graph Store Protocol), every statement is stored in
     *        {@code targetGraph} (or default graph if {@code null}), ignoring any embedded quad context.
     */
    long ingest(final InputStream input, final RDFFormat format, final String baseUri,
            final IRI targetGraph, final boolean forceGraph, final String visibility) throws IOException {
        if (!(repository.getSail() instanceof RdfCloudTripleStore<?> sail)) {
            throw new IllegalStateException("Not a Tripatha repository");
        }
        final RyaDAO<?> dao = sail.getRyaDAO();
        final String cvString = visibility != null ? visibility : sail.getConf().getCv();
        final byte[] cv = cvString == null ? null : cvString.getBytes(StandardCharsets.UTF_8);
        if (RDFFormat.NTRIPLES.equals(format) || RDFFormat.NQUADS.equals(format)) {
            return ingestFastLines(dao, input, format, targetGraph, forceGraph, cv);
        }
        final List<RyaStatement> batch = new ArrayList<>(Math.min(INGEST_BATCH_SIZE, 4096));
        final long[] count = { 0L };
        final RDFParser parser = Rio.createParser(format);
        parser.setRDFHandler(new AbstractRDFHandler() {
            @Override
            public void handleStatement(final Statement st) {
                final Resource ctx = forceGraph ? targetGraph : (st.getContext() != null ? st.getContext() : targetGraph);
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
            resultCache.invalidate();
            return count[0];
        } catch (final RDFParseException e) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Malformed " + format.getName() + ": " + e.getMessage());
        }
    }

    /**
     * Fast N-Triples / N-Quads streaming path for {@code POST /sparql/data} using
     * {@link org.tripatha.store.bulk.FastNTriplesParser} (zero per-line RDF4J allocations,
     * Rio fallback for RDF 1.2 triple terms or exotic syntax).
     */
    private long ingestFastLines(final RyaDAO<?> dao, final InputStream input, final RDFFormat format,
            final IRI targetGraph, final boolean forceGraph, final byte[] cv) throws IOException {
        final org.tripatha.api.domain.RyaIRI ryaGraph = RdfToRyaConversions.convertResource(targetGraph);
        final RDFParser rioFallback = Rio.createParser(format);
        final java.util.function.Function<String, RyaStatement> fallback = line -> {
            final RyaStatement[] out = { null };
            rioFallback.setRDFHandler(new AbstractRDFHandler() {
                @Override
                public void handleStatement(final Statement st) {
                    out[0] = RdfToRyaConversions.convertStatement(st);
                }
            });
            try {
                rioFallback.parse(new java.io.StringReader(line), "");
            } catch (final RDFParseException e) {
                throw new SparqlRequestException(HttpStatus.BAD_REQUEST,
                        "Malformed " + format.getName() + ": " + e.getMessage());
            } catch (final IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
            return out[0];
        };
        if (dao instanceof org.tripatha.store.RyaStoreDAO storeDao) {
            final long fastCount = storeDao.ingestLines(input, ryaGraph, forceGraph, cv, fallback);
            if (fastCount >= 0L) {
                resultCache.invalidate();
                return fastCount;
            }
        }
        final List<RyaStatement> batch = new ArrayList<>(Math.min(INGEST_BATCH_SIZE, 8192));
        final long[] count = { 0L };
        org.tripatha.store.bulk.FastNTriplesParser.readLineChunks(input, 2 << 20, chunk ->
                org.tripatha.store.bulk.FastNTriplesParser.parseChunk(chunk, ryaGraph, forceGraph, cv, fallback, st -> {
                    batch.add(st);
                    count[0]++;
                    if (batch.size() >= INGEST_BATCH_SIZE) {
                        dao.add(batch.iterator());
                        batch.clear();
                    }
                }));
        if (!batch.isEmpty()) {
            dao.add(batch.iterator());
            batch.clear();
        }
        dao.flush();
        resultCache.invalidate();
        return count[0];
    }

    /**
     * Streams all visible statements of {@code graph} ({@code null} for the default graph) to the
     * HTTP response in the negotiated {@code selected} RDF format.
     *
     * @return {@code false} if a named graph has no visible statements (caller sends 404); always
     *         {@code true} for the default graph.
     */
    boolean exportGraph(final IRI graph, final SparqlRequest request,
            final ContentNegotiation.Representation<RDFFormat> selected, final HttpServletResponse response)
            throws IOException {
        final Resource[] contexts = graph == null ? new Resource[] { null } : new Resource[] { graph };
        try (SailRepositoryConnection conn = repository.getConnection()) {
            configureConnection(conn, request, false);
            try (RepositoryResult<Statement> stmts = conn.getStatements(null, null, null, false, contexts)) {
                if (graph != null && !stmts.hasNext()) {
                    return false;
                }
                response.setContentType(selected.type().toString());
                final RDFHandler writer = BlankNodeOutput.wrap(Rio.createWriter(selected.format(), response.getOutputStream()));
                writer.startRDF();
                while (stmts.hasNext()) {
                    writer.handleStatement(stmts.next());
                }
                writer.endRDF();
                response.flushBuffer();
                return true;
            }
        }
    }

    /** @return whether a graph ({@code null} for default graph) exists / has visible statements. */
    boolean graphExists(final IRI graph, final SparqlRequest request) {
        if (graph == null) {
            return true;
        }
        try (SailRepositoryConnection conn = repository.getConnection()) {
            configureConnection(conn, request, false);
            return conn.hasStatement(null, null, null, false, graph);
        }
    }

    /**
     * Clears {@code graph} ({@code null} for the default graph) under the request's authorizations.
     *
     * @return {@code false} if a named graph had no visible statements (404 per W3C GSP §5.4).
     */
    boolean dropGraph(final IRI graph, final SparqlRequest request) {
        final Resource[] contexts = graph == null ? new Resource[] { null } : new Resource[] { graph };
        return runWithConflictRetry(() -> {
            try (SailRepositoryConnection conn = repository.getConnection()) {
                configureConnection(conn, request, true);
                if (txSettings.enabled()) {
                    conn.begin();
                    try {
                        if (graph != null && !conn.hasStatement(null, null, null, false, graph)) {
                            conn.rollback();
                            return false;
                        }
                        conn.clear(contexts);
                        conn.commit();
                    } catch (final RuntimeException e) {
                        rollbackQuietly(conn);
                        throw e;
                    }
                } else {
                    if (graph != null && !conn.hasStatement(null, null, null, false, graph)) {
                        return false;
                    }
                    conn.clear(contexts);
                }
                resultCache.invalidate();
                return true;
            }
        });
    }

    /**
     * Replaces {@code graph} ({@code null} for default graph) with statements streamed from
     * {@code input}. When transactions are enabled and the payload fits within {@code tx.max-buffer},
     * parses first and executes {@code clear + add} atomically in a single transaction with OCC
     * conflict retry so malformed input or concurrent PUTs never leave a half-cleared graph.
     */
    long replaceGraph(final IRI graph, final InputStream input, final RDFFormat format, final String baseUri,
            final String visibility, final SparqlRequest request) throws IOException {
        final Resource[] contexts = graph == null ? new Resource[] { null } : new Resource[] { graph };
        if (txSettings.enabled()) {
            final List<Statement> buffered = new ArrayList<>();
            final boolean[] overflowed = { false };
            final int limit = Math.max(1, txSettings.maxBuffer() - 1);
            final RDFParser parser = Rio.createParser(format);
            final long[] streamedCount = { 0L };
            final RyaDAO<?> dao = repository.getSail() instanceof RdfCloudTripleStore<?> sail ? sail.getRyaDAO() : null;
            final String cvString = visibility != null ? visibility
                    : (repository.getSail() instanceof RdfCloudTripleStore<?> s ? s.getConf().getCv() : null);
            final byte[] cv = cvString == null ? null : cvString.getBytes(StandardCharsets.UTF_8);
            final List<RyaStatement> streamBatch = new ArrayList<>();
            parser.setRDFHandler(new AbstractRDFHandler() {
                @Override
                public void handleStatement(final Statement st) {
                    if (!overflowed[0]) {
                        if (buffered.size() < limit) {
                            buffered.add(st);
                            return;
                        }
                        // Exceeded transactional buffer: clear once and switch to streaming bulk ingest.
                        overflowed[0] = true;
                        try (SailRepositoryConnection conn = repository.getConnection()) {
                            configureConnection(conn, request, true);
                            conn.clear(contexts);
                        }
                        for (final Statement prev : buffered) {
                            appendStream(prev);
                        }
                        buffered.clear();
                    }
                    appendStream(st);
                }

                private void appendStream(final Statement st) {
                    streamBatch.add(new RyaStatement(
                            RdfToRyaConversions.convertResource(st.getSubject()),
                            RdfToRyaConversions.convertIRI(st.getPredicate()),
                            RdfToRyaConversions.convertValue(st.getObject()),
                            RdfToRyaConversions.convertResource(graph),
                            null, new StatementMetadata(), cv));
                    streamedCount[0]++;
                    if (streamBatch.size() >= INGEST_BATCH_SIZE) {
                        dao.add(streamBatch.iterator());
                        streamBatch.clear();
                    }
                }

                @Override
                public void endRDF() {
                    if (overflowed[0] && !streamBatch.isEmpty()) {
                        dao.add(streamBatch.iterator());
                        streamBatch.clear();
                    }
                }
            });
            try {
                parser.parse(input, baseUri);
            } catch (final RDFParseException e) {
                throw new SparqlRequestException(HttpStatus.BAD_REQUEST,
                        "Malformed " + format.getName() + ": " + e.getMessage());
            }
            if (overflowed[0]) {
                dao.flush();
                resultCache.invalidate();
                return streamedCount[0];
            }
            return runWithConflictRetry(() -> {
                try (SailRepositoryConnection conn = repository.getConnection()) {
                    final var conf = configureConnection(conn, request, true);
                    if (visibility != null) {
                        conf.setCv(visibility);
                    }
                    conn.begin();
                    try {
                        conn.clear(contexts);
                        for (final Statement st : buffered) {
                            conn.add(st.getSubject(), st.getPredicate(), st.getObject(), contexts);
                        }
                        conn.commit();
                    } catch (final RuntimeException e) {
                        rollbackQuietly(conn);
                        throw e;
                    }
                }
                resultCache.invalidate();
                return (long) buffered.size();
            });
        }
        try (SailRepositoryConnection conn = repository.getConnection()) {
            configureConnection(conn, request, true);
            conn.clear(contexts);
            resultCache.invalidate();
        }
        return ingest(input, format, baseUri, graph, true, visibility);
    }

    /** Operational snapshot of transaction configuration and pending journal entries. */
    record TxStatus(boolean enabled, boolean journal, String locking, boolean snapshots,
            int pending, int expired, List<org.tripatha.store.tx.TxJournal.PendingEntry> entries) {
    }

    TxStatus txStatus() {
        if (!(repository.getSail() instanceof RdfCloudTripleStore<?> sail)
                || !(sail.getRyaDAO() instanceof RyaStoreDAO dao)) {
            return new TxStatus(txSettings.enabled(), txSettings.journal(), txSettings.locking(), false, 0, 0, List.of());
        }
        final List<org.tripatha.store.tx.TxJournal.PendingEntry> all = dao.pendingTransactions(false);
        final long now = System.currentTimeMillis();
        int expired = 0;
        for (final var e : all) {
            if (e.leaseExpiresAtMs() < now) {
                expired++;
            }
        }
        return new TxStatus(txSettings.enabled(), txSettings.journal(), txSettings.locking(),
                dao.getStore() != null && dao.getStore().supportsSnapshots(), all.size(), expired, all);
    }

    int recoverTransactions(final boolean expiredOnly) {
        if (!(repository.getSail() instanceof RdfCloudTripleStore<?> sail)
                || !(sail.getRyaDAO() instanceof RyaStoreDAO dao)) {
            return 0;
        }
        final int recovered = dao.recoverTransactions(expiredOnly);
        if (recovered > 0) {
            resultCache.invalidate();
        }
        return recovered;
    }

    private <T> T runWithConflictRetry(final java.util.function.Supplier<T> work) {
        final int maxAttempts = txSettings.enabled() ? 1 + txSettings.conflictRetries() : 1;
        for (int attempt = 1; ; attempt++) {
            try {
                return work.get();
            } catch (final RuntimeException e) {
                if (attempt >= maxAttempts || !isConflict(e)) {
                    throw e;
                }
                try {
                    final long baseMs = Math.min(100L, 10L * attempt);
                    final long jitterMs = java.util.concurrent.ThreadLocalRandom.current().nextLong(baseMs + 1L);
                    Thread.sleep(baseMs + jitterMs);
                } catch (final InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    static boolean isConflict(final Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof org.tripatha.store.tx.TxOutcomeUnknownException) {
                return false;
            }
            if (cur instanceof org.eclipse.rdf4j.sail.SailConflictException
                    || cur instanceof org.tripatha.store.tx.TxConflictException) {
                return true;
            }
        }
        return false;
    }

    private static void rollbackQuietly(final SailRepositoryConnection conn) {
        try {
            if (conn.isActive()) {
                conn.rollback();
            }
        } catch (final RuntimeException ignored) {
        }
    }

    /** Result of SHACL validation against an ad-hoc shapes graph. */
    record ShaclReport(boolean conforms, Model reportModel) {
    }

    private static final int MAX_SHACL_STATEMENTS = 1_000_000;

    /**
     * Validates visible store statements (all graphs when {@code defaultOnly} is false and
     * {@code graph} is null; default graph only when {@code defaultOnly} is true; or named
     * {@code graph}) against SHACL shapes parsed from {@code shapesInput}.
     */
    ShaclReport validateShacl(final InputStream shapesInput, final RDFFormat shapesFormat, final String baseUri,
            final IRI graph, final boolean defaultOnly, final SparqlRequest request) throws IOException {
        final Model shapes;
        try {
            shapes = Rio.parse(shapesInput, baseUri, shapesFormat);
        } catch (final RDFParseException e) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST,
                    "Malformed SHACL shapes (" + shapesFormat.getName() + "): " + e.getMessage());
        }

        final Resource[] contexts = graph != null ? new Resource[] { graph }
                : defaultOnly ? new Resource[] { null } : new Resource[0];
        final List<Statement> data = new ArrayList<>();
        try (SailRepositoryConnection conn = repository.getConnection()) {
            configureConnection(conn, request, false);
            try (RepositoryResult<Statement> stmts = conn.getStatements(null, null, null, false, contexts)) {
                while (stmts.hasNext()) {
                    if (data.size() >= MAX_SHACL_STATEMENTS) {
                        throw new SparqlRequestException(HttpStatus.PAYLOAD_TOO_LARGE,
                                "SHACL validation target exceeds " + MAX_SHACL_STATEMENTS + " statements; scope with ?graph=<iri>");
                    }
                    data.add(stmts.next());
                }
            }
        }

        final ShaclSail shaclSail = new ShaclSail(new MemoryStore());
        final SailRepository shaclRepo = new SailRepository(shaclSail);
        shaclRepo.init();
        try (SailRepositoryConnection shaclConn = shaclRepo.getConnection()) {
            shaclConn.begin();
            shaclConn.add(shapes, RDF4J.SHACL_SHAPE_GRAPH);
            shaclConn.commit();

            shaclConn.begin();
            for (final Statement st : data) {
                shaclConn.add(st.getSubject(), st.getPredicate(), st.getObject());
            }
            try {
                shaclConn.commit();
                final SimpleValueFactory vf = SimpleValueFactory.getInstance();
                final Model ok = new LinkedHashModel();
                ok.setNamespace("sh", SHACL.NAMESPACE);
                final BNode report = vf.createBNode();
                ok.add(report, RDF.TYPE, SHACL.VALIDATION_REPORT);
                ok.add(report, SHACL.CONFORMS, vf.createLiteral(true));
                return new ShaclReport(true, ok);
            } catch (final RepositoryException e) {
                if (e.getCause() instanceof ValidationException ve) {
                    return new ShaclReport(false, ve.validationReportAsModel());
                }
                throw e;
            }
        } finally {
            shaclRepo.shutDown();
        }
    }

    /** Returns the number of queries currently executing (for {@code /health}). */
    int activeQueries() {
        return activeQueries.get();
    }

    /**
     * Plans {@code text} through Tripatha's optimizer pipeline and precompiler without executing
     * any statement scans, returning the annotated query plan.
     */
    String explain(final String text, final SparqlRequest request) {
        final ParsedQuery parsed = QueryParserUtil.parseQuery(QueryLanguage.SPARQL, text, null);
        SimpleDataset dataset = null;
        if (!request.defaultGraphs().isEmpty() || !request.namedGraphs().isEmpty()) {
            dataset = new SimpleDataset();
            request.defaultGraphs().forEach(dataset::addDefaultGraph);
            request.namedGraphs().forEach(dataset::addNamedGraph);
        }
        try (SailRepositoryConnection conn = repository.getConnection()) {
            configureConnection(conn, request, false);
            if (!(conn.getSailConnection() instanceof RdfCloudTripleStoreConnection<?> tripatha)) {
                throw new IllegalStateException("Not a Tripatha repository");
            }
            return tripatha.explain(parsed.getTupleExpr(), dataset, EmptyBindingSet.getInstance(), true);
        }
    }

    /** Creates an online store checkpoint at {@code target} when supported by the backend (e.g. RocksDB). */
    boolean backup(final Path target) {
        if (!(repository.getSail() instanceof RdfCloudTripleStore<?> sail)) {
            throw new IllegalStateException("Not a Tripatha repository");
        }
        if (sail.getRyaDAO() instanceof RyaStoreDAO dao) {
            return dao.checkpoint(target);
        }
        return false;
    }

    /** Flushes pending writes and compacts every table belonging to this store's prefix. */
    List<String> compact(final boolean wait) {
        if (!(repository.getSail() instanceof RdfCloudTripleStore<?> sail)) {
            throw new IllegalStateException("Not a Tripatha repository");
        }
        if (sail.getRyaDAO() instanceof RyaStoreDAO dao) {
            return dao.compact(wait);
        }
        return List.of();
    }

    /** Returns up to {@code limit} visible named graph IRIs for the W3C SPARQL Service Description. */
    List<IRI> namedGraphs(final SparqlRequest request, final int limit) {
        final List<IRI> out = new ArrayList<>();
        try (SailRepositoryConnection conn = repository.getConnection()) {
            configureConnection(conn, request, false);
            try (RepositoryResult<Resource> ids = conn.getContextIDs()) {
                while (ids.hasNext() && out.size() < limit) {
                    final Resource r = ids.next();
                    if (r instanceof IRI iri) {
                        out.add(iri);
                    }
                }
            }
        }
        return out;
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
            if (operation instanceof Update) {
                dataset.addDefaultRemoveGraph(org.eclipse.rdf4j.model.vocabulary.RDF4J.NIL);
                dataset.setDefaultInsertGraph(org.eclipse.rdf4j.model.vocabulary.RDF4J.NIL);
            }
            operation.setDataset(dataset);
        } else if (operation instanceof Update) {
            // W3C SPARQL 1.1 Update: default-graph DELETE/INSERT targets only the default graph,
            // not named graphs.
            final SimpleDataset dataset = new SimpleDataset();
            dataset.addDefaultRemoveGraph(org.eclipse.rdf4j.model.vocabulary.RDF4J.NIL);
            dataset.setDefaultInsertGraph(org.eclipse.rdf4j.model.vocabulary.RDF4J.NIL);
            operation.setDataset(dataset);
        }
    }
}
