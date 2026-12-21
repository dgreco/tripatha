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
package org.tripatha.spark.sql;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.write.BatchWrite;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.DataWriterFactory;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.PhysicalWriteInfo;
import org.apache.spark.sql.connector.write.Write;
import org.apache.spark.sql.connector.write.WriteBuilder;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.tripatha.api.RdfCloudTripleStoreConstants;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaSchema;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.resolver.RyaTypeResolverException;
import org.tripatha.api.resolver.impl.TripleTermResolver;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.Stores;

/**
 * Spark 4.2 DataSource V2 {@link WriteBuilder} and {@link BatchWrite} implementation for writing
 * (or deleting) RDF 1.1/1.2 quads and cell-level visibility labels directly from Spark DataFrames
 * into Accumulo, HBase, or RocksDB (ARCH.md §20.8, O12b).
 *
 * <p>Accepts any DataFrame containing at least {@code subject}, {@code predicate}, and
 * {@code object} string columns, plus optional {@code datatype}, {@code language}, {@code graph},
 * and {@code visibility} string columns.
 */
final class TripathaWrite implements Write, BatchWrite {
    private static final Logger LOG = LoggerFactory.getLogger(TripathaWrite.class);
    private static final int DEFAULT_BATCH_SIZE = 4096;
    private static final byte[] TRIPLE_TERM_SUFFIX = new byte[] {
            RdfCloudTripleStoreConstants.TYPE_DELIM_BYTE,
            (byte) TripleTermResolver.TRIPLE_TERM_MARKER
    };

    private final String backend;
    private final String tablePrefix;
    private final String writeMode;
    private final String defaultVisibility;
    private final String defaultGraph;
    private final String authsCsv;
    private final int batchSize;
    private final boolean maintainStats;
    private final boolean textIndex;
    private final boolean geoIndex;
    private final boolean entityIndex;
    private final Map<String, String> backendSettings;
    private final int subjectIdx;
    private final int predicateIdx;
    private final int objectIdx;
    private final int datatypeIdx;
    private final int languageIdx;
    private final int graphIdx;
    private final int visibilityIdx;

    private TripathaWrite(final StructType schema, final Map<String, String> options) {
        this.backend = TripathaScan.requireOption(options, "backend").toLowerCase(Locale.ROOT);
        this.tablePrefix = TripathaScan.option(options, "tablePrefix", "tripatha_");
        this.writeMode = TripathaScan.option(options, "writeMode", "add").toLowerCase(Locale.ROOT);
        if (!"add".equals(writeMode) && !"delete".equals(writeMode)) {
            throw new IllegalArgumentException("Unsupported Tripatha writeMode '" + writeMode + "' (expected 'add' or 'delete')");
        }
        this.defaultVisibility = TripathaScan.option(options, "defaultVisibility", null);
        this.defaultGraph = TripathaScan.option(options, "defaultGraph", null);
        this.authsCsv = TripathaScan.option(options, "auths", "");
        this.batchSize = Math.max(1, Integer.parseInt(
                TripathaScan.option(options, "batchSize", String.valueOf(DEFAULT_BATCH_SIZE))));
        this.maintainStats = Boolean.parseBoolean(TripathaScan.option(options, "maintainStats", "true"));
        this.textIndex = Boolean.parseBoolean(TripathaScan.option(options, "textIndex", "false"));
        this.geoIndex = Boolean.parseBoolean(TripathaScan.option(options, "geoIndex", "false"));
        this.entityIndex = Boolean.parseBoolean(TripathaScan.option(options, "entityIndex", "false"));
        this.backendSettings = TripathaScan.extractBackendSettings(options);

        this.subjectIdx = requireStringColumn(schema, TripathaDataSource.COL_SUBJECT);
        this.predicateIdx = requireStringColumn(schema, TripathaDataSource.COL_PREDICATE);
        this.objectIdx = requireStringColumn(schema, TripathaDataSource.COL_OBJECT);
        this.datatypeIdx = optionalStringColumn(schema, TripathaDataSource.COL_DATATYPE);
        this.languageIdx = optionalStringColumn(schema, TripathaDataSource.COL_LANGUAGE);
        this.graphIdx = optionalStringColumn(schema, TripathaDataSource.COL_GRAPH);
        this.visibilityIdx = optionalStringColumn(schema, TripathaDataSource.COL_VISIBILITY);
    }

    static WriteBuilder builder(final LogicalWriteInfo info, final Map<String, String> tableProperties) {
        final Map<String, String> merged = new LinkedHashMap<>(tableProperties);
        merged.putAll(info.options().asCaseSensitiveMap());
        final StructType schema = info.schema();
        return new WriteBuilder() {
            @Override
            public Write build() {
                return new TripathaWrite(schema, merged);
            }
        };
    }

    @Override
    public String description() {
        return "TripathaWrite[backend=" + backend + ", prefix=" + tablePrefix + ", mode=" + writeMode + "]";
    }

    @Override
    public BatchWrite toBatch() {
        return this;
    }

    @Override
    public DataWriterFactory createBatchWriterFactory(final PhysicalWriteInfo info) {
        // Initialize store tables once on the driver before parallel executor tasks open writers.
        try (Store store = Stores.open(backend, TripathaScan.toProperties(backendSettings))) {
            final StoreRdfConfiguration conf = buildConf(tablePrefix, authsCsv, maintainStats, textIndex, geoIndex, entityIndex);
            final RyaStoreDAO dao = new RyaStoreDAO(store, conf);
            dao.init();
            dao.destroy();
        }
        return new TripathaWriterFactory(
                backend, tablePrefix, writeMode, defaultVisibility, defaultGraph, authsCsv,
                batchSize, maintainStats, textIndex, geoIndex, entityIndex, backendSettings,
                subjectIdx, predicateIdx, objectIdx, datatypeIdx, languageIdx, graphIdx, visibilityIdx);
    }

    @Override
    public void commit(final WriterCommitMessage[] messages) {
        long total = 0L;
        if (messages != null) {
            for (final WriterCommitMessage m : messages) {
                if (m instanceof TripathaWriteMessage msg) {
                    total += msg.rows;
                }
            }
        }
        LOG.info("Tripatha Spark DataSource V2 {}: {} statements across {} partitions (backend={}, prefix={})",
                writeMode, total, messages == null ? 0 : messages.length, backend, tablePrefix);
    }

    @Override
    public void abort(final WriterCommitMessage[] messages) {
        LOG.warn("Tripatha Spark DataSource V2 {} aborted (backend={}, prefix={}); already-flushed batches are non-transactional",
                writeMode, backend, tablePrefix);
    }

    private static StoreRdfConfiguration buildConf(final String tablePrefix, final String authsCsv,
            final boolean maintainStats, final boolean textIndex, final boolean geoIndex, final boolean entityIndex) {
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix(tablePrefix);
        conf.setFlush(false);
        conf.setMaintainStats(maintainStats);
        conf.setTextIndex(textIndex);
        conf.setGeoIndex(geoIndex);
        conf.setEntityIndex(entityIndex);
        if (authsCsv != null && !authsCsv.isBlank()) {
            conf.setAuths(authsCsv.split("\\s*,\\s*"));
        }
        return conf;
    }

    private static int requireStringColumn(final StructType schema, final String name) {
        final int idx = optionalStringColumn(schema, name);
        if (idx < 0) {
            throw new IllegalArgumentException(
                    "Tripatha Spark DataSource writer requires string column '" + name + "' in DataFrame schema " + schema.simpleString());
        }
        return idx;
    }

    private static int optionalStringColumn(final StructType schema, final String name) {
        final StructField[] fields = schema.fields();
        for (int i = 0; i < fields.length; i++) {
            if (fields[i].name().equalsIgnoreCase(name)) {
                if (!DataTypes.StringType.equals(fields[i].dataType())) {
                    throw new IllegalArgumentException("Tripatha column '" + fields[i].name()
                            + "' must be StringType, found " + fields[i].dataType().simpleString());
                }
                return i;
            }
        }
        return -1;
    }

    static RyaStatement rowToStatement(final InternalRow row,
            final int subjectIdx, final int predicateIdx, final int objectIdx,
            final int datatypeIdx, final int languageIdx, final int graphIdx, final int visibilityIdx,
            final String defaultGraph, final String defaultVisibility) throws IOException {
        if (row.isNullAt(subjectIdx) || row.isNullAt(predicateIdx) || row.isNullAt(objectIdx)) {
            throw new IllegalArgumentException("Tripatha quad requires non-null subject, predicate, and object");
        }
        final String subj = row.getUTF8String(subjectIdx).toString();
        final String pred = row.getUTF8String(predicateIdx).toString();
        final String objStr = row.getUTF8String(objectIdx).toString();
        final String dtStr = datatypeIdx >= 0 && !row.isNullAt(datatypeIdx)
                ? row.getUTF8String(datatypeIdx).toString() : null;
        final String lang = languageIdx >= 0 && !row.isNullAt(languageIdx)
                ? row.getUTF8String(languageIdx).toString() : null;
        String graph = graphIdx >= 0 && !row.isNullAt(graphIdx)
                ? row.getUTF8String(graphIdx).toString() : null;
        if (graph == null || graph.isEmpty()) {
            graph = defaultGraph;
        }
        String vis = visibilityIdx >= 0 && !row.isNullAt(visibilityIdx)
                ? row.getUTF8String(visibilityIdx).toString() : null;
        if (vis == null || vis.isEmpty()) {
            vis = defaultVisibility;
        }

        final RyaType obj = buildObject(objStr, dtStr, lang);
        final RyaIRI ctx = (graph == null || graph.isEmpty()) ? null : new RyaIRI(graph);
        final RyaStatement st = new RyaStatement(new RyaIRI(subj), new RyaIRI(pred), obj, ctx);
        if (vis != null && !vis.isEmpty()) {
            st.setColumnVisibility(vis.getBytes(StandardCharsets.UTF_8));
        }
        return st;
    }

    private static RyaType buildObject(final String objStr, final String dtStr, final String lang) throws IOException {
        if (dtStr == null || dtStr.isEmpty()) {
            if (lang != null && !lang.isEmpty()) {
                return new RyaType(RDF.LANGSTRING, objStr, lang);
            }
            return new RyaType(XMLSchema.STRING, objStr);
        }
        if (XMLSchema.ANYURI.stringValue().equals(dtStr)) {
            return new RyaIRI(objStr);
        }
        if (RyaSchema.TRIPLE_TERM.stringValue().equals(dtStr)) {
            final byte[] raw = objStr.getBytes(StandardCharsets.UTF_8);
            final byte[] withSuffix = new byte[raw.length + TRIPLE_TERM_SUFFIX.length];
            System.arraycopy(raw, 0, withSuffix, 0, raw.length);
            System.arraycopy(TRIPLE_TERM_SUFFIX, 0, withSuffix, raw.length, TRIPLE_TERM_SUFFIX.length);
            try {
                return new TripleTermResolver().deserialize(withSuffix);
            } catch (final RyaTypeResolverException e) {
                throw new IOException("Invalid RDF 1.2 triple term encoding in DataFrame object column", e);
            }
        }
        final IRI dt = SimpleValueFactory.getInstance().createIRI(dtStr);
        if (lang != null && !lang.isEmpty()) {
            return new RyaType(dt, objStr, lang);
        }
        return new RyaType(dt, objStr);
    }

    /** Serializable per-partition commit summary. */
    public static final class TripathaWriteMessage implements WriterCommitMessage, Serializable {
        private static final long serialVersionUID = 1L;
        final int partitionId;
        final long taskId;
        final long rows;

        TripathaWriteMessage(final int partitionId, final long taskId, final long rows) {
            this.partitionId = partitionId;
            this.taskId = taskId;
            this.rows = rows;
        }
    }

    /** Executor-side factory opening a {@link TripathaDataWriter} per Spark partition. */
    public static final class TripathaWriterFactory implements DataWriterFactory, Serializable {
        private static final long serialVersionUID = 1L;

        private final String backend;
        private final String tablePrefix;
        private final String writeMode;
        private final String defaultVisibility;
        private final String defaultGraph;
        private final String authsCsv;
        private final int batchSize;
        private final boolean maintainStats;
        private final boolean textIndex;
        private final boolean geoIndex;
        private final boolean entityIndex;
        private final Map<String, String> backendSettings;
        private final int subjectIdx;
        private final int predicateIdx;
        private final int objectIdx;
        private final int datatypeIdx;
        private final int languageIdx;
        private final int graphIdx;
        private final int visibilityIdx;

        TripathaWriterFactory(final String backend, final String tablePrefix, final String writeMode,
                final String defaultVisibility, final String defaultGraph, final String authsCsv,
                final int batchSize, final boolean maintainStats,
                final boolean textIndex, final boolean geoIndex, final boolean entityIndex,
                final Map<String, String> backendSettings,
                final int subjectIdx, final int predicateIdx, final int objectIdx,
                final int datatypeIdx, final int languageIdx, final int graphIdx, final int visibilityIdx) {
            this.backend = backend;
            this.tablePrefix = tablePrefix;
            this.writeMode = writeMode;
            this.defaultVisibility = defaultVisibility;
            this.defaultGraph = defaultGraph;
            this.authsCsv = authsCsv;
            this.batchSize = batchSize;
            this.maintainStats = maintainStats;
            this.textIndex = textIndex;
            this.geoIndex = geoIndex;
            this.entityIndex = entityIndex;
            this.backendSettings = new LinkedHashMap<>(backendSettings);
            this.subjectIdx = subjectIdx;
            this.predicateIdx = predicateIdx;
            this.objectIdx = objectIdx;
            this.datatypeIdx = datatypeIdx;
            this.languageIdx = languageIdx;
            this.graphIdx = graphIdx;
            this.visibilityIdx = visibilityIdx;
        }

        @Override
        public DataWriter<InternalRow> createWriter(final int partitionId, final long taskId) {
            return new TripathaDataWriter(this, partitionId, taskId);
        }
    }

    private static final class TripathaDataWriter implements DataWriter<InternalRow> {
        private final TripathaWriterFactory cfg;
        private final int partitionId;
        private final long taskId;
        private final Store store;
        private final StoreRdfConfiguration conf;
        private final RyaStoreDAO dao;
        private final List<RyaStatement> buffer;
        private long written;
        private boolean closed;

        TripathaDataWriter(final TripathaWriterFactory cfg, final int partitionId, final long taskId) {
            this.cfg = cfg;
            this.partitionId = partitionId;
            this.taskId = taskId;
            this.buffer = new ArrayList<>(Math.min(cfg.batchSize, 8192));
            this.store = Stores.open(cfg.backend, TripathaScan.toProperties(cfg.backendSettings));
            try {
                this.conf = buildConf(cfg.tablePrefix, cfg.authsCsv,
                        cfg.maintainStats, cfg.textIndex, cfg.geoIndex, cfg.entityIndex);
                this.dao = new RyaStoreDAO(store, conf);
                this.dao.init();
            } catch (final RuntimeException e) {
                store.close();
                throw e;
            }
        }

        @Override
        public void write(final InternalRow record) throws IOException {
            final RyaStatement st = rowToStatement(record,
                    cfg.subjectIdx, cfg.predicateIdx, cfg.objectIdx,
                    cfg.datatypeIdx, cfg.languageIdx, cfg.graphIdx, cfg.visibilityIdx,
                    cfg.defaultGraph, cfg.defaultVisibility);
            if ("delete".equals(cfg.writeMode)) {
                dao.delete(st, conf);
                written++;
            } else {
                buffer.add(st);
                if (buffer.size() >= cfg.batchSize) {
                    flushBuffer();
                }
            }
        }

        private void flushBuffer() {
            if (!buffer.isEmpty()) {
                dao.add(buffer.iterator());
                written += buffer.size();
                buffer.clear();
            }
        }

        @Override
        public WriterCommitMessage commit() {
            flushBuffer();
            dao.flush();
            return new TripathaWriteMessage(partitionId, taskId, written);
        }

        @Override
        public void abort() {
            buffer.clear();
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            try {
                dao.destroy();
            } finally {
                store.close();
            }
        }
    }
}
