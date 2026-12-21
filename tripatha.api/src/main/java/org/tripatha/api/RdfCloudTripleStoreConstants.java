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
package org.tripatha.api;

import java.nio.charset.StandardCharsets;

import org.apache.hadoop.io.Text;
import org.tripatha.api.domain.RyaSchema;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.domain.RyaIRI;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;

public class RdfCloudTripleStoreConstants {

    public static final String NAMESPACE = RyaSchema.NAMESPACE;
    public static final String AUTH_NAMESPACE = RyaSchema.AUTH_NAMESPACE;
    public static ValueFactory VALUE_FACTORY = SimpleValueFactory.getInstance();
    public static final byte EMPTY_BYTES[] = new byte[0];
    public static final Text EMPTY_TEXT = new Text();

    public static final Long MAX_MEMORY = 10000000l;
    public static final Long MAX_TIME = 60000l;
    public static final Integer NUM_THREADS = 4;

    public static final String SUBJECT_CF = "s";
    public static final Text SUBJECT_CF_TXT = new Text(SUBJECT_CF);
    public static final String PRED_CF = "p";
    public static final Text PRED_CF_TXT = new Text(PRED_CF);
    public static final String OBJ_CF = "o";
    public static final Text OBJ_CF_TXT = new Text(OBJ_CF);
    public static final String SUBJECTOBJECT_CF = "so";
    public static final Text SUBJECTOBJECT_CF_TXT = new Text(SUBJECTOBJECT_CF);
    public static final String SUBJECTPRED_CF = "sp";
    public static final Text SUBJECTPRED_CF_TXT = new Text(SUBJECTPRED_CF);
    public static final String PREDOBJECT_CF = "po";
    public static final Text PREDOBJECT_CF_TXT = new Text(PREDOBJECT_CF);

    public static final String TBL_PRFX_DEF = "tripatha_";
    public static final String TBL_SPO_SUFFIX = "spo";
    public static final String TBL_PO_SUFFIX = "po";
    public static final String TBL_OSP_SUFFIX = "osp";
    public static final String TBL_EVAL_SUFFIX = "eval";
    public static final String TBL_NS_SUFFIX = "ns";
    /** Table listing the named graphs that have (or had) statements. */
    public static final String TBL_GRAPHS_SUFFIX = "graphs";
    /** Full-text index (only when the text index is enabled). */
    public static final String TBL_TEXT_SUFFIX = "text";
    /** Geospatial index (only when the geo index is enabled). */
    public static final String TBL_GEO_SUFFIX = "geo";
    public static final String TBL_ENTITY_SUFFIX = "entity";
    /** Transaction commit journal and optimistic lock table (v1.2). */
    public static final String TBL_TXLOG_SUFFIX = "txlog";


    public static final String INFO_NAMESPACE = "namespace";
    /** Column family of the ns-table row that records the storage format version. */
    public static final String INFO_VERSION = "version";
    public static final Text INFO_VERSION_TXT = new Text(INFO_VERSION);
    public static final Text INFO_NAMESPACE_TXT = new Text(INFO_NAMESPACE);

    public static final byte DELIM_BYTE = 0;
    public static final byte TYPE_DELIM_BYTE = 1;
    public static final byte LAST_BYTE = -1; //0xff
    public static final byte[] LAST_BYTES = new byte[]{LAST_BYTE};
    public static final byte[] TYPE_DELIM_BYTES = new byte[]{TYPE_DELIM_BYTE};
    public static final String DELIM = "\u0000";
    public static final String DELIM_STOP = "\u0001";
    public static final String LAST = "\uFFDD";
    public static final String TYPE_DELIM = new String(TYPE_DELIM_BYTES, StandardCharsets.UTF_8);
    public static final byte[] DELIM_BYTES = DELIM.getBytes(StandardCharsets.UTF_8);
    public static final byte[] DELIM_STOP_BYTES = DELIM_STOP.getBytes(StandardCharsets.UTF_8);


    /* RECORD TYPES */
    public static final int URI_MARKER = 7;

    public static final int BNODE_MARKER = 8;

    public static final int PLAIN_LITERAL_MARKER = 9;

    public static final int LANG_LITERAL_MARKER = 10;

    public static final int DATATYPE_LITERAL_MARKER = 11;

    public enum TABLE_LAYOUT {
        SPO, PO, OSP
    }

    public static IRI RTS_SUBJECT = VALUE_FACTORY.createIRI(NAMESPACE, "rts");
    public static RyaIRI RTS_SUBJECT_TRIPATHA = new RyaIRI(RTS_SUBJECT.stringValue());
    public static IRI RTS_VERSION_PREDICATE = VALUE_FACTORY.createIRI(NAMESPACE, "version");
    public static RyaIRI RTS_VERSION_PREDICATE_TRIPATHA = new RyaIRI(RTS_VERSION_PREDICATE.stringValue());
    /**
     * The newest storage version this code writes. A DAO refuses to write to a store whose
     * version is newer than this, since such a store may rely on writes it doesn't make:
     * <ul>
     *   <li>1.1.0: every statement has its datatype markers (ARCH.md 20.3.5, O14);</li>
     *   <li>1.2.0: the entity index is on, so every statement must have its posting there
     *       (ARCH.md 20.4.4, O23);</li>
     *   <li>1.3.0: a loader rebuild job has run on the store, so while an index is BUILDING every
     *       writer must record its deletes and refuse graph drops during a job (ARCH.md 20.6.5, O5).</li>
     * </ul>
     */
    public static final Value VERSION = VALUE_FACTORY.createLiteral("1.3.0");
    /** The version a loader rebuild job raises a store to. */
    public static final String VERSION_WITH_REBUILD_JOBS = "1.3.0";
    /** The version of a store with datatype markers and no entity index. */
    public static final String VERSION_WITH_MARKERS = "1.1.0";
    /** The version of a store with the entity index on. */
    public static final String VERSION_WITH_ENTITY_INDEX = "1.2.0";
    /** The version of a store created before the datatype markers. */
    public static final String VERSION_WITHOUT_MARKERS = "1.0.0";
    public static RyaType VERSION_TRIPATHA = new RyaType(VERSION.stringValue());
}
