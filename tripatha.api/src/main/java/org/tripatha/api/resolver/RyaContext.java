package org.tripatha.api.resolver;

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

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaRange;
import org.tripatha.api.domain.RyaType;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.tripatha.api.resolver.impl.BooleanRyaTypeResolver;
import org.tripatha.api.resolver.impl.ByteRyaTypeResolver;
import org.tripatha.api.resolver.impl.CustomDatatypeResolver;
import org.tripatha.api.resolver.impl.DateTimeRyaTypeResolver;
import org.tripatha.api.resolver.impl.DoubleRyaTypeResolver;
import org.tripatha.api.resolver.impl.FloatRyaTypeResolver;
import org.tripatha.api.resolver.impl.IntRyaTypeResolver;
import org.tripatha.api.resolver.impl.IntegerRyaTypeResolver;
import org.tripatha.api.resolver.impl.LongRyaTypeResolver;
import org.tripatha.api.resolver.impl.RyaTypeResolverImpl;
import org.tripatha.api.resolver.impl.RyaIRIResolver;
import org.tripatha.api.resolver.impl.ServiceBackedRyaTypeResolverMappings;
import org.tripatha.api.resolver.impl.ShortRyaTypeResolver;
import org.tripatha.api.resolver.impl.TripleTermResolver;
import org.eclipse.rdf4j.model.IRI;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Date: 7/16/12
 * Time: 12:04 PM
 */
public class RyaContext {

    public Logger logger = LoggerFactory.getLogger(RyaContext.class);

    private final Map<IRI, RyaTypeResolver> uriToResolver = new HashMap<IRI, RyaTypeResolver>();
    private final Map<Byte, RyaTypeResolver> byteToResolver = new HashMap<Byte, RyaTypeResolver>();
    private RyaTypeResolver defaultResolver = new CustomDatatypeResolver();

    private RyaContext() {
        //add default
        addDefaultMappings();
     }

    protected void addDefaultMappings() {
        if (logger.isDebugEnabled()) {
            logger.debug("Adding default mappings");
        }
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new RyaTypeResolverImpl())); // plain string
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new RyaIRIResolver())); // iri
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new DateTimeRyaTypeResolver())); // dateTime
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new DoubleRyaTypeResolver())); // double
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new FloatRyaTypeResolver())); // float
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new IntegerRyaTypeResolver())); // integer
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new ShortRyaTypeResolver())); // short
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new LongRyaTypeResolver())); // long
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new BooleanRyaTypeResolver())); // boolean
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new ByteRyaTypeResolver())); // byte

        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new IntRyaTypeResolver())); // int
        addRyaTypeResolverMapping(new RyaTypeResolverMapping(new TripleTermResolver())); // RDF 1.2 triple term

        // Escaped plain-string (marker 15) and escaped custom-datatype (marker 16) decoders for
        // literals containing U+0000 or U+0001 control characters (never used for normal values).
        byteToResolver.put((byte) RyaTypeResolverImpl.ESCAPED_PLAIN_LITERAL_MARKER, new RyaTypeResolverImpl() {
            @Override
            public byte getMarkerByte() {
                return (byte) ESCAPED_PLAIN_LITERAL_MARKER;
            }

            @Override
            public RyaType deserialize(final byte[] bytes) throws RyaTypeResolverException {
                if (!deserializable(bytes)) {
                    throw new RyaTypeResolverException("Bytes not deserializable");
                }
                final RyaType rt = newInstance();
                rt.setDataType(getRyaDataType());
                final byte[] raw = unescapeReservedBytes(bytes, 0, bytes.length - 2);
                rt.setData(deserializeData(new String(raw, java.nio.charset.StandardCharsets.UTF_8)));
                return rt;
            }
        });
        byteToResolver.put((byte) CustomDatatypeResolver.ESCAPED_DT_LITERAL_MARKER, defaultResolver);

        //add service loaded mappings
        addRyaTypeResolverMappings(new ServiceBackedRyaTypeResolverMappings().getResolvers());
    }

    private static class RyaContextHolder {
        public static final RyaContext INSTANCE = new RyaContext();
     }

    /** Lazy and thread-safe through the holder class; no lock, since it is called for every value written. */
    public static RyaContext getInstance() {
        return RyaContextHolder.INSTANCE;
    }


    //need to go from datatype->resolver
    public RyaTypeResolver retrieveResolver(final IRI datatype) {
        final RyaTypeResolver ryaTypeResolver = uriToResolver.get(datatype);
        if (ryaTypeResolver == null) {
            return defaultResolver;
        }
        return ryaTypeResolver;
    }

    //need to go from byte->resolver
    public RyaTypeResolver retrieveResolver(final byte markerByte) {
        final RyaTypeResolver ryaTypeResolver = byteToResolver.get(markerByte);
        if (ryaTypeResolver == null) {
            return defaultResolver;
        }
        return ryaTypeResolver;
    }

    public byte[] serialize(final RyaType ryaType) throws RyaTypeResolverException {
        final byte[][] parts = serializeType(ryaType);
        return parts == null ? null : com.google.common.primitives.Bytes.concat(parts[0], parts[1]);
    }

    public byte[][] serializeType(final RyaType ryaType) throws RyaTypeResolverException {
        if (!(ryaType instanceof RyaIRI) && XMLSchema.ANYURI.equals(ryaType.getDataType())) {
            // W3C RDF distinguishes xsd:anyURI typed literals from IRIs: RyaIRI keeps marker 2
            // (URI_MARKER), while typed literals use CustomDatatypeResolver (marker 8/16).
            return defaultResolver.serializeType(ryaType);
        }
        final RyaTypeResolver ryaTypeResolver = retrieveResolver(ryaType.getDataType());
        if (ryaTypeResolver == null) {
            return null;
        }
        if (ryaTypeResolver != defaultResolver
                && !(ryaTypeResolver instanceof RyaIRIResolver)
                && !(ryaTypeResolver instanceof TripleTermResolver)
                && ryaTypeResolver.getClass() != RyaTypeResolverImpl.class) {
            try {
                return ryaTypeResolver.serializeType(ryaType);
            } catch (final RyaTypeResolverException | IllegalArgumentException fallback) {
                // Ill-typed RDF literals (e.g. "flargh"^^xsd:integer) are syntactically valid RDF
                // terms: preserve their lexical form and datatype via CustomDatatypeResolver.
                return defaultResolver.serializeType(ryaType);
            }
        }
        return ryaTypeResolver.serializeType(ryaType);
    }

    public RyaType deserialize(final byte[] bytes) throws RyaTypeResolverException {
        final RyaTypeResolver ryaTypeResolver = retrieveResolver(bytes[bytes.length - 1]);
        if (ryaTypeResolver != null) {
            return ryaTypeResolver.deserialize(bytes);
        }
        return null;
    }

    public void addRyaTypeResolverMapping(final RyaTypeResolverMapping mapping) {
        final RyaTypeResolver holder = byteToResolver.get(mapping.getMarkerByte());
        if (holder != null && !uriToResolver.containsKey(mapping.getRyaDataType())) {
            // Replacing it would make every stored value with this marker read as the new type.
            throw new IllegalArgumentException("Type marker " + mapping.getMarkerByte() + " of [" + mapping.getRyaDataType()
                    + "] is already used for [" + holder.getRyaDataType() + "]");
        }
        if (!uriToResolver.containsKey(mapping.getRyaDataType())) {
            if (logger.isDebugEnabled()) {
                logger.debug("addRyaTypeResolverMapping uri:[" + mapping.getRyaDataType() + "] byte:[" + mapping.getMarkerByte() + "] for mapping[" + mapping + "]");
            }
            uriToResolver.put(mapping.getRyaDataType(), mapping.getRyaTypeResolver());
            byteToResolver.put(mapping.getMarkerByte(), mapping.getRyaTypeResolver());
        } else {
            logger.warn("Could not add ryaType mapping because one already exists. uri:[" + mapping.getRyaDataType() + "] byte:[" + mapping.getMarkerByte() + "] for mapping[" + mapping + "]");
        }
    }

    public void addRyaTypeResolverMappings(final List<RyaTypeResolverMapping> mappings) {
        for (final RyaTypeResolverMapping mapping : mappings) {
            addRyaTypeResolverMapping(mapping);
        }
    }

    public RyaTypeResolver removeRyaTypeResolver(final IRI dataType) {
        final RyaTypeResolver ryaTypeResolver = uriToResolver.remove(dataType);
        if (ryaTypeResolver != null) {
            if (logger.isDebugEnabled()) {
                logger.debug("Removing ryaType Resolver uri[" + dataType + "] + [" + ryaTypeResolver + "]");
            }
            byteToResolver.remove(ryaTypeResolver.getMarkerByte());
            return ryaTypeResolver;
        }
        return null;
    }

    public RyaTypeResolver removeRyaTypeResolver(final byte markerByte) {
        final RyaTypeResolver ryaTypeResolver = byteToResolver.remove(markerByte);
        if (ryaTypeResolver != null) {
            if (logger.isDebugEnabled()) {
                logger.debug("Removing ryaType Resolver byte[" + markerByte + "] + [" + ryaTypeResolver + "]");
            }
            uriToResolver.remove(ryaTypeResolver.getRyaDataType());
            return ryaTypeResolver;
        }
        return null;
    }

    //transform range
    public RyaRange transformRange(final RyaRange range) throws RyaTypeResolverException {
        final RyaTypeResolver ryaTypeResolver = retrieveResolver(range.getStart().getDataType());
        if (ryaTypeResolver != null) {
            return ryaTypeResolver.transformRange(range);
        }
        return range;
    }

    public RyaTypeResolver getDefaultResolver() {
        return defaultResolver;
    }

    public void setDefaultResolver(final RyaTypeResolver defaultResolver) {
        this.defaultResolver = defaultResolver;
    }
}
