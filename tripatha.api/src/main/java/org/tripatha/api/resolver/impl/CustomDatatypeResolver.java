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
package org.tripatha.api.resolver.impl;

import static org.tripatha.api.RdfCloudTripleStoreConstants.TYPE_DELIM_BYTE;
import static org.tripatha.api.RdfCloudTripleStoreConstants.TYPE_DELIM_BYTES;

import java.nio.charset.StandardCharsets;

import org.tripatha.api.domain.RyaType;
import org.tripatha.api.resolver.RyaTypeResolverException;
import org.tripatha.api.utils.LiteralLanguageUtils;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.util.Literals;
import org.eclipse.rdf4j.model.vocabulary.RDF;

import com.google.common.primitives.Bytes;

/**
 * Date: 7/16/12
 * Time: 1:12 PM
 */
public class CustomDatatypeResolver extends RyaTypeResolverImpl {
    public static final int DT_LITERAL_MARKER = 8;
    public static final int ESCAPED_DT_LITERAL_MARKER = 16;

    public CustomDatatypeResolver() {
        super((byte) DT_LITERAL_MARKER, null);
    }

    @Override
    public byte[][] serializeType(final RyaType ryaType) throws RyaTypeResolverException {
        final StringBuilder dataBuilder = new StringBuilder();
        dataBuilder.append(ryaType.getData());
        final String validatedLanguage = LiteralLanguageUtils.validateLanguage(ryaType.getLanguage(), ryaType.getDataType());
        if (validatedLanguage != null) {
            dataBuilder.append(LiteralLanguageUtils.LANGUAGE_DELIMITER);
            dataBuilder.append(validatedLanguage);
        }
        final byte[] rawBytes = serializeData(dataBuilder.toString()).getBytes(StandardCharsets.UTF_8);
        final byte[] datatype = checkNoReservedBytes(ryaType.getDataType().stringValue().getBytes(StandardCharsets.UTF_8));
        if (containsReservedBytes(rawBytes)) {
            return new byte[][]{escapeReservedBytes(rawBytes),
                    Bytes.concat(TYPE_DELIM_BYTES, datatype, TYPE_DELIM_BYTES, new byte[]{(byte) ESCAPED_DT_LITERAL_MARKER})};
        }
        return new byte[][]{rawBytes, Bytes.concat(TYPE_DELIM_BYTES, datatype, TYPE_DELIM_BYTES, markerBytes)};
    }

    @Override
    public byte[] serialize(final RyaType ryaType) throws RyaTypeResolverException {
        final byte[][] bytes = serializeType(ryaType);
        return Bytes.concat(bytes[0], bytes[1]);
    }

    @Override
    public boolean deserializable(final byte[] bytes) {
        if (bytes == null || bytes.length < 2 || bytes[bytes.length - 2] != TYPE_DELIM_BYTE) {
            return false;
        }
        final byte m = bytes[bytes.length - 1];
        return m == getMarkerByte() || m == (byte) ESCAPED_DT_LITERAL_MARKER;
    }

    @Override
    public RyaType deserialize(final byte[] bytes) throws RyaTypeResolverException {
        if (!deserializable(bytes)) {
            throw new RyaTypeResolverException("Bytes not deserializable");
        }
        final RyaType rt = newInstance();
        final int length = bytes.length;
        final int indexOfType = Bytes.indexOf(bytes, TYPE_DELIM_BYTE);
        if (indexOfType < 0 || (length - indexOfType) < 4) {
            throw new RyaTypeResolverException("Not a datatype literal");
        }
        final boolean escaped = bytes[length - 1] == (byte) ESCAPED_DT_LITERAL_MARKER;
        final String rawData = escaped
                ? new String(unescapeReservedBytes(bytes, 0, indexOfType), StandardCharsets.UTF_8)
                : new String(bytes, 0, indexOfType, StandardCharsets.UTF_8);
        String data = deserializeData(rawData);
        rt.setDataType(SimpleValueFactory.getInstance().createIRI(new String(bytes, indexOfType + 1, (length - indexOfType) - 3, StandardCharsets.UTF_8)));
        if (RDF.LANGSTRING.equals(rt.getDataType())) {
            final int langDelimiterPos = data.lastIndexOf(LiteralLanguageUtils.LANGUAGE_DELIMITER);
            final String parsedData = data.substring(0, langDelimiterPos);
            final String language = data.substring(langDelimiterPos + 1, data.length());
            if (language != null && Literals.isValidLanguageTag(language)) {
                rt.setLanguage(language);
            } else {
                rt.setLanguage(LiteralLanguageUtils.UNDETERMINED_LANGUAGE);
            }
            data = parsedData;
        } else if (RDF.DIRLANGSTRING.equals(rt.getDataType())) {
            // "label@ar--rtl". A row written before base directions were supported has no tag;
            // it keeps its data whole and no language.
            final int langDelimiterPos = data.lastIndexOf(LiteralLanguageUtils.LANGUAGE_DELIMITER);
            final String tag = langDelimiterPos < 0 ? null : data.substring(langDelimiterPos + 1);
            if (LiteralLanguageUtils.directionSeparator(tag) >= 0) {
                rt.setLanguage(tag);
                data = data.substring(0, langDelimiterPos);
            }
        }
        rt.setData(data);
        return rt;
    }
}
