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
package org.tripatha.rdftriplestore.evaluation;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.function.Function;

import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.base.CoreDatatype;
import org.eclipse.rdf4j.model.vocabulary.FN;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.algebra.FunctionCall;
import org.eclipse.rdf4j.query.algebra.ValueExpr;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryValueEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException;

/**
 * SPARQL 1.1 / 1.2 compliant Unicode code-point implementations for {@code STRLEN}, {@code SUBSTR},
 * {@code ENCODE_FOR_URI}, and canonical {@code xsd:boolean} casting.
 *
 * <p>RDF4J 6.1's stock string built-ins operate on Java UTF-16 {@code char} units, which miscounts
 * and splits non-BMP characters (U+10000..U+10FFFF). These steps operate on Unicode scalar code
 * points per W3C SPARQL 1.1 §17.4.3 while preserving language tags and RDF 1.2 base directions.
 */
final class UnicodeStringFunctions {
    private static final char[] HEX = "0123456789ABCDEF".toCharArray();

    private UnicodeStringFunctions() {
    }

    static QueryValueEvaluationStep prepare(final FunctionCall node, final ValueFactory vf,
            final Function<ValueExpr, QueryValueEvaluationStep> precompile) {
        final String uri = node.getURI();
        final List<ValueExpr> args = node.getArgs();
        if (FN.STRING_LENGTH.stringValue().equals(uri) && args.size() == 1) {
            final QueryValueEvaluationStep arg = precompile.apply(args.get(0));
            return bs -> {
                final Literal lit = requireStringLiteral(arg.evaluate(bs));
                final String label = lit.getLabel();
                return vf.createLiteral(BigInteger.valueOf(label.codePointCount(0, label.length())));
            };
        }
        if (FN.SUBSTRING.stringValue().equals(uri) && (args.size() == 2 || args.size() == 3)) {
            final QueryValueEvaluationStep strStep = precompile.apply(args.get(0));
            final QueryValueEvaluationStep startStep = precompile.apply(args.get(1));
            final QueryValueEvaluationStep lenStep = args.size() == 3 ? precompile.apply(args.get(2)) : null;
            return bs -> {
                final Literal lit = requireStringLiteral(strStep.evaluate(bs));
                final double startRaw = requireDouble(startStep.evaluate(bs));
                final double lenRaw = lenStep == null ? Double.POSITIVE_INFINITY : requireDouble(lenStep.evaluate(bs));
                final String sub = substrCodePoints(lit.getLabel(), startRaw, lenRaw);
                return copyStringMetadata(vf, lit, sub);
            };
        }
        if (FN.ENCODE_FOR_URI.stringValue().equals(uri) && args.size() == 1) {
            final QueryValueEvaluationStep arg = precompile.apply(args.get(0));
            return bs -> {
                final Literal lit = requireStringLiteral(arg.evaluate(bs));
                return vf.createLiteral(encodeForUriUtf8(lit.getLabel()));
            };
        }
        if (XSD.BOOLEAN.stringValue().equals(uri) && args.size() == 1) {
            final QueryValueEvaluationStep arg = precompile.apply(args.get(0));
            return bs -> castBoolean(vf, arg.evaluate(bs));
        }
        if (XSD.STRING.stringValue().equals(uri) && args.size() == 1) {
            final QueryValueEvaluationStep arg = precompile.apply(args.get(0));
            return bs -> castString(vf, arg.evaluate(bs));
        }
        return null;
    }

    private static Literal requireStringLiteral(final Value value) {
        if (!(value instanceof Literal lit)) {
            throw new ValueExprEvaluationException("Expected string literal, got: " + value);
        }
        final CoreDatatype dt = lit.getCoreDatatype();
        if (dt == CoreDatatype.XSD.STRING || dt == CoreDatatype.RDF.LANGSTRING || dt == CoreDatatype.RDF.DIRLANGSTRING) {
            return lit;
        }
        throw new ValueExprEvaluationException("Not a string literal: " + lit);
    }

    private static double requireDouble(final Value value) {
        if (!(value instanceof Literal lit) || !lit.getCoreDatatype().isXSDDatatype()
                || !((CoreDatatype.XSD) lit.getCoreDatatype()).isNumericDatatype()) {
            throw new ValueExprEvaluationException("Expected numeric literal, got: " + value);
        }
        try {
            return lit.doubleValue();
        } catch (final NumberFormatException e) {
            throw new ValueExprEvaluationException("Invalid numeric literal: " + lit, e);
        }
    }

    /** XPath fn:round: halves round toward +infinity. */
    private static double fnRound(final double d) {
        if (Double.isNaN(d) || Double.isInfinite(d) || d == 0.0) {
            return d;
        }
        return Math.floor(d + 0.5);
    }

    static String substrCodePoints(final String label, final double startingLoc, final double length) {
        if (Double.isNaN(startingLoc) || Double.isNaN(length)) {
            return "";
        }
        final double roundedStart = fnRound(startingLoc);
        if (roundedStart == Double.POSITIVE_INFINITY) {
            return "";
        }
        final double roundedLen = fnRound(length);
        final double endExclusive;
        if (Double.isInfinite(roundedStart) && roundedStart < 0) {
            if (Double.isInfinite(roundedLen) && roundedLen > 0) {
                return ""; // -INF + +INF = NaN per XPath fn:substring
            }
            return "";
        } else if (Double.isInfinite(roundedLen)) {
            if (roundedLen < 0) {
                return "";
            }
            endExclusive = Double.POSITIVE_INFINITY;
        } else {
            endExclusive = roundedStart + roundedLen;
        }

        final int totalCp = label.codePointCount(0, label.length());
        final int fromCp = Math.max(0, (int) Math.min(totalCp, Math.max(0.0, roundedStart - 1.0)));
        final int toCp = endExclusive == Double.POSITIVE_INFINITY
                ? totalCp
                : Math.max(fromCp, (int) Math.min(totalCp, Math.max(0.0, endExclusive - 1.0)));
        if (fromCp >= toCp) {
            return "";
        }
        final int startOffset = label.offsetByCodePoints(0, fromCp);
        final int endOffset = label.offsetByCodePoints(startOffset, toCp - fromCp);
        return label.substring(startOffset, endOffset);
    }

    private static Literal copyStringMetadata(final ValueFactory vf, final Literal source, final String label) {
        if (source.getLanguage().isPresent()) {
            final Literal.BaseDirection dir = source.getBaseDirection();
            if (dir != Literal.BaseDirection.NONE) {
                return vf.createLiteral(label, source.getLanguage().get(), dir);
            }
            return vf.createLiteral(label, source.getLanguage().get());
        }
        return vf.createLiteral(label);
    }

    /** W3C XPath fn:encode-for-uri over UTF-8 bytes of Unicode scalar values. */
    static String encodeForUriUtf8(final String input) {
        final byte[] utf8 = input.getBytes(StandardCharsets.UTF_8);
        final StringBuilder sb = new StringBuilder(utf8.length);
        for (final byte raw : utf8) {
            final int b = raw & 0xFF;
            if ((b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
                    || b == '-' || b == '_' || b == '.' || b == '~') {
                sb.append((char) b);
            } else {
                sb.append('%').append(HEX[(b >>> 4) & 0xF]).append(HEX[b & 0xF]);
            }
        }
        return sb.toString();
    }

    private static Literal castBoolean(final ValueFactory vf, final Value value) {
        if (!(value instanceof Literal lit) || lit.getLanguage().isPresent()) {
            throw new ValueExprEvaluationException("Cannot cast to xsd:boolean: " + value);
        }
        final CoreDatatype dt = lit.getCoreDatatype();
        if (dt == CoreDatatype.XSD.BOOLEAN) {
            return vf.createLiteral(lit.booleanValue());
        }
        if (dt == CoreDatatype.XSD.STRING) {
            final String s = lit.getLabel().trim();
            if ("true".equals(s) || "1".equals(s)) {
                return vf.createLiteral(true);
            }
            if ("false".equals(s) || "0".equals(s)) {
                return vf.createLiteral(false);
            }
            throw new ValueExprEvaluationException("Invalid xsd:boolean lexical form: " + s);
        }
        if (dt.isXSDDatatype() && ((CoreDatatype.XSD) dt).isNumericDatatype()) {
            try {
                if (dt == CoreDatatype.XSD.DOUBLE || dt == CoreDatatype.XSD.FLOAT) {
                    final double d = lit.doubleValue();
                    return vf.createLiteral(!Double.isNaN(d) && d != 0.0);
                }
                return vf.createLiteral(lit.decimalValue().signum() != 0);
            } catch (final NumberFormatException e) {
                throw new ValueExprEvaluationException("Invalid numeric literal for xsd:boolean cast: " + lit, e);
            }
        }
        throw new ValueExprEvaluationException("Cannot cast " + dt + " to xsd:boolean");
    }

    /** W3C SPARQL 1.1 / XPath F&amp;O §17.1.2 canonical cast to {@code xsd:string}. */
    private static Literal castString(final ValueFactory vf, final Value value) {
        if (value instanceof org.eclipse.rdf4j.model.IRI iri) {
            return vf.createLiteral(iri.stringValue());
        }
        if (!(value instanceof Literal lit) || lit.getLanguage().isPresent()) {
            throw new ValueExprEvaluationException("Cannot cast to xsd:string: " + value);
        }
        final CoreDatatype dt = lit.getCoreDatatype();
        if (dt == CoreDatatype.XSD.STRING) {
            return vf.createLiteral(lit.getLabel());
        }
        if (dt == CoreDatatype.XSD.BOOLEAN) {
            return vf.createLiteral(lit.booleanValue() ? "true" : "false");
        }
        if (dt == CoreDatatype.XSD.DECIMAL) {
            try {
                final java.math.BigDecimal d = lit.decimalValue().stripTrailingZeros();
                return vf.createLiteral(d.scale() <= 0 ? d.toBigInteger().toString() : d.toPlainString());
            } catch (final NumberFormatException e) {
                throw new ValueExprEvaluationException("Invalid xsd:decimal for xsd:string cast: " + lit, e);
            }
        }
        if (dt == CoreDatatype.XSD.DOUBLE || dt == CoreDatatype.XSD.FLOAT) {
            try {
                final double v = dt == CoreDatatype.XSD.FLOAT ? lit.floatValue() : lit.doubleValue();
                if (Double.isNaN(v)) {
                    return vf.createLiteral("NaN");
                }
                if (Double.isInfinite(v)) {
                    return vf.createLiteral(v > 0 ? "INF" : "-INF");
                }
                if (v == 0.0) {
                    return vf.createLiteral(Double.doubleToRawLongBits(v) < 0 ? "-0" : "0");
                }
                final double abs = Math.abs(v);
                if (abs >= 1e-6 && abs < 1e6) {
                    final java.math.BigDecimal bd = (dt == CoreDatatype.XSD.FLOAT
                            ? new java.math.BigDecimal(Float.toString((float) v))
                            : java.math.BigDecimal.valueOf(v)).stripTrailingZeros();
                    return vf.createLiteral(bd.scale() <= 0 ? bd.toBigInteger().toString() : bd.toPlainString());
                }
                return vf.createLiteral(dt == CoreDatatype.XSD.FLOAT ? Float.toString((float) v) : Double.toString(v));
            } catch (final NumberFormatException e) {
                throw new ValueExprEvaluationException("Invalid floating-point literal for xsd:string cast: " + lit, e);
            }
        }
        if (dt.isXSDDatatype() && ((CoreDatatype.XSD) dt).isIntegerDatatype()) {
            try {
                return vf.createLiteral(lit.integerValue().toString());
            } catch (final NumberFormatException e) {
                throw new ValueExprEvaluationException("Invalid integer literal for xsd:string cast: " + lit, e);
            }
        }
        if (dt == CoreDatatype.XSD.DATETIME || dt == CoreDatatype.XSD.DATE || dt == CoreDatatype.XSD.TIME) {
            return vf.createLiteral(lit.getLabel());
        }
        throw new ValueExprEvaluationException("Cannot cast " + dt + " to xsd:string");
    }
}
