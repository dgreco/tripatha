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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.base.CoreDatatype;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.QueryInterruptedException;
import org.eclipse.rdf4j.query.algebra.AggregateOperator;
import org.eclipse.rdf4j.query.algebra.Avg;
import org.eclipse.rdf4j.query.algebra.Count;
import org.eclipse.rdf4j.query.algebra.FunctionCall;
import org.eclipse.rdf4j.query.algebra.Group;
import org.eclipse.rdf4j.query.algebra.GroupElem;
import org.eclipse.rdf4j.query.algebra.MathExpr.MathOp;
import org.eclipse.rdf4j.query.algebra.Sum;
import org.eclipse.rdf4j.query.algebra.ValueExpr;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryBindingSet;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.util.MathUtil;

/**
 * Low-allocation primitive aggregation step for single-key {@code GROUP BY ?g} queries with
 * non-distinct {@code COUNT}, {@code SUM}, and {@code AVG} aggregates (ARCH.md 20.3.18, O50b).
 *
 * <p>Avoids per-row {@code GroupIterator.Key} wrapping, intermediate {@code xsd:string}/{@code xsd:float}
 * literal allocations on casts like {@code AVG(xsd:float(xsd:string(?price)))}, and per-row
 * {@code MathUtil.compute} boxing while preserving exact SPARQL 1.1 numeric promotion, empty-group,
 * unbound-key, and type-error semantics.
 */
final class FastGroupStep implements QueryEvaluationStep {
    private static final Object UNBOUND_KEY = new Object();

    private final QueryEvaluationStep input;
    private final String groupVar;
    private final AggSpec[] specs;
    private final ValueFactory vf;

    private FastGroupStep(final QueryEvaluationStep input, final String groupVar, final AggSpec[] specs,
            final ValueFactory vf) {
        this.input = input;
        this.groupVar = groupVar;
        this.specs = specs;
        this.vf = vf;
    }

    /** Returns whether {@code group} can be handled by {@link FastGroupStep}, without precompiling its child. */
    static boolean supports(final Group group) {
        return parseSpecs(group) != null;
    }

    /** Returns a {@link FastGroupStep} if {@code group} uses only supported single-key aggregates, else {@code null}. */
    static FastGroupStep tryCreate(final Group group, final QueryEvaluationStep input, final ValueFactory vf) {
        final AggSpec[] specs = parseSpecs(group);
        if (specs == null) {
            return null;
        }
        final String groupVar = group.getGroupBindingNames().iterator().next();
        return new FastGroupStep(input, groupVar, specs, vf);
    }

    private static AggSpec[] parseSpecs(final Group group) {
        if (group.getGroupBindingNames().size() != 1) {
            return null;
        }
        final List<GroupElem> elems = group.getGroupElements();
        final AggSpec[] specs = new AggSpec[elems.size()];
        for (int i = 0; i < elems.size(); i++) {
            final AggSpec spec = parseElem(elems.get(i));
            if (spec == null) {
                return null;
            }
            specs[i] = spec;
        }
        return specs;
    }

    private static AggSpec parseElem(final GroupElem elem) {
        final AggregateOperator op = elem.getOperator();
        if (op == null || op.isDistinct()) {
            return null;
        }
        final String outName = elem.getName();
        if (op instanceof Count count) {
            final ValueExpr arg = count.getArg();
            if (arg == null) {
                return new AggSpec(Kind.COUNT_ALL, outName, null, CastMode.NONE);
            }
            if (arg instanceof Var v && !v.hasValue()) {
                return new AggSpec(Kind.COUNT_VAR, outName, v.getName(), CastMode.NONE);
            }
            return null;
        }
        if (op instanceof Avg avg) {
            return parseNumeric(Kind.AVG, outName, avg.getArg());
        }
        if (op instanceof Sum sum) {
            return parseNumeric(Kind.SUM, outName, sum.getArg());
        }
        return null;
    }

    private static AggSpec parseNumeric(final Kind kind, final String outName, final ValueExpr arg) {
        if (arg instanceof Var v && !v.hasValue()) {
            return new AggSpec(kind, outName, v.getName(), CastMode.NONE);
        }
        final String floatVar = unwrapStringCast(arg, XSD.FLOAT.stringValue());
        if (floatVar != null) {
            return new AggSpec(kind, outName, floatVar, CastMode.FLOAT);
        }
        final String doubleVar = unwrapStringCast(arg, XSD.DOUBLE.stringValue());
        if (doubleVar != null) {
            return new AggSpec(kind, outName, doubleVar, CastMode.DOUBLE);
        }
        return null;
    }

    /** Matches {@code targetType(xsd:string(?var))} or {@code targetType(?var)} where {@code ?var} is unbound. */
    static String unwrapStringCast(final ValueExpr expr, final String targetTypeUri) {
        if (!(expr instanceof FunctionCall outer) || !targetTypeUri.equals(outer.getURI())
                || outer.getArgs().size() != 1) {
            return null;
        }
        final ValueExpr inner = outer.getArgs().get(0);
        if (inner instanceof Var v && !v.hasValue()) {
            return v.getName();
        }
        if (inner instanceof FunctionCall strCall && XSD.STRING.stringValue().equals(strCall.getURI())
                && strCall.getArgs().size() == 1 && strCall.getArgs().get(0) instanceof Var v && !v.hasValue()) {
            return v.getName();
        }
        return null;
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) throws QueryEvaluationException {
        // Materialize lazily on first hasNext() so outer TimeLimitIteration / cross-thread close()
        // wraps this iteration before evaluation begins and can abort it immediately on timeout.
        return new LazyGroupIteration(bindings);
    }

    private final class LazyGroupIteration implements CloseableIteration<BindingSet> {
        private final BindingSet bindings;
        private volatile boolean closed;
        private volatile CloseableIteration<BindingSet> activeInput;
        private Iterator<BindingSet> results;

        LazyGroupIteration(final BindingSet bindings) {
            this.bindings = bindings;
        }

        private void ensureMaterialized() throws QueryEvaluationException {
            if (results != null) {
                return;
            }
            if (closed) {
                results = Collections.emptyIterator();
                return;
            }
            final CloseableIteration<BindingSet> it = input.evaluate(bindings);
            activeInput = it;
            if (closed) {
                activeInput = null;
                it.close();
                results = Collections.emptyIterator();
                return;
            }
            try {
                if (specs.length == 1) {
                    results = materializeSingle(it, specs[0]);
                } else {
                    results = materializeMulti(it);
                }
            } finally {
                activeInput = null;
                it.close();
            }
        }

        private Iterator<BindingSet> materializeSingle(final CloseableIteration<BindingSet> it, final AggSpec spec) {
            final Map<Object, Acc> groups = new LinkedHashMap<>();
            int checks = 0;
            while (!closed && it.hasNext()) {
                if ((++checks & 0x3FF) == 0 && Thread.currentThread().isInterrupted()) {
                    throw new QueryInterruptedException("Query interrupted during aggregation");
                }
                final BindingSet bs = it.next();
                final Value gv = bs.getValue(groupVar);
                final Object key = gv != null ? gv : UNBOUND_KEY;
                Acc acc = groups.get(key);
                if (acc == null) {
                    acc = new Acc(spec);
                    groups.put(key, acc);
                }
                acc.add(bs);
            }
            if (closed) {
                return Collections.emptyIterator();
            }
            final List<BindingSet> out = new ArrayList<>(groups.size());
            for (final Map.Entry<Object, Acc> entry : groups.entrySet()) {
                final QueryBindingSet row = new QueryBindingSet(bindings);
                if (entry.getKey() != UNBOUND_KEY) {
                    row.setBinding(groupVar, (Value) entry.getKey());
                }
                final Value val = entry.getValue().finish(vf);
                if (val != null) {
                    row.setBinding(spec.outName, val);
                }
                out.add(row);
            }
            return out.iterator();
        }

        private Iterator<BindingSet> materializeMulti(final CloseableIteration<BindingSet> it) {
            final Map<Object, Acc[]> groups = new LinkedHashMap<>();
            int checks = 0;
            while (!closed && it.hasNext()) {
                if ((++checks & 0x3FF) == 0 && Thread.currentThread().isInterrupted()) {
                    throw new QueryInterruptedException("Query interrupted during aggregation");
                }
                final BindingSet bs = it.next();
                final Value gv = bs.getValue(groupVar);
                final Object key = gv != null ? gv : UNBOUND_KEY;
                Acc[] accs = groups.get(key);
                if (accs == null) {
                    accs = new Acc[specs.length];
                    for (int i = 0; i < specs.length; i++) {
                        accs[i] = new Acc(specs[i]);
                    }
                    groups.put(key, accs);
                }
                for (int i = 0; i < specs.length; i++) {
                    accs[i].add(bs);
                }
            }
            if (closed) {
                return Collections.emptyIterator();
            }
            final List<BindingSet> out = new ArrayList<>(groups.size());
            for (final Map.Entry<Object, Acc[]> entry : groups.entrySet()) {
                final QueryBindingSet row = new QueryBindingSet(bindings);
                if (entry.getKey() != UNBOUND_KEY) {
                    row.setBinding(groupVar, (Value) entry.getKey());
                }
                final Acc[] accs = entry.getValue();
                for (int i = 0; i < specs.length; i++) {
                    final Value val = accs[i].finish(vf);
                    if (val != null) {
                        row.setBinding(specs[i].outName, val);
                    }
                }
                out.add(row);
            }
            return out.iterator();
        }

        @Override
        public boolean hasNext() throws QueryEvaluationException {
            if (closed) {
                return false;
            }
            ensureMaterialized();
            return !closed && results.hasNext();
        }

        @Override
        public BindingSet next() throws QueryEvaluationException {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return results.next();
        }

        @Override
        public void remove() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() throws QueryEvaluationException {
            closed = true;
            final CloseableIteration<BindingSet> in = activeInput;
            if (in != null) {
                in.close();
            }
        }
    }

    static float parseXsdFloat(final String raw) throws NumberFormatException {
        final String s = raw.trim();
        if ("INF".equals(s) || "+INF".equals(s)) {
            return Float.POSITIVE_INFINITY;
        }
        if ("-INF".equals(s)) {
            return Float.NEGATIVE_INFINITY;
        }
        if ("NaN".equals(s)) {
            return Float.NaN;
        }
        return Float.parseFloat(s);
    }

    static double parseXsdDouble(final String raw) throws NumberFormatException {
        final String s = raw.trim();
        if ("INF".equals(s) || "+INF".equals(s)) {
            return Double.POSITIVE_INFINITY;
        }
        if ("-INF".equals(s)) {
            return Double.NEGATIVE_INFINITY;
        }
        if ("NaN".equals(s)) {
            return Double.NaN;
        }
        return Double.parseDouble(s);
    }

    private enum Kind { COUNT_ALL, COUNT_VAR, SUM, AVG }

    private enum CastMode { NONE, FLOAT, DOUBLE }

    private record AggSpec(Kind kind, String outName, String varName, CastMode cast) {
    }

    private static final class Acc {
        private final AggSpec spec;
        private long count;
        private boolean error;

        // Numeric accumulation state (promotion order: 0=INT, 1=BIGINT, 2=DECIMAL, 3=FLOAT, 4=DOUBLE)
        private int mode;
        private long longSum;
        private BigInteger bigIntSum;
        private BigDecimal decSum;
        private float floatSum;
        private double doubleSum;

        Acc(final AggSpec spec) {
            this.spec = spec;
            if (spec.cast == CastMode.FLOAT) {
                this.mode = 3;
            } else if (spec.cast == CastMode.DOUBLE) {
                this.mode = 4;
            }
        }

        void add(final BindingSet bs) {
            if (spec.kind == Kind.COUNT_ALL) {
                count++;
                return;
            }
            final Value v = bs.getValue(spec.varName);
            if (v == null) {
                return;
            }
            if (spec.kind == Kind.COUNT_VAR) {
                count++;
                return;
            }
            if (error) {
                return;
            }
            if (spec.cast == CastMode.FLOAT) {
                try {
                    floatSum += parseXsdFloat(v.stringValue());
                    count++;
                } catch (final NumberFormatException ignored) {
                    // Matches RDF4J GroupIterator: ValueExprEvaluationException in the arg skips the row.
                }
                return;
            }
            if (spec.cast == CastMode.DOUBLE) {
                try {
                    doubleSum += parseXsdDouble(v.stringValue());
                    count++;
                } catch (final NumberFormatException ignored) {
                    // Matches RDF4J GroupIterator: ValueExprEvaluationException in the arg skips the row.
                }
                return;
            }
            if (!(v instanceof Literal lit)) {
                error = true;
                return;
            }
            final CoreDatatype.XSD xsd = lit.getCoreDatatype().asXSDDatatype().orElse(null);
            if (xsd == null || !xsd.isNumericDatatype()) {
                error = true;
                return;
            }
            try {
                if (xsd.isIntegerDatatype()) {
                    addInteger(lit);
                } else if (xsd == CoreDatatype.XSD.DECIMAL) {
                    addDecimal(lit.decimalValue());
                } else if (xsd == CoreDatatype.XSD.FLOAT) {
                    addFloat(lit.floatValue());
                } else if (xsd == CoreDatatype.XSD.DOUBLE) {
                    addDouble(lit.doubleValue());
                } else {
                    error = true;
                    return;
                }
                count++;
            } catch (final NumberFormatException e) {
                error = true;
            }
        }

        private void addInteger(final Literal lit) {
            if (mode == 0) {
                try {
                    longSum = Math.addExact(longSum, lit.longValue());
                    return;
                } catch (final ArithmeticException | NumberFormatException overflow) {
                    bigIntSum = BigInteger.valueOf(longSum);
                    mode = 1;
                }
            }
            if (mode == 1) {
                bigIntSum = bigIntSum.add(lit.integerValue());
            } else if (mode == 2) {
                decSum = decSum.add(lit.decimalValue());
            } else if (mode == 3) {
                floatSum += lit.floatValue();
            } else {
                doubleSum += lit.doubleValue();
            }
        }

        private void addDecimal(final BigDecimal d) {
            if (mode == 0) {
                decSum = BigDecimal.valueOf(longSum).add(d);
                mode = 2;
            } else if (mode == 1) {
                decSum = new BigDecimal(bigIntSum).add(d);
                mode = 2;
            } else if (mode == 2) {
                decSum = decSum.add(d);
            } else if (mode == 3) {
                floatSum += d.floatValue();
            } else {
                doubleSum += d.doubleValue();
            }
        }

        private void addFloat(final float f) {
            if (mode == 0) {
                floatSum = longSum + f;
                mode = 3;
            } else if (mode == 1) {
                floatSum = bigIntSum.floatValue() + f;
                mode = 3;
            } else if (mode == 2) {
                floatSum = decSum.floatValue() + f;
                mode = 3;
            } else if (mode == 3) {
                floatSum += f;
            } else {
                doubleSum += f;
            }
        }

        private void addDouble(final double d) {
            if (mode == 0) {
                doubleSum = longSum + d;
                mode = 4;
            } else if (mode == 1) {
                doubleSum = bigIntSum.doubleValue() + d;
                mode = 4;
            } else if (mode == 2) {
                doubleSum = decSum.doubleValue() + d;
                mode = 4;
            } else if (mode == 3) {
                doubleSum = floatSum + d;
                mode = 4;
            } else {
                doubleSum += d;
            }
        }

        Value finish(final ValueFactory vf) {
            if (spec.kind == Kind.COUNT_ALL || spec.kind == Kind.COUNT_VAR) {
                return vf.createLiteral(BigInteger.valueOf(count));
            }
            if (error) {
                return null;
            }
            if (count == 0) {
                return vf.createLiteral("0", CoreDatatype.XSD.INTEGER);
            }
            if (spec.kind == Kind.SUM) {
                return sumLiteral(vf);
            }
            // AVG
            if (mode == 3) {
                return vf.createLiteral(floatSum / (float) count);
            }
            if (mode == 4) {
                return vf.createLiteral(doubleSum / (double) count);
            }
            try {
                return MathUtil.compute(sumLiteral(vf), vf.createLiteral(BigInteger.valueOf(count)), MathOp.DIVIDE);
            } catch (final ValueExprEvaluationException e) {
                return null;
            }
        }

        private Literal sumLiteral(final ValueFactory vf) {
            return switch (mode) {
                case 0 -> vf.createLiteral(BigInteger.valueOf(longSum));
                case 1 -> vf.createLiteral(bigIntSum);
                case 2 -> vf.createLiteral(decSum);
                case 3 -> vf.createLiteral(floatSum);
                default -> vf.createLiteral(doubleSum);
            };
        }
    }
}
