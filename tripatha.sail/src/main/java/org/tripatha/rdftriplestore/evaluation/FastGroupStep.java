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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.base.CoreDatatype;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.MutableBindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.QueryInterruptedException;
import org.eclipse.rdf4j.query.algebra.AggregateOperator;
import org.eclipse.rdf4j.query.algebra.Avg;
import org.eclipse.rdf4j.query.algebra.Count;
import org.eclipse.rdf4j.query.algebra.FunctionCall;
import org.eclipse.rdf4j.query.algebra.Group;
import org.eclipse.rdf4j.query.algebra.GroupElem;
import org.eclipse.rdf4j.query.algebra.MathExpr.MathOp;
import org.eclipse.rdf4j.query.algebra.Max;
import org.eclipse.rdf4j.query.algebra.Min;
import org.eclipse.rdf4j.query.algebra.Sample;
import org.eclipse.rdf4j.query.algebra.Sum;
import org.eclipse.rdf4j.query.algebra.ValueExpr;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.eclipse.rdf4j.query.algebra.evaluation.util.MathUtil;
import org.eclipse.rdf4j.query.algebra.evaluation.util.ValueComparator;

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
    private final int keyCount;
    private final Function<BindingSet, Value> group1Get;
    private final BiConsumer<Value, MutableBindingSet> group1Set;
    private final Function<BindingSet, Value> group2Get;
    private final BiConsumer<Value, MutableBindingSet> group2Set;
    private final Function<BindingSet, Value>[] groupNGet;
    private final BiConsumer<Value, MutableBindingSet>[] groupNSet;
    private final AggSpec[] specs;
    private final ValueFactory vf;
    private final QueryEvaluationContext context;

    @SuppressWarnings("unchecked")
    private FastGroupStep(final QueryEvaluationStep input, final List<String> groupVars,
            final AggSpec[] specs, final ValueFactory vf, final QueryEvaluationContext context) {
        this.input = input;
        this.keyCount = groupVars.size();
        if (keyCount == 0) {
            this.group1Get = null;
            this.group1Set = null;
            this.group2Get = null;
            this.group2Set = null;
            this.groupNGet = null;
            this.groupNSet = null;
        } else if (keyCount == 1) {
            this.group1Get = context.getValue(groupVars.get(0));
            this.group1Set = context.setBinding(groupVars.get(0));
            this.group2Get = null;
            this.group2Set = null;
            this.groupNGet = null;
            this.groupNSet = null;
        } else if (keyCount == 2) {
            this.group1Get = context.getValue(groupVars.get(0));
            this.group1Set = context.setBinding(groupVars.get(0));
            this.group2Get = context.getValue(groupVars.get(1));
            this.group2Set = context.setBinding(groupVars.get(1));
            this.groupNGet = null;
            this.groupNSet = null;
        } else {
            this.group1Get = null;
            this.group1Set = null;
            this.group2Get = null;
            this.group2Set = null;
            this.groupNGet = new Function[keyCount];
            this.groupNSet = new BiConsumer[keyCount];
            for (int i = 0; i < keyCount; i++) {
                this.groupNGet[i] = context.getValue(groupVars.get(i));
                this.groupNSet[i] = context.setBinding(groupVars.get(i));
            }
        }
        this.specs = specs;
        this.vf = vf;
        this.context = context;
    }

    /** Returns whether {@code group} can be handled by {@link FastGroupStep}, without precompiling its child. */
    static boolean supports(final Group group) {
        return parseSpecs(group, null) != null;
    }

    /** Returns a {@link FastGroupStep} if {@code group} uses only supported aggregates (0, 1, 2, or N keys), else {@code null}. */
    static FastGroupStep tryCreate(final Group group, final QueryEvaluationStep input, final ValueFactory vf,
            final QueryEvaluationContext context) {
        final AggSpec[] specs = parseSpecs(group, context);
        if (specs == null) {
            return null;
        }
        return new FastGroupStep(input, new ArrayList<>(group.getGroupBindingNames()), specs, vf, context);
    }

    static AggSpec[] parseSpecs(final Group group, final QueryEvaluationContext context) {
        final List<GroupElem> elems = group.getGroupElements();
        if (group.getGroupBindingNames().isEmpty() && elems.isEmpty()) {
            return null;
        }
        final AggSpec[] specs = new AggSpec[elems.size()];
        for (int i = 0; i < elems.size(); i++) {
            final AggSpec spec = parseElem(elems.get(i), context);
            if (spec == null) {
                return null;
            }
            specs[i] = spec;
        }
        return specs;
    }

    private static AggSpec parseElem(final GroupElem elem, final QueryEvaluationContext context) {
        final AggregateOperator op = elem.getOperator();
        if (op == null) {
            return null;
        }
        final String outName = elem.getName();
        final BiConsumer<Value, MutableBindingSet> outSet = context != null ? context.setBinding(outName) : null;
        if (op instanceof Count count) {
            final ValueExpr arg = count.getArg();
            if (count.isDistinct()) {
                if (arg instanceof Var v && !v.hasValue()) {
                    return new AggSpec(Kind.COUNT_DISTINCT_VAR, outSet, v.getName(),
                            context != null ? context.getValue(v.getName()) : null, CastMode.NONE);
                }
                return null;
            }
            if (arg == null) {
                return new AggSpec(Kind.COUNT_ALL, outSet, null, null, CastMode.NONE);
            }
            if (arg instanceof Var v && !v.hasValue()) {
                return new AggSpec(Kind.COUNT_VAR, outSet, v.getName(), context != null ? context.getValue(v.getName()) : null, CastMode.NONE);
            }
            return null;
        }
        if (op.isDistinct()) {
            return null;
        }
        if (op instanceof Avg avg) {
            return parseNumeric(Kind.AVG, outSet, avg.getArg(), context);
        }
        if (op instanceof Sum sum) {
            return parseNumeric(Kind.SUM, outSet, sum.getArg(), context);
        }
        if (op instanceof Min min && min.getArg() instanceof Var v && !v.hasValue()) {
            return new AggSpec(Kind.MIN, outSet, v.getName(), context != null ? context.getValue(v.getName()) : null, CastMode.NONE);
        }
        if (op instanceof Max max && max.getArg() instanceof Var v && !v.hasValue()) {
            return new AggSpec(Kind.MAX, outSet, v.getName(), context != null ? context.getValue(v.getName()) : null, CastMode.NONE);
        }
        if (op instanceof Sample sample && sample.getArg() instanceof Var v && !v.hasValue()) {
            return new AggSpec(Kind.SAMPLE, outSet, v.getName(), context != null ? context.getValue(v.getName()) : null, CastMode.NONE);
        }
        return null;
    }

    private static AggSpec parseNumeric(final Kind kind, final BiConsumer<Value, MutableBindingSet> outSet,
            final ValueExpr arg, final QueryEvaluationContext context) {
        if (arg instanceof Var v && !v.hasValue()) {
            return new AggSpec(kind, outSet, v.getName(), context != null ? context.getValue(v.getName()) : null, CastMode.NONE);
        }
        final String floatVar = unwrapStringCast(arg, XSD.FLOAT.stringValue());
        if (floatVar != null) {
            return new AggSpec(kind, outSet, floatVar, context != null ? context.getValue(floatVar) : null, CastMode.FLOAT);
        }
        final String doubleVar = unwrapStringCast(arg, XSD.DOUBLE.stringValue());
        if (doubleVar != null) {
            return new AggSpec(kind, outSet, doubleVar, context != null ? context.getValue(doubleVar) : null, CastMode.DOUBLE);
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
                if (keyCount == 0) {
                    results = materializeGlobal(it);
                } else if (specs.length == 1) {
                    results = materializeSingle(it, specs[0]);
                } else {
                    results = materializeMulti(it);
                }
            } finally {
                activeInput = null;
                it.close();
            }
        }

        /** Zero-key global aggregation with zero HashMap lookup or key boxing (O65). */
        private Iterator<BindingSet> materializeGlobal(final CloseableIteration<BindingSet> it) {
            final Acc[] accs = new Acc[specs.length];
            ValueComparator vc = null;
            for (int i = 0; i < specs.length; i++) {
                accs[i] = new Acc(specs[i]);
                if (vc == null && (specs[i].kind == Kind.MIN || specs[i].kind == Kind.MAX)) {
                    vc = new TripathaValueComparator();
                }
            }
            int checks = 0;
            while (!closed && it.hasNext()) {
                if ((++checks & 0x3FF) == 0 && Thread.currentThread().isInterrupted()) {
                    throw new QueryInterruptedException("Query interrupted during aggregation");
                }
                final BindingSet bs = it.next();
                for (int i = 0; i < accs.length; i++) {
                    accs[i].add(bs, vc);
                }
            }
            if (closed) {
                return Collections.emptyIterator();
            }
            final MutableBindingSet row = bindings.isEmpty() ? context.createBindingSet() : context.createBindingSet(bindings);
            for (int i = 0; i < accs.length; i++) {
                final Value val = accs[i].finish(vf);
                if (val != null) {
                    specs[i].outSet.accept(val, row);
                }
            }
            return Collections.singletonList((BindingSet) row).iterator();
        }

        private Object keyOf(final BindingSet bs) {
            if (keyCount == 1) {
                final Value g1 = group1Get.apply(bs);
                return g1 != null ? g1 : UNBOUND_KEY;
            }
            if (keyCount == 2) {
                final Value g1 = group1Get.apply(bs);
                final Value g2 = group2Get.apply(bs);
                return new PairKey(g1 != null ? g1 : UNBOUND_KEY, g2 != null ? g2 : UNBOUND_KEY);
            }
            final Object[] vals = new Object[keyCount];
            for (int i = 0; i < keyCount; i++) {
                final Value g = groupNGet[i].apply(bs);
                vals[i] = g != null ? g : UNBOUND_KEY;
            }
            return new ArrayKey(vals);
        }

        private void bindKey(final MutableBindingSet row, final Object key) {
            if (keyCount == 1) {
                if (key != UNBOUND_KEY) {
                    group1Set.accept((Value) key, row);
                }
            } else if (keyCount == 2) {
                final PairKey pk = (PairKey) key;
                if (pk.k1 != UNBOUND_KEY) {
                    group1Set.accept((Value) pk.k1, row);
                }
                if (pk.k2 != UNBOUND_KEY) {
                    group2Set.accept((Value) pk.k2, row);
                }
            } else {
                final Object[] vals = ((ArrayKey) key).vals;
                for (int i = 0; i < keyCount; i++) {
                    if (vals[i] != UNBOUND_KEY) {
                        groupNSet[i].accept((Value) vals[i], row);
                    }
                }
            }
        }

        private Iterator<BindingSet> materializeSingle(final CloseableIteration<BindingSet> it, final AggSpec spec) {
            final Map<Object, Acc> groups = new LinkedHashMap<>();
            final ValueComparator vc = (spec.kind == Kind.MIN || spec.kind == Kind.MAX) ? new TripathaValueComparator() : null;
            int checks = 0;
            while (!closed && it.hasNext()) {
                if ((++checks & 0x3FF) == 0 && Thread.currentThread().isInterrupted()) {
                    throw new QueryInterruptedException("Query interrupted during aggregation");
                }
                final BindingSet bs = it.next();
                final Object key = keyOf(bs);
                Acc acc = groups.get(key);
                if (acc == null) {
                    acc = new Acc(spec);
                    groups.put(key, acc);
                }
                acc.add(bs, vc);
            }
            if (closed) {
                return Collections.emptyIterator();
            }
            final List<BindingSet> out = new ArrayList<>(groups.size());
            for (final Map.Entry<Object, Acc> entry : groups.entrySet()) {
                final MutableBindingSet row = bindings.isEmpty() ? context.createBindingSet() : context.createBindingSet(bindings);
                bindKey(row, entry.getKey());
                final Value val = entry.getValue().finish(vf);
                if (val != null) {
                    spec.outSet.accept(val, row);
                }
                out.add(row);
            }
            return out.iterator();
        }

        private Iterator<BindingSet> materializeMulti(final CloseableIteration<BindingSet> it) {
            final Map<Object, Acc[]> groups = new LinkedHashMap<>();
            ValueComparator vc = null;
            for (final AggSpec spec : specs) {
                if (spec.kind == Kind.MIN || spec.kind == Kind.MAX) {
                    vc = new TripathaValueComparator();
                    break;
                }
            }
            int checks = 0;
            while (!closed && it.hasNext()) {
                if ((++checks & 0x3FF) == 0 && Thread.currentThread().isInterrupted()) {
                    throw new QueryInterruptedException("Query interrupted during aggregation");
                }
                final BindingSet bs = it.next();
                final Object key = keyOf(bs);
                Acc[] accs = groups.get(key);
                if (accs == null) {
                    accs = new Acc[specs.length];
                    for (int i = 0; i < specs.length; i++) {
                        accs[i] = new Acc(specs[i]);
                    }
                    groups.put(key, accs);
                }
                for (int i = 0; i < specs.length; i++) {
                    accs[i].add(bs, vc);
                }
            }
            if (closed) {
                return Collections.emptyIterator();
            }
            final List<BindingSet> out = new ArrayList<>(groups.size());
            for (final Map.Entry<Object, Acc[]> entry : groups.entrySet()) {
                final MutableBindingSet row = bindings.isEmpty() ? context.createBindingSet() : context.createBindingSet(bindings);
                bindKey(row, entry.getKey());
                final Acc[] accs = entry.getValue();
                for (int i = 0; i < specs.length; i++) {
                    final Value val = accs[i].finish(vf);
                    if (val != null) {
                        specs[i].outSet.accept(val, row);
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

    private static final float[] POW10_F = {
            1f, 10f, 100f, 1_000f, 10_000f, 100_000f, 1_000_000f, 10_000_000f
    };
    private static final double[] POW10_D = {
            1d, 1e1d, 1e2d, 1e3d, 1e4d, 1e5d, 1e6d, 1e7d, 1e8d, 1e9d, 1e10d, 1e11d, 1e12d, 1e13d, 1e14d, 1e15d
    };

    /**
     * Exact fast path for short ASCII decimal literals (ARCH.md 20.3.21, O53b): when mantissa has
     * &lt;= 7 digits and fractional scale &lt;= 7, both {@code (float) mantissa} and
     * {@code POW10_F[scale]} are exact in IEEE-754 binary32, so one float division is bit-identical
     * to {@link Float#parseFloat(String)} without {@code FloatingDecimal} allocation.
     */
    static float parseXsdFloat(final String raw) throws NumberFormatException {
        final int len = raw.length();
        int i = 0;
        int end = len;
        while (i < end && raw.charAt(i) <= ' ') {
            i++;
        }
        while (end > i && raw.charAt(end - 1) <= ' ') {
            end--;
        }
        if (i == end) {
            throw new NumberFormatException("Empty float string");
        }
        final char first = raw.charAt(i);
        boolean neg = false;
        int p = i;
        if (first == '-') {
            neg = true;
            p++;
        } else if (first == '+') {
            p++;
        }
        int mantissa = 0;
        int digits = 0;
        int sigDigits = 0;
        int fracDigits = 0;
        boolean seenDot = false;
        boolean fastOk = p < end;
        while (p < end) {
            final char c = raw.charAt(p++);
            if (c >= '0' && c <= '9') {
                final int d = c - '0';
                digits++;
                if (seenDot) {
                    fracDigits++;
                }
                if (sigDigits > 0 || d != 0) {
                    sigDigits++;
                    if (sigDigits > 7) {
                        fastOk = false;
                        break;
                    }
                    mantissa = mantissa * 10 + d;
                }
            } else if (c == '.' && !seenDot) {
                seenDot = true;
            } else {
                fastOk = false;
                break;
            }
        }
        if (fastOk && digits > 0 && fracDigits <= 7) {
            final float val = fracDigits == 0 ? (float) mantissa : ((float) mantissa) / POW10_F[fracDigits];
            return neg ? -val : val;
        }
        final String s = (i == 0 && end == len) ? raw : raw.substring(i, end);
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

    /**
     * Exact fast path for short ASCII decimal literals into IEEE-754 binary64 (O53b): when mantissa
     * has &lt;= 15 significant digits and fractional scale &lt;= 15, both operands are exact in
     * {@code double} so one division is bit-identical to {@link Double#parseDouble(String)}.
     */
    static double parseXsdDouble(final String raw) throws NumberFormatException {
        final int len = raw.length();
        int i = 0;
        int end = len;
        while (i < end && raw.charAt(i) <= ' ') {
            i++;
        }
        while (end > i && raw.charAt(end - 1) <= ' ') {
            end--;
        }
        if (i == end) {
            throw new NumberFormatException("Empty double string");
        }
        final char first = raw.charAt(i);
        boolean neg = false;
        int p = i;
        if (first == '-') {
            neg = true;
            p++;
        } else if (first == '+') {
            p++;
        }
        long mantissa = 0L;
        int digits = 0;
        int sigDigits = 0;
        int fracDigits = 0;
        boolean seenDot = false;
        boolean fastOk = p < end;
        while (p < end) {
            final char c = raw.charAt(p++);
            if (c >= '0' && c <= '9') {
                final int d = c - '0';
                digits++;
                if (seenDot) {
                    fracDigits++;
                }
                if (sigDigits > 0 || d != 0) {
                    sigDigits++;
                    if (sigDigits > 15) {
                        fastOk = false;
                        break;
                    }
                    mantissa = mantissa * 10L + d;
                }
            } else if (c == '.' && !seenDot) {
                seenDot = true;
            } else {
                fastOk = false;
                break;
            }
        }
        if (fastOk && digits > 0 && fracDigits <= 15) {
            final double val = fracDigits == 0 ? (double) mantissa : ((double) mantissa) / POW10_D[fracDigits];
            return neg ? -val : val;
        }
        final String s = (i == 0 && end == len) ? raw : raw.substring(i, end);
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

    enum Kind { COUNT_ALL, COUNT_VAR, COUNT_DISTINCT_VAR, SUM, AVG, MIN, MAX, SAMPLE }

    enum CastMode { NONE, FLOAT, DOUBLE }

    record PairKey(Object k1, Object k2) {
    }

    /** Multi-key group tuple for 3+ {@code GROUP BY} variables (O65). */
    static final class ArrayKey {
        final Object[] vals;
        private final int hash;

        ArrayKey(final Object[] vals) {
            this.vals = vals;
            this.hash = Arrays.hashCode(vals);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(final Object obj) {
            return this == obj || (obj instanceof ArrayKey other && hash == other.hash && Arrays.equals(vals, other.vals));
        }
    }

    record AggSpec(Kind kind, BiConsumer<Value, MutableBindingSet> outSet, String argVar,
            Function<BindingSet, Value> varGet, CastMode cast) {
    }

    static final class Acc {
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
        private Value extreme;
        private Set<Value> distinct;

        Acc(final AggSpec spec) {
            this.spec = spec;
            if (spec.kind == Kind.COUNT_DISTINCT_VAR) {
                this.distinct = new HashSet<>();
            } else if (spec.cast == CastMode.FLOAT) {
                this.mode = 3;
            } else if (spec.cast == CastMode.DOUBLE) {
                this.mode = 4;
            }
        }

        void add(final BindingSet bs, final ValueComparator vc) {
            if (spec.kind == Kind.COUNT_ALL) {
                count++;
                return;
            }
            final Value v = spec.varGet.apply(bs);
            if (v == null) {
                return;
            }
            if (spec.kind == Kind.COUNT_VAR) {
                count++;
                return;
            }
            if (spec.kind == Kind.COUNT_DISTINCT_VAR) {
                if (distinct.add(v)) {
                    count++;
                }
                return;
            }
            if (spec.kind == Kind.MIN) {
                if (extreme == null || vc.compare(v, extreme) < 0) {
                    extreme = v;
                }
                return;
            }
            if (spec.kind == Kind.MAX) {
                if (extreme == null || vc.compare(v, extreme) > 0) {
                    extreme = v;
                }
                return;
            }
            if (spec.kind == Kind.SAMPLE) {
                if (extreme == null) {
                    extreme = v;
                }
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

        void merge(final Acc other, final ValueComparator vc) {
            if (spec.kind == Kind.COUNT_ALL || spec.kind == Kind.COUNT_VAR) {
                count += other.count;
                return;
            }
            if (spec.kind == Kind.COUNT_DISTINCT_VAR) {
                if (other.distinct != null) {
                    for (final Value v : other.distinct) {
                        if (distinct.add(v)) {
                            count++;
                        }
                    }
                }
                return;
            }
            if (spec.kind == Kind.MIN) {
                if (other.extreme != null && (extreme == null || vc.compare(other.extreme, extreme) < 0)) {
                    extreme = other.extreme;
                }
                return;
            }
            if (spec.kind == Kind.MAX) {
                if (other.extreme != null && (extreme == null || vc.compare(other.extreme, extreme) > 0)) {
                    extreme = other.extreme;
                }
                return;
            }
            if (spec.kind == Kind.SAMPLE) {
                if (extreme == null && other.extreme != null) {
                    extreme = other.extreme;
                }
                return;
            }
            if (error || other.error) {
                error = true;
                return;
            }
            if (other.count == 0) {
                return;
            }
            switch (other.mode) {
                case 0 -> addLongVal(other.longSum);
                case 1 -> addBigIntVal(other.bigIntSum);
                case 2 -> addDecimal(other.decSum);
                case 3 -> addFloat(other.floatSum);
                default -> addDouble(other.doubleSum);
            }
            count += other.count;
        }

        private void addLongVal(final long val) {
            if (mode == 0) {
                try {
                    longSum = Math.addExact(longSum, val);
                    return;
                } catch (final ArithmeticException overflow) {
                    bigIntSum = BigInteger.valueOf(longSum);
                    mode = 1;
                }
            }
            if (mode == 1) {
                bigIntSum = bigIntSum.add(BigInteger.valueOf(val));
            } else if (mode == 2) {
                decSum = decSum.add(BigDecimal.valueOf(val));
            } else if (mode == 3) {
                floatSum += (float) val;
            } else {
                doubleSum += (double) val;
            }
        }

        private void addBigIntVal(final BigInteger val) {
            if (mode == 0) {
                bigIntSum = BigInteger.valueOf(longSum).add(val);
                mode = 1;
            } else if (mode == 1) {
                bigIntSum = bigIntSum.add(val);
            } else if (mode == 2) {
                decSum = decSum.add(new BigDecimal(val));
            } else if (mode == 3) {
                floatSum += val.floatValue();
            } else {
                doubleSum += val.doubleValue();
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
            if (spec.kind == Kind.COUNT_ALL || spec.kind == Kind.COUNT_VAR || spec.kind == Kind.COUNT_DISTINCT_VAR) {
                return vf.createLiteral(BigInteger.valueOf(count));
            }
            if (spec.kind == Kind.MIN || spec.kind == Kind.MAX || spec.kind == Kind.SAMPLE) {
                return extreme;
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
