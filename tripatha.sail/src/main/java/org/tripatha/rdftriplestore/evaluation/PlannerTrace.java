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

import java.util.List;
import java.util.Map;
import java.util.StringJoiner;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.Var;

import org.tripatha.rdftriplestore.evaluation.index.IndexedStatementPattern;
import org.tripatha.store.trace.StoreTrace;

/** Formats decisions from values the optimizer already computed. Never asks it for another estimate. */
final class PlannerTrace {
    private PlannerTrace() {
    }

    static void estimate(final StatementPattern sp, final double plain, final double result, final String source) {
        StoreTrace.planningNote("estimate", () -> {
            final String adjustment = switch (sp) {
                case ValueRangePattern range when range.getRanges().isEmpty() -> ", empty range, minimum one";
                case ValueRangePattern range when range.getCount() == null && range.getHistogramEstimate() == null ->
                        ", range heuristic on " + number(plain);
                case ValueRangePattern ignored -> ", value range on " + number(plain);
                case IndexedStatementPattern ignored -> ", index selectivity on " + number(plain);
                default -> "";
            };
            return pattern(sp) + " = " + number(result) + " (" + source + adjustment + ")";
        });
    }

    static void counted(final StatementPattern sp, final long count, final long cap,
            final boolean enabled, final boolean requested, final double cells) {
        StoreTrace.planningNote("range", () -> {
            final String histogram;
            if (!enabled) {
                histogram = "disabled";
            } else if (!requested) {
                histogram = "skipped, cached predicate fits";
            } else {
                histogram = Double.isNaN(cells) ? "unavailable" : number(cells) + " within cap";
            }
            return pattern(sp) + " count " + (count >= cap ? "at least " : "") + count
                    + " (cap " + cap + ", histogram " + histogram + ")";
        });
    }

    static String pattern(final StatementPattern sp) {
        return term(sp.getSubjectVar()) + " " + term(sp.getPredicateVar()) + " " + term(sp.getObjectVar())
                + (sp.getContextVar() == null ? "" : " graph " + term(sp.getContextVar()));
    }

    private static String term(final Var var) {
        if (var == null) {
            return "*";
        }
        final String text = !var.hasValue() ? "?" + var.getName()
                : var.getValue() instanceof IRI iri ? "<" + iri + ">" : var.getValue().toString();
        return (text.length() <= 100 ? text : text.substring(0, 99) + "…").replace('\n', ' ').replace('\r', ' ');
    }

    static String number(final double estimate) {
        if (estimate == Double.MAX_VALUE) {
            return "unknown";
        }
        return estimate == (long) estimate ? Long.toString((long) estimate) : Double.toString(estimate);
    }

    static void merge(final List<TupleExpr> args, final Map<StatementPattern, Double> lengths,
            final double shortest, final double ratio, final double limit, final boolean entity, final int eligible) {
        StoreTrace.planningNote("merge", () -> {
            final StringJoiner candidates = new StringJoiner(", ");
            for (final TupleExpr arg : args) {
                if (candidates.length() > 900) {
                    candidates.add("…");
                    break;
                }
                if (arg instanceof StatementPattern sp && lengths.containsKey(sp)) {
                    final double length = lengths.get(sp);
                    candidates.add(pattern(sp) + " = " + number(length) + (length > limit ? " above limit" : " eligible"));
                }
            }
            final String rule = entity ? "entity intersection ignores ratio"
                    : "shortest " + number(shortest) + ", ratio " + number(ratio) + ", limit " + number(limit);
            return (eligible < 2 ? "Skipped, fewer than two eligible lists" : "Merge " + eligible + " lists")
                    + " (" + rule + ", " + (args.size() - lengths.size()) + " other operands). " + candidates;
        });
    }
}
