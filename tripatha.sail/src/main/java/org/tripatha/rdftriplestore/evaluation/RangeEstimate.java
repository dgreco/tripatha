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

/** Mutually exclusive sources for the cardinality of a value-range scan. */
sealed interface RangeEstimate {
    long cap();

    record Uncounted(long cap) implements RangeEstimate {
    }

    record Counted(long count, long cap) implements RangeEstimate {
    }

    record Histogram(double cells, long cap) implements RangeEstimate {
    }

    default double estimate(final double plain) {
        return switch (this) {
            case Uncounted ignored -> Math.max(1, plain * ValueRangePattern.SELECTIVITY);
            case Counted(long count, long cap) -> count < cap ? Math.max(1, count) : Math.max(cap, plain);
            case Histogram(double cells, _) -> Math.max(1, cells);
        };
    }

    default String description() {
        return switch (this) {
            case Uncounted ignored -> "";
            case Counted(long count, long cap) -> count < cap ? "; " + count + " cells" : "; at least " + cap + " cells";
            case Histogram(double cells, _) -> "; ~" + Math.round(cells) + " cells (histogram)";
        };
    }
}
