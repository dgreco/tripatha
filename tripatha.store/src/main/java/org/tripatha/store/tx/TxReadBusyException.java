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
package org.tripatha.store.tx;

/**
 * Thrown when a consistent read ({@code tx.consistentreads=true}) could not observe a stable
 * snapshot within {@code tx.consistentreadwaitms} because an overlapping commit remained active.
 * Mapped to HTTP {@code 503 Service Unavailable} with a {@code Retry-After} header.
 */
public class TxReadBusyException extends TxConflictException {
    private static final long serialVersionUID = 1L;

    private final int retryAfterSeconds;

    public TxReadBusyException(final String message) {
        this(message, 1);
    }

    public TxReadBusyException(final String message, final int retryAfterSeconds) {
        super(message);
        this.retryAfterSeconds = Math.max(1, retryAfterSeconds);
    }

    /** Suggested HTTP {@code Retry-After} delay in seconds. */
    public int retryAfterSeconds() {
        return retryAfterSeconds;
    }
}
