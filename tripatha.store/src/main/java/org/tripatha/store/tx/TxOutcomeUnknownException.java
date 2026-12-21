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

import org.tripatha.api.persist.RyaDAOException;

/**
 * Thrown when a transaction fails or loses its commit lease <em>after</em> its {@code COMMITTED}
 * record has already been durably written to {@code <prefix>txlog}.
 *
 * <p>Because the commit is already durable in the journal and either has been or will be applied by
 * crash recovery, this exception is deliberately <strong>not</strong> a {@link TxConflictException}
 * and must <strong>never</strong> be retried automatically (retrying a non-idempotent update such
 * as a counter increment would apply it twice).
 */
public class TxOutcomeUnknownException extends RyaDAOException {
    private static final long serialVersionUID = 1L;

    private final String txId;

    public TxOutcomeUnknownException(final String txId, final String message) {
        super(message);
        this.txId = txId;
    }

    /** Transaction identifier already recorded in {@code <prefix>txlog}. */
    public String txId() {
        return txId;
    }
}
