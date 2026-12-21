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
 * Thrown when an optimistic concurrency check or lock acquisition fails because another concurrent
 * transaction modified or holds a conflicting graph or subject.
 */
public class TxConflictException extends RyaDAOException {
    private static final long serialVersionUID = 1L;

    public TxConflictException(final String message) {
        super(message);
    }

    public TxConflictException(final String message, final Throwable cause) {
        super(message, cause);
    }
}
