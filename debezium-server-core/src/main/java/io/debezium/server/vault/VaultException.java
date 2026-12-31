/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import io.debezium.DebeziumException;

/**
 * Thrown when a secret cannot be resolved.
 * <p>
 * Resolution errors are fatal (nothing catches them) so that connectors do not start with missing or unresolved
 * credentials and fail later with misleading authentication errors.
 * </p>
 */
public class VaultException extends DebeziumException {

    private static final long serialVersionUID = 1L;

    public VaultException(String message) {
        super(message);
    }

    public VaultException(String message, Throwable cause) {
        super(message, cause);
    }
}
