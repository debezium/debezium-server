/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import java.util.Map;

/**
 * Reads a set of secret values from an external store.
 * <p>
 * OpenBao and HashiCorp Vault are currently supported. Secret stores are implemented
 * independently of connectors: resolution applies to configuration properties, whether they
 * contain database passwords, connection strings, bearer tokens, or credentials for schema
 * history and offset storage. Supporting another store requires a new implementation of this
 * interface, not connector-specific secret-resolution code.
 * </p>
 */
public interface SecretStore {

    /**
     * Reads every value held at {@code path}.
     * <p>
     * Returning the whole set rather than a single key lets a caller resolve several properties
     * from one read — a dynamic database credential arrives as a username and a password together,
     * and fetching them separately would mint two unrelated credentials.
     * </p>
     *
     * @param path store-specific location, e.g. {@code database/creds/pipeline}
     * @return the values at that path, never {@code null}
     * @throws VaultException if the store cannot be reached or refuses the request
     */
    Map<String, String> read(String path);
}
