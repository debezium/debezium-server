/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import java.util.Map;

/**
 * A named secret store and the path used to read secrets from it.
 * <p>
 * Pipelines refer to vaults by name, so their configuration does not need store addresses or
 * paths. The vault definition controls where secrets are read from, including the path; a
 * pipeline reference can only select a secret within that path.
 * </p>
 */
public final class Vault {

    private final String name;
    private final String path;
    private final SecretStore store;

    public Vault(String name, String path, SecretStore store) {
        this.name = name;
        this.path = path;
        this.store = store;
    }

    public String name() {
        return name;
    }

    Map<String, String> read() {
        return store.read(path);
    }
}
