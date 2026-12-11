/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.pinecone;

import org.apache.kafka.common.config.ConfigDef;

import io.debezium.config.Configuration;
import io.debezium.config.Field;

/**
 * Configuration fields for {@link PineconeChangeConsumer}.
 *
 * @author Jiri Pechanec
 */
public class PineconeChangeConsumerConfig {

    public static final Field API_KEY = Field.create("api.key")
            .withDisplayName("API Key")
            .withType(ConfigDef.Type.PASSWORD)
            .withWidth(ConfigDef.Width.MEDIUM)
            .withImportance(ConfigDef.Importance.HIGH)
            .withDescription("Pinecone API key for authentication.");

    public static final Field HOST = Field.create("host")
            .withDisplayName("Host")
            .withType(ConfigDef.Type.STRING)
            .withWidth(ConfigDef.Width.MEDIUM)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Pinecone host URL, used for a local emulator.");

    public static final Field NAMESPACE = Field.create("namespace")
            .withDisplayName("Namespace")
            .withType(ConfigDef.Type.STRING)
            .withDefault("")
            .withWidth(ConfigDef.Width.MEDIUM)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Pinecone namespace for the written records.");

    public static final Field VECTOR_FIELD_NAMES = Field.create("vector.field.names")
            .withDisplayName("Vector Field Names")
            .withType(ConfigDef.Type.STRING)
            .withWidth(ConfigDef.Width.MEDIUM)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Comma-separated list of vector field names.");

    // Instance fields
    private String apiKey;
    private String host;
    private String namespace;
    private String vectorFieldNames;

    public PineconeChangeConsumerConfig(Configuration config) {
        init(config);
    }

    protected void init(Configuration config) {
        apiKey = config.getString(API_KEY);
        host = config.getString(HOST);
        namespace = config.getString(NAMESPACE);
        vectorFieldNames = config.getString(VECTOR_FIELD_NAMES);
    }

    public String getApiKey() {
        return apiKey;
    }

    public String getHost() {
        return host;
    }

    public String getNamespace() {
        return namespace;
    }

    public String getVectorFieldNames() {
        return vectorFieldNames;
    }
}
