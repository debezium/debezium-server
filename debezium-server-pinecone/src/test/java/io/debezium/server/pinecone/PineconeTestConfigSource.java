/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.pinecone;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.connect.runtime.standalone.StandaloneConfig;

import io.debezium.server.TestConfigSource;

public class PineconeTestConfigSource extends TestConfigSource {

    public PineconeTestConfigSource() {
        Map<String, String> pineconeTest = new HashMap<>();

        pineconeTest.put("debezium.sink.type", "pinecone");
        pineconeTest.put("debezium.source.connector.class", "io.debezium.connector.postgresql.PostgresConnector");
        pineconeTest.put("debezium.source." + StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG,
                OFFSET_STORE_PATH.toAbsolutePath().toString());
        pineconeTest.put("debezium.source.offset.flush.interval.ms", "0");
        pineconeTest.put("debezium.source.topic.prefix", "testc");
        pineconeTest.put("debezium.source.schema.include.list", "inventory");
        pineconeTest.put("debezium.source.table.include.list", "inventory.tvector");

        config = pineconeTest;
    }

    @Override
    public int getOrdinal() {
        // Configuration property precedence is based on ordinal values and since we override the
        // properties in TestConfigSource, we should give this a higher priority.
        return super.getOrdinal() + 1;
    }
}
