/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.pinecone;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.enterprise.event.Observes;

import org.awaitility.Awaitility;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.runtime.events.DebeziumCompletionEvent;
import io.debezium.server.TestConfigSource;
import io.debezium.util.Testing;
import io.pinecone.clients.Index;
import io.pinecone.clients.Pinecone;
import io.pinecone.proto.FetchResponse;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;

/**
 * Integration test that verifies basic reading from PostgreSQL database and writing to a Pinecone vector database.
 * <p>
 * The test is disabled because the current Pinecone Java client is not compatible with the pinecone-local
 * emulator. The client control plane requires the field {@code vector_type}, but the emulator does not return
 * it, so both index creation and index connection fail. See pinecone-java-client issue #193. The sink runtime
 * uses only the data plane and is not affected. Enable the test when the client and the emulator are compatible.
 *
 * @author Jiri Pechanec
 */
@Disabled("pinecone-java-client #193: the client requires vector_type, but pinecone-local does not return it")
@QuarkusTest
@QuarkusTestResource(VectorPostgresTestResourceLifecycleManager.class)
@QuarkusTestResource(PineconeTestResourceLifecycleManager.class)
public class PineconeIT {

    private static final int MESSAGE_COUNT = 2;
    public static final String INDEX_NAME = "testc-inventory-tvector";

    @ConfigProperty(name = "debezium.source.database.hostname")
    String dbHostname;

    @ConfigProperty(name = "debezium.source.database.port")
    String dbPort;

    @ConfigProperty(name = "debezium.source.database.user")
    String dbUser;

    @ConfigProperty(name = "debezium.source.database.password")
    String dbPassword;

    @ConfigProperty(name = "debezium.source.database.dbname")
    String dbName;

    @ConfigProperty(name = "debezium.sink.pinecone.api.key")
    String pineconeApiKey;

    @ConfigProperty(name = "debezium.sink.pinecone.host")
    String pineconeHost;

    private Index index;

    {
        Testing.Files.delete(TestConfigSource.OFFSET_STORE_PATH);
        Testing.Files.createTestingFile(PineconeTestConfigSource.OFFSET_STORE_PATH);
    }

    @BeforeEach
    void setupDependencies() throws Exception {
        Testing.Print.enable();

        final var client = new Pinecone.Builder(pineconeApiKey)
                .withHost(pineconeHost)
                .withTlsEnabled(false)
                .build();
        index = client.getIndexConnection(INDEX_NAME);
    }

    @AfterEach
    void cleanDependencies() throws Exception {
        Testing.Print.enable();

        if (index != null) {
            index.close();
        }
    }

    void connectorCompleted(@Observes DebeziumCompletionEvent event) throws Exception {
        if (!event.isSuccess()) {
            throw new RuntimeException(event.getError());
        }
    }

    @Test
    public void testPinecone() throws Exception {
        final var fetchResults = new AtomicReference<FetchResponse>();
        Awaitility.await().atMost(Duration.ofSeconds(PineconeTestConfigSource.waitForSeconds())).until(() -> {
            final var response = index.fetch(List.of("1", "2"), "");
            fetchResults.set(response);
            return response.getVectorsCount() == MESSAGE_COUNT;
        });

        final var dataRead1 = fetchResults.get().getVectorsMap().get("1");
        final var dataRead2 = fetchResults.get().getVectorsMap().get("2");

        assertThat(dataRead1.getMetadata().getFieldsMap().get("value").getStringValue()).isEqualTo("one");
        assertThat(dataRead1.getValuesList()).isEqualTo(List.of(1.1f, 1.2f, 1.3f));
        assertThat(dataRead1.getMetadata().getFieldsMap().get("f_json").getStringValue()).isEqualTo("{}");

        assertThat(dataRead2.getMetadata().getFieldsMap().get("value").getStringValue()).isEqualTo("two");
        assertThat(dataRead2.getValuesList()).isEqualTo(List.of(2.1f, 2.2f, 2.3f));
        assertThat(dataRead2.getMetadata().getFieldsMap().get("f_json").getStringValue()).isEqualTo("{}");

        final JdbcConfiguration config = JdbcConfiguration.create()
                .with("hostname", dbHostname)
                .with("port", dbPort)
                .with("user", dbUser)
                .with("password", dbPassword)
                .with("dbname", dbName)
                .build();
        try (PostgresConnection connection = new PostgresConnection(config, "Debezium Pinecone Test")) {
            connection.execute("UPDATE inventory.tvector SET value = 'two-up' WHERE pk = 2");
        }

        Awaitility.await().atMost(Duration.ofSeconds(PineconeTestConfigSource.waitForSeconds())).until(() -> {
            final var response = index.fetch(List.of("2"), "");
            fetchResults.set(response);
            return response.getVectorsCount() == 1
                    && "two-up".equals(response.getVectorsMap().get("2").getMetadata().getFieldsMap().get("value").getStringValue());
        });

        final var dataUpdate2 = fetchResults.get().getVectorsMap().get("2");
        assertThat(dataUpdate2.getMetadata().getFieldsMap().get("value").getStringValue()).isEqualTo("two-up");
        assertThat(dataUpdate2.getValuesList()).isEqualTo(List.of(2.1f, 2.2f, 2.3f));
        assertThat(dataUpdate2.getMetadata().getFieldsMap().get("f_json").getStringValue()).isEqualTo("{}");

        try (PostgresConnection connection = new PostgresConnection(config, "Debezium Pinecone Test")) {
            connection.execute("DELETE FROM inventory.tvector WHERE pk = 2");
        }
        Awaitility.await().atMost(Duration.ofSeconds(PineconeTestConfigSource.waitForSeconds())).until(() -> {
            final var response = index.fetch(List.of("2"), "");
            fetchResults.set(response);
            return response.getVectorsCount() == 0;
        });

        assertThat(fetchResults.get().getVectorsCount()).isEqualTo(0);
    }
}
