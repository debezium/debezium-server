/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;

/**
 * Resolves {@code ${vault::...}} expressions through a real SmallRye configuration, with the
 * handler picked up from its {@code META-INF/services} registration, against a stub of the OpenBao
 * HTTP API. The other tests of this package call the classes directly; this one proves the wiring.
 */
public class VaultConfigResolutionTest {

    private static final String TOKEN = "s.test";
    private static final String DATABASE_PATH = "db/ecommerce/creds/pipeline";
    private static final String KAFKA_PATH = "secret/data/kafka";

    private HttpServer server;
    private String address;
    private final AtomicInteger databaseReads = new AtomicInteger();

    @BeforeEach
    public void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/" + DATABASE_PATH, exchange -> {
            databaseReads.incrementAndGet();
            respond(exchange, TOKEN.equals(exchange.getRequestHeaders().getFirst("X-Vault-Token")) ? 200 : 403,
                    "{\"data\":{\"username\":\"v-pipeline-abc\",\"password\":\"db-secret\"}}");
        });
        server.createContext("/v1/" + KAFKA_PATH, exchange -> respond(exchange, 200,
                "{\"data\":{\"data\":{\"password\":\"kafka-secret\"},\"metadata\":{\"version\":1}}}"));
        server.start();
        address = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    public void stopServer() {
        server.stop(0);
    }

    @Test
    public void shouldResolveAReferenceThroughTheRegisteredHandler() {
        SmallRyeConfig config = config(Map.of(
                "debezium.source.database.user", "${vault::ecommerce/username}",
                "debezium.source.database.password", "${vault::ecommerce/password}"));

        assertThat(config.getValue("debezium.source.database.user", String.class)).isEqualTo("v-pipeline-abc");
        assertThat(config.getValue("debezium.source.database.password", String.class)).isEqualTo("db-secret");
    }

    @Test
    public void shouldReadAVaultOnceForAllThePropertiesThatReferenceIt() {
        SmallRyeConfig config = config(Map.of(
                "debezium.source.database.user", "${vault::ecommerce/username}",
                "debezium.source.database.password", "${vault::ecommerce/password}"));

        config.getValue("debezium.source.database.user", String.class);
        config.getValue("debezium.source.database.password", String.class);
        config.getValue("debezium.source.database.password", String.class);

        assertThat(databaseReads).hasValue(1);
    }

    @Test
    public void shouldResolveAReferenceInsideALongerValue() {
        SmallRyeConfig config = config(Map.of(
                "debezium.sink.kafka.producer.sasl.jaas.config",
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"dbz\" password=\"${vault::kafka/password}\";"));

        assertThat(config.getValue("debezium.sink.kafka.producer.sasl.jaas.config", String.class))
                .isEqualTo("org.apache.kafka.common.security.plain.PlainLoginModule required username=\"dbz\" password=\"kafka-secret\";");
    }

    @Test
    public void shouldResolveAPropertyThatBelongsToNeitherSourceNorSink() {
        SmallRyeConfig config = config(Map.of(
                "debezium.source.schema.history.internal.jdbc.password", "${vault::ecommerce/password}",
                "debezium.transforms.route.api.key", "${vault::kafka/password}"));

        assertThat(config.getValue("debezium.source.schema.history.internal.jdbc.password", String.class)).isEqualTo("db-secret");
        assertThat(config.getValue("debezium.transforms.route.api.key", String.class)).isEqualTo("kafka-secret");
    }

    @Test
    public void shouldLeaveAConfigurationWithoutVaultsUntouched() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
                .addDefaultInterceptors()
                .addDiscoveredSecretKeysHandlers()
                .withSources(new PropertiesConfigSource(Map.of(
                        "debezium.source.database.user", "postgres",
                        "debezium.source.database.password", "plain"), "test", 300))
                .build();

        assertThat(config.getValue("debezium.source.database.user", String.class)).isEqualTo("postgres");
        assertThat(config.getValue("debezium.source.database.password", String.class)).isEqualTo("plain");
        assertThat(databaseReads).hasValue(0);
    }

    @Test
    public void shouldFailOnAReferenceToAVaultThatIsNotNamed() {
        SmallRyeConfig config = config(Map.of(
                "debezium.source.database.password", "${vault::payroll/password}"));

        assertThatThrownBy(() -> config.getValue("debezium.source.database.password", String.class))
                .hasStackTraceContaining("No vault named 'payroll'");
    }

    @Test
    public void shouldFailOnAKeyTheVaultDoesNotHold() {
        SmallRyeConfig config = config(Map.of(
                "debezium.source.database.password", "${vault::ecommerce/passwd}"));

        assertThatThrownBy(() -> config.getValue("debezium.source.database.password", String.class))
                .hasStackTraceContaining("has no key 'passwd'");
    }

    private SmallRyeConfig config(Map<String, String> pipelineProperties) {
        Map<String, String> properties = new HashMap<>(pipelineProperties);
        properties.put("debezium.vault.names", "ecommerce,kafka");
        properties.put("debezium.vault.ecommerce.address", address);
        properties.put("debezium.vault.ecommerce.path", DATABASE_PATH);
        properties.put("debezium.vault.ecommerce.auth-method", "token");
        properties.put("debezium.vault.ecommerce.auth-token", TOKEN);
        properties.put("debezium.vault.kafka.address", address);
        properties.put("debezium.vault.kafka.path", KAFKA_PATH);
        properties.put("debezium.vault.kafka.auth-method", "token");
        properties.put("debezium.vault.kafka.auth-token", TOKEN);

        return new SmallRyeConfigBuilder()
                .addDefaultInterceptors()
                .addDiscoveredSecretKeysHandlers()
                .withSources(new PropertiesConfigSource(properties, "test", 300))
                .build();
    }

    private static void respond(com.sun.net.httpserver.HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
