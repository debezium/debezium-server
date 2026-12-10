/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import io.smallrye.config.EnvConfigSource;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;

/**
 * A Debezium Server pod is configured by environment variables whenever the operator or the
 * platform configures it. This test gives the vaults to the configuration as environment
 * variables only, named as a deployment names them ({@code DEBEZIUM_VAULT_<NAME>_<SETTING>}), with
 * the Kubernetes authentication a pod uses, and resolves references held by ordinary properties.
 * The other tests of this package set {@code debezium.vault.*} as properties.
 */
public class VaultEnvironmentConfigurationTest {

    private static final String SERVICE_ACCOUNT_TOKEN = "eyJ.projected.token";
    private static final String CLIENT_TOKEN = "s.client";

    @TempDir
    Path tokenDirectory;

    private HttpServer server;
    private String address;
    private Path tokenFile;
    private final AtomicReference<String> loginBody = new AtomicReference<>();

    @BeforeEach
    public void startServer() throws IOException {
        tokenFile = Files.writeString(tokenDirectory.resolve("token"), SERVICE_ACCOUNT_TOKEN);

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/auth/kubernetes/login", exchange -> {
            loginBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            respond(exchange, 200, "{\"auth\":{\"client_token\":\"" + CLIENT_TOKEN + "\",\"lease_duration\":3600,\"renewable\":true}}");
        });
        server.createContext("/v1/db/ecommerce/creds/pipeline", exchange -> respond(exchange, authorized(exchange) ? 200 : 403,
                "{\"data\":{\"username\":\"v-pipeline-abc\",\"password\":\"db-secret\"}}"));
        server.createContext("/v1/secret/data/kafka", exchange -> respond(exchange, authorized(exchange) ? 200 : 403,
                "{\"data\":{\"data\":{\"password\":\"kafka-secret\"},\"metadata\":{\"version\":1}}}"));
        server.start();
        address = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    public void stopServer() {
        server.stop(0);
    }

    @Test
    public void shouldConfigureAVaultFromEnvironmentVariablesOnly() {
        Map<String, String> environment = new HashMap<>();
        environment.put("DEBEZIUM_VAULT_NAMES", "ecommerce");
        environment.put("DEBEZIUM_VAULT_ECOMMERCE_ADDRESS", address);
        environment.put("DEBEZIUM_VAULT_ECOMMERCE_PATH", "db/ecommerce/creds/pipeline");
        environment.put("DEBEZIUM_VAULT_ECOMMERCE_AUTH_METHOD", "kubernetes");
        environment.put("DEBEZIUM_VAULT_ECOMMERCE_AUTH_ROLE", "pipeline");
        environment.put("DEBEZIUM_VAULT_ECOMMERCE_AUTH_TOKEN_PATH", tokenFile.toString());

        SmallRyeConfig config = config(environment, Map.of(
                "debezium.source.database.user", "${vault::ecommerce/username}",
                "debezium.source.database.password", "${vault::ecommerce/password}"));

        assertThat(config.getValue("debezium.source.database.user", String.class)).isEqualTo("v-pipeline-abc");
        assertThat(config.getValue("debezium.source.database.password", String.class)).isEqualTo("db-secret");
        assertThat(loginBody.get())
                .contains("\"role\":\"pipeline\"")
                .contains("\"jwt\":\"" + SERVICE_ACCOUNT_TOKEN + "\"");
    }

    /**
     * A dash cannot be part of a variable name: {@code prod-postgres} is written
     * {@code PROD_POSTGRES}, while the list of names and the references keep the dash.
     */
    @Test
    public void shouldConfigureAVaultWhoseNameHasADash() {
        Map<String, String> environment = new HashMap<>();
        environment.put("DEBEZIUM_VAULT_NAMES", "prod-postgres");
        environment.put("DEBEZIUM_VAULT_PROD_POSTGRES_ADDRESS", address);
        environment.put("DEBEZIUM_VAULT_PROD_POSTGRES_PATH", "db/ecommerce/creds/pipeline");
        environment.put("DEBEZIUM_VAULT_PROD_POSTGRES_AUTH_METHOD", "kubernetes");
        environment.put("DEBEZIUM_VAULT_PROD_POSTGRES_AUTH_ROLE", "pipeline");
        environment.put("DEBEZIUM_VAULT_PROD_POSTGRES_AUTH_TOKEN_PATH", tokenFile.toString());

        SmallRyeConfig config = config(environment, Map.of(
                "debezium.source.database.password", "${vault::prod-postgres/password}"));

        assertThat(config.getValue("debezium.source.database.password", String.class)).isEqualTo("db-secret");
    }

    @Test
    public void shouldConfigureSeveralVaultsFromEnvironmentVariables() {
        Map<String, String> environment = new HashMap<>();
        environment.put("DEBEZIUM_VAULT_NAMES", "ecommerce,kafka");
        for (String vault : new String[]{ "ECOMMERCE", "KAFKA" }) {
            environment.put("DEBEZIUM_VAULT_" + vault + "_ADDRESS", address);
            environment.put("DEBEZIUM_VAULT_" + vault + "_AUTH_METHOD", "kubernetes");
            environment.put("DEBEZIUM_VAULT_" + vault + "_AUTH_ROLE", "pipeline");
            environment.put("DEBEZIUM_VAULT_" + vault + "_AUTH_TOKEN_PATH", tokenFile.toString());
        }
        environment.put("DEBEZIUM_VAULT_ECOMMERCE_PATH", "db/ecommerce/creds/pipeline");
        environment.put("DEBEZIUM_VAULT_KAFKA_PATH", "secret/data/kafka");

        SmallRyeConfig config = config(environment, Map.of(
                "debezium.source.database.password", "${vault::ecommerce/password}",
                "debezium.sink.kafka.producer.sasl.jaas.config", "password=\"${vault::kafka/password}\";"));

        assertThat(config.getValue("debezium.source.database.password", String.class)).isEqualTo("db-secret");
        assertThat(config.getValue("debezium.sink.kafka.producer.sasl.jaas.config", String.class)).isEqualTo("password=\"kafka-secret\";");
    }

    private static SmallRyeConfig config(Map<String, String> environment, Map<String, String> properties) {
        return new SmallRyeConfigBuilder()
                .addDefaultInterceptors()
                .addDiscoveredSecretKeysHandlers()
                .withSources(new EnvConfigSource(environment, 300))
                .withSources(new PropertiesConfigSource(properties, "test", 250))
                .build();
    }

    private static boolean authorized(HttpExchange exchange) {
        return CLIENT_TOKEN.equals(exchange.getRequestHeaders().getFirst("X-Vault-Token"));
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
