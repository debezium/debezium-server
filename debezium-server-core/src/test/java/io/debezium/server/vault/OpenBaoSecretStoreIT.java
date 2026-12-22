/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.debezium.server.Images;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;

/**
 * Runs {@link OpenBaoSecretStore} with token authentication against a real OpenBao in development
 * mode. Kubernetes authentication needs a cluster to review the ServiceAccount token, so it is
 * covered by {@link OpenBaoSecretStoreTest} against a stub.
 */
public class OpenBaoSecretStoreIT {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static final int PORT = 8200;
    private static final String ROOT_TOKEN = "root";
    private static final String POLICY = "pipeline";

    private static final GenericContainer<?> OPENBAO = new GenericContainer<>(DockerImageName.parse(Images.OPENBAO_IMAGE))
            .withEnv("BAO_DEV_ROOT_TOKEN_ID", ROOT_TOKEN)
            .withEnv("BAO_DEV_LISTEN_ADDRESS", "0.0.0.0:" + PORT)
            .withExposedPorts(PORT)
            .waitingFor(Wait.forHttp("/v1/sys/health").forPort(PORT).forStatusCode(200));

    private static String address;
    private static String pipelineToken;

    @TempDir
    Path tempDir;

    @BeforeAll
    public static void startOpenBao() throws Exception {
        OPENBAO.start();
        address = "http://" + OPENBAO.getHost() + ":" + OPENBAO.getMappedPort(PORT);

        // Development mode mounts a KV version 2 engine at secret/.
        post("/v1/secret/data/kafka", "{\"data\":{\"username\":\"dbz\",\"password\":\"kafka-secret\"}}");
        post("/v1/secret/data/payroll", "{\"data\":{\"password\":\"not-for-the-pipeline\"}}");

        post("/v1/sys/mounts/kv1", "{\"type\":\"kv\",\"options\":{\"version\":\"1\"}}");
        post("/v1/kv1/http-sink", "{\"authorization\":\"Bearer abc\"}");

        ObjectNode policy = MAPPER.createObjectNode().put("policy",
                "path \"secret/data/kafka\" { capabilities = [\"read\"] }\n"
                        + "path \"kv1/http-sink\" { capabilities = [\"read\"] }\n");
        post("/v1/sys/policies/acl/" + POLICY, policy.toString());

        pipelineToken = createToken();
    }

    @AfterAll
    public static void stopOpenBao() {
        OPENBAO.stop();
    }

    @Test
    public void shouldReadAKvVersion2Secret() {
        Map<String, String> values = OpenBaoSecretStore.withTokenAuth(address, pipelineToken).read("secret/data/kafka");

        assertThat(values).containsOnly(entry("username", "dbz"), entry("password", "kafka-secret"));
    }

    @Test
    public void shouldReadAKvVersion1Secret() {
        Map<String, String> values = OpenBaoSecretStore.withTokenAuth(address, pipelineToken).read("kv1/http-sink");

        assertThat(values).containsOnly(entry("authorization", "Bearer abc"));
    }

    @Test
    public void shouldReadWithATokenFromAFile() throws IOException {
        Path tokenFile = tempDir.resolve("openbao-token");
        Files.writeString(tokenFile, pipelineToken + "\n");

        Map<String, String> values = OpenBaoSecretStore.withTokenAuth(address, tokenFile).read("secret/data/kafka");

        assertThat(values).containsEntry("password", "kafka-secret");
    }

    @Test
    public void shouldBeRefusedOutsideItsPolicy() {
        OpenBaoSecretStore store = OpenBaoSecretStore.withTokenAuth(address, pipelineToken);

        assertThatThrownBy(() -> store.read("secret/data/payroll"))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("403")
                .hasMessageContaining("secret/data/payroll")
                // The words of the store ("permission denied") are not repeated: see
                // OpenBaoSecretStoreTest for why.
                .hasMessageNotContaining("permission denied");
    }

    @Test
    public void shouldBeRefusedOnceItsTokenIsRevoked() throws Exception {
        String token = createToken();
        OpenBaoSecretStore beforeRevocation = OpenBaoSecretStore.withTokenAuth(address, token);
        assertThat(beforeRevocation.read("secret/data/kafka")).containsKey("password");

        post("/v1/auth/token/revoke", MAPPER.createObjectNode().put("token", token).toString());

        assertThatThrownBy(() -> OpenBaoSecretStore.withTokenAuth(address, token).read("secret/data/kafka"))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("403");
    }

    @Test
    public void shouldFailOnAPathThatHoldsNothing() {
        assertThatThrownBy(() -> OpenBaoSecretStore.withTokenAuth(address, ROOT_TOKEN).read("secret/data/absent"))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("404");
    }

    @Test
    public void shouldResolveAReferenceThroughTheConfiguration() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
                .addDefaultInterceptors()
                .addDiscoveredSecretKeysHandlers()
                .withSources(new PropertiesConfigSource(Map.of(
                        "debezium.vault.names", "kafka",
                        "debezium.vault.kafka.address", address,
                        "debezium.vault.kafka.path", "secret/data/kafka",
                        "debezium.vault.kafka.auth-method", "token",
                        "debezium.vault.kafka.auth-token", pipelineToken,
                        "debezium.sink.kafka.producer.sasl.jaas.config", "username=\"${vault::kafka/username}\" password=\"${vault::kafka/password}\";"),
                        "test", 300))
                .build();

        assertThat(config.getValue("debezium.sink.kafka.producer.sasl.jaas.config", String.class))
                .isEqualTo("username=\"dbz\" password=\"kafka-secret\";");
    }

    private static String createToken() {
        JsonNode response = post("/v1/auth/token/create",
                MAPPER.createObjectNode().put("ttl", "10m").set("policies", MAPPER.createArrayNode().add(POLICY)).toString());
        return response.path("auth").path("client_token").asText();
    }

    private static JsonNode post(String path, String body) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(address + path))
                    .header("X-Vault-Token", ROOT_TOKEN)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2) {
                throw new IllegalStateException("Set-up call to " + path + " failed with HTTP " + response.statusCode() + ": " + response.body());
            }
            return response.body().isBlank() ? MAPPER.createObjectNode() : MAPPER.readTree(response.body());
        }
        catch (IOException e) {
            throw new IllegalStateException("Set-up call to " + path + " failed.", e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during the set-up call to " + path + ".", e);
        }
    }
}
