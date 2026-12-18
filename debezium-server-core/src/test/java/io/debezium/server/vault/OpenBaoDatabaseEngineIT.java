/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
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
 * Runs {@link OpenBaoSecretStore} against the database secrets engine of a real OpenBao, with a
 * real PostgreSQL behind it. The key-value engines are covered by {@link OpenBaoSecretStoreIT}.
 * <p>
 * A dynamic credential differs from a stored one in two ways that matter here: every read makes
 * a new database role, and the role ends with its lease or with the token that asked for it,
 * whichever comes first.
 * </p>
 */
public class OpenBaoDatabaseEngineIT {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static final int OPENBAO_PORT = 8200;
    private static final int POSTGRES_PORT = 5432;
    private static final String ROOT_TOKEN = "root";
    private static final String POLICY = "pipeline";
    private static final String POSTGRES_ALIAS = "postgres";
    private static final String ADMIN_USER = "postgres";
    private static final String ADMIN_PASSWORD = "postgres";

    /**
     * One mount per database, as an administrator would set it up, and one role for the pipelines.
     */
    private static final String MOUNT = "db/inventory";
    private static final String CREDENTIALS_PATH = MOUNT + "/creds/pipeline";

    private static final Network NETWORK = Network.newNetwork();

    private static final GenericContainer<?> POSTGRES = new GenericContainer<>(DockerImageName.parse(Images.POSTGRES_IMAGE))
            .withNetwork(NETWORK)
            .withNetworkAliases(POSTGRES_ALIAS)
            .withEnv("POSTGRES_PASSWORD", ADMIN_PASSWORD)
            .withExposedPorts(POSTGRES_PORT)
            // The image starts the server twice: once to initialise the data directory, once for good.
            .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*\\s", 2));

    private static final GenericContainer<?> OPENBAO = new GenericContainer<>(DockerImageName.parse(Images.OPENBAO_IMAGE))
            .withNetwork(NETWORK)
            .withEnv("BAO_DEV_ROOT_TOKEN_ID", ROOT_TOKEN)
            .withEnv("BAO_DEV_LISTEN_ADDRESS", "0.0.0.0:" + OPENBAO_PORT)
            .withExposedPorts(OPENBAO_PORT)
            .waitingFor(Wait.forHttp("/v1/sys/health").forPort(OPENBAO_PORT).forStatusCode(200));

    private static String address;
    private static String jdbcUrl;

    @BeforeAll
    public static void startTheDatabaseAndOpenBao() {
        // OpenBao checks the connection when the engine is configured, so the database comes first.
        POSTGRES.start();
        OPENBAO.start();
        address = "http://" + OPENBAO.getHost() + ":" + OPENBAO.getMappedPort(OPENBAO_PORT);
        jdbcUrl = "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(POSTGRES_PORT) + "/postgres";

        post("/v1/sys/mounts/" + MOUNT, "{\"type\":\"database\"}");

        ObjectNode connection = MAPPER.createObjectNode()
                .put("plugin_name", "postgresql-database-plugin")
                .put("allowed_roles", "pipeline")
                .put("connection_url", "postgresql://{{username}}:{{password}}@" + POSTGRES_ALIAS + ":" + POSTGRES_PORT + "/postgres?sslmode=disable")
                .put("username", ADMIN_USER)
                .put("password", ADMIN_PASSWORD);
        post("/v1/" + MOUNT + "/config/inventory", connection.toString());

        // What a pipeline needs to capture changes: a login that may open a replication slot.
        ObjectNode role = MAPPER.createObjectNode()
                .put("db_name", "inventory")
                .put("default_ttl", "1h")
                .put("max_ttl", "1h");
        role.putArray("creation_statements")
                .add("CREATE ROLE \"{{name}}\" WITH LOGIN REPLICATION PASSWORD '{{password}}' VALID UNTIL '{{expiration}}';");
        post("/v1/" + MOUNT + "/roles/pipeline", role.toString());

        ObjectNode policy = MAPPER.createObjectNode().put("policy",
                "path \"" + CREDENTIALS_PATH + "\" { capabilities = [\"read\"] }\n");
        post("/v1/sys/policies/acl/" + POLICY, policy.toString());
    }

    @AfterAll
    public static void stopTheDatabaseAndOpenBao() {
        OPENBAO.stop();
        POSTGRES.stop();
        NETWORK.close();
    }

    @Test
    public void shouldLogInToTheDatabaseWithADynamicCredential() throws SQLException {
        int rolesBefore = loginRoles();

        Map<String, String> credential = OpenBaoSecretStore.withTokenAuth(address, createToken()).read(CREDENTIALS_PATH);

        assertThat(credential).containsOnlyKeys("username", "password");
        assertThat(loginRoles()).isEqualTo(rolesBefore + 1);
        assertThat(currentUser(credential.get("username"), credential.get("password"))).isEqualTo(credential.get("username"));
    }

    /**
     * A source is configured with a user name and a password in two properties, and the
     * configuration reads a property more than once. All of them have to name the same role.
     */
    @Test
    public void shouldMakeOneRoleForAllTheReferencesOfAStart() throws SQLException {
        int rolesBefore = loginRoles();
        SmallRyeConfig config = configuration();

        String username = config.getValue("debezium.source.database.user", String.class);
        String password = config.getValue("debezium.source.database.password", String.class);

        assertThat(config.getValue("debezium.source.database.user", String.class)).isEqualTo(username);
        assertThat(config.getValue("debezium.source.database.password", String.class)).isEqualTo(password);
        assertThat(loginRoles()).isEqualTo(rolesBefore + 1);
        assertThat(currentUser(username, password)).isEqualTo(username);
    }

    @Test
    public void shouldMakeANewRoleForEachStart() throws SQLException {
        SmallRyeConfig firstStart = configuration();
        SmallRyeConfig secondStart = configuration();

        String firstUsername = firstStart.getValue("debezium.source.database.user", String.class);
        String secondUsername = secondStart.getValue("debezium.source.database.user", String.class);

        assertThat(secondUsername).isNotEqualTo(firstUsername);
        assertThat(currentUser(secondUsername, secondStart.getValue("debezium.source.database.password", String.class)))
                .isEqualTo(secondUsername);
    }

    /**
     * Nothing renews the token that the Server logged in with. When it ends, OpenBao revokes what
     * was read with it: the role is dropped, and the database refuses the next login. A session
     * that is already open is not closed by this, which is why a running pipeline notices only
     * when it has to connect again.
     */
    @Test
    public void shouldLoseTheCredentialWhenTheLoginTokenEnds() throws SQLException {
        String token = createToken();
        Map<String, String> credential = OpenBaoSecretStore.withTokenAuth(address, token).read(CREDENTIALS_PATH);
        String username = credential.get("username");
        String password = credential.get("password");

        try (Connection open = DriverManager.getConnection(jdbcUrl, username, password)) {
            post("/v1/auth/token/revoke", MAPPER.createObjectNode().put("token", token).toString());

            Awaitility.await()
                    .atMost(Duration.ofSeconds(30))
                    .pollInterval(Duration.ofMillis(250))
                    .untilAsserted(() -> assertThatThrownBy(() -> currentUser(username, password))
                            .isInstanceOf(SQLException.class));

            try (Statement statement = open.createStatement(); ResultSet result = statement.executeQuery("SELECT 1")) {
                assertThat(result.next()).isTrue();
            }
        }
    }

    /**
     * The configuration of one start of the Server: one vault for the database, and the two
     * properties of a source that refer to it.
     */
    private static SmallRyeConfig configuration() {
        return new SmallRyeConfigBuilder()
                .addDefaultInterceptors()
                .addDiscoveredSecretKeysHandlers()
                .withSources(new PropertiesConfigSource(Map.of(
                        "debezium.vault.names", "inventory",
                        "debezium.vault.inventory.address", address,
                        "debezium.vault.inventory.path", CREDENTIALS_PATH,
                        "debezium.vault.inventory.auth-method", "token",
                        "debezium.vault.inventory.auth-token", createToken(),
                        "debezium.source.database.user", "${vault::inventory/username}",
                        "debezium.source.database.password", "${vault::inventory/password}"),
                        "test", 300))
                .build();
    }

    private static String currentUser(String username, String password) throws SQLException {
        try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password);
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("SELECT current_user")) {
            result.next();
            return result.getString(1);
        }
    }

    /**
     * The roles that may log in, counted as the administrator. Each dynamic credential adds one.
     */
    private static int loginRoles() throws SQLException {
        try (Connection connection = DriverManager.getConnection(jdbcUrl, ADMIN_USER, ADMIN_PASSWORD);
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("SELECT count(*) FROM pg_roles WHERE rolcanlogin")) {
            result.next();
            return result.getInt(1);
        }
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
