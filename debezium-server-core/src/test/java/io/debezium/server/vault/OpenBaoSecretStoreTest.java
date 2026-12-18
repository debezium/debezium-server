/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;

/**
 * Unit tests for {@link OpenBaoSecretStore} against a stub of the OpenBao HTTP API.
 */
public class OpenBaoSecretStoreTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String SERVICE_ACCOUNT_TOKEN = "sa-token";
    private static final String STORE_TOKEN = "tok";
    private static final String ROLE = "pipeline";
    private static final String AUTH_MOUNT = "kubernetes";
    private static final String VAULT_PATH = "db/creds/pipeline";
    private static final String LOGIN_PATH = "/v1/auth/kubernetes/login";
    private static final String READ_PATH = "/v1/" + VAULT_PATH;
    private static final String LOGIN_RESPONSE = "{\"auth\":{\"client_token\":\"" + STORE_TOKEN
            + "\",\"lease_duration\":3600,\"renewable\":true}}";

    @TempDir
    Path tempDir;

    private HttpServer server;
    private String address;
    private Path tokenFile;
    private final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();

    @BeforeEach
    public void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        address = "http://127.0.0.1:" + server.getAddress().getPort();
        tokenFile = tempDir.resolve("token");
        Files.writeString(tokenFile, SERVICE_ACCOUNT_TOKEN);
    }

    @AfterEach
    public void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    public void shouldLoginThenReadThePath() throws IOException {
        stubLoginAndRead("{\"data\":{\"username\":\"u\",\"password\":\"p\"}}");

        Map<String, String> values = newStore().read(VAULT_PATH);

        assertThat(values).containsExactly(entry("username", "u"), entry("password", "p"));

        RecordedRequest login = onlyRequestTo(LOGIN_PATH);
        assertThat(login.method()).isEqualTo("POST");
        JsonNode loginBody = MAPPER.readTree(login.body());
        assertThat(loginBody.path("role").asText()).isEqualTo(ROLE);
        assertThat(loginBody.path("jwt").asText()).isEqualTo(SERVICE_ACCOUNT_TOKEN);

        RecordedRequest read = onlyRequestTo(READ_PATH);
        assertThat(read.method()).isEqualTo("GET");
        assertThat(read.header("X-Vault-Token")).isEqualTo(STORE_TOKEN);
    }

    @Test
    public void shouldLoginOnlyOncePerStoreInstance() {
        stubLoginAndRead("{\"data\":{\"password\":\"p\"}}");

        OpenBaoSecretStore store = newStore();
        store.read(VAULT_PATH);
        store.read(VAULT_PATH);

        assertThat(requestsTo(LOGIN_PATH)).hasSize(1);
        assertThat(requestsTo(READ_PATH)).hasSize(2);
    }

    @Test
    public void shouldUseTheConfiguredAuthMount() {
        stubJson("/v1/auth/k8s-prod/login", LOGIN_RESPONSE);
        stubJson(READ_PATH, "{\"data\":{\"password\":\"p\"}}");

        OpenBaoSecretStore store = OpenBaoSecretStore.withKubernetesAuth(address, "k8s-prod", ROLE, tokenFile);

        assertThat(store.read(VAULT_PATH)).containsEntry("password", "p");
        assertThat(requestsTo("/v1/auth/k8s-prod/login")).hasSize(1);
    }

    @Test
    public void shouldTolerateTrailingSlashOnAddressAndLeadingSlashOnPath() {
        stubLoginAndRead("{\"data\":{\"password\":\"p\"}}");

        OpenBaoSecretStore store = OpenBaoSecretStore.withKubernetesAuth(address + "/", AUTH_MOUNT, ROLE, tokenFile);

        assertThat(store.read("/" + VAULT_PATH)).containsEntry("password", "p");
        onlyRequestTo(READ_PATH);
    }

    @Test
    public void shouldUnwrapKvV2Payload() {
        stubLoginAndRead("{\"data\":{\"data\":{\"password\":\"p\"},\"metadata\":{\"version\":3}}}");

        assertThat(newStore().read(VAULT_PATH)).containsExactly(entry("password", "p"));
    }

    @Test
    public void shouldKeepOnlyScalarValuesFromAFlatPayload() {
        stubLoginAndRead("{\"data\":{\"a\":\"1\",\"nested\":{\"x\":\"y\"},\"list\":[1]}}");

        assertThat(newStore().read(VAULT_PATH)).containsExactly(entry("a", "1"));
    }

    @Test
    public void shouldRenderNumbersAndBooleansAsStrings() {
        stubLoginAndRead("{\"data\":{\"port\":5432,\"ssl\":true}}");

        assertThat(newStore().read(VAULT_PATH)).containsExactly(entry("port", "5432"), entry("ssl", "true"));
    }

    @Test
    public void shouldSkipNullValues() {
        stubLoginAndRead("{\"data\":{\"a\":null,\"b\":\"x\"}}");

        assertThat(newStore().read(VAULT_PATH)).containsExactly(entry("b", "x"));
    }

    @Test
    public void shouldFailWhenThereIsNoDataObject() {
        stubLoginAndRead("{}");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining(VAULT_PATH);
    }

    @Test
    public void shouldFailWhenDataIsNotAnObject() {
        stubLoginAndRead("{\"data\":\"text\"}");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining(VAULT_PATH);
    }

    @Test
    public void shouldFailWhenDataIsEmpty() {
        stubLoginAndRead("{\"data\":{}}");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("Read no values");
    }

    @Test
    public void shouldFailWhenDataHasOnlyNonScalarValues() {
        stubLoginAndRead("{\"data\":{\"nested\":{\"x\":\"y\"},\"list\":[1]}}");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("Read no values");
    }

    @Test
    public void shouldFailWithTheStatusAndWithoutTheAnswerOfTheStoreOnHttpError() {
        stubJson(LOGIN_PATH, LOGIN_RESPONSE);
        stub(READ_PATH, 403, "{\"errors\":[\"rejected token s3cret-in-the-answer\"]}");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("403")
                .hasMessageContaining(READ_PATH)
                .satisfies(OpenBaoSecretStoreTest::assertNothingOfTheAnswer);
    }

    /**
     * The answer to a refused login can repeat what was sent, and what was sent is the token.
     */
    @Test
    public void shouldNotRepeatTheAnswerOfARefusedLogin() {
        stub(LOGIN_PATH, 403, "{\"errors\":[\"rejected token s3cret-in-the-answer\"]}");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("403")
                .satisfies(OpenBaoSecretStoreTest::assertNothingOfTheAnswer);
    }

    @Test
    public void shouldNotQuoteAnAnswerThatIsNotJson() {
        stubJson(LOGIN_PATH, LOGIN_RESPONSE);
        stub(READ_PATH, 200, "s3cret-in-the-answer is not json");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("not valid JSON")
                .satisfies(OpenBaoSecretStoreTest::assertNothingOfTheAnswer);
    }

    @Test
    public void shouldRefuseAnAnswerThatIsTooLarge() {
        stubJson(LOGIN_PATH, LOGIN_RESPONSE);
        stubJson(READ_PATH, "{\"data\":{\"password\":\"" + "x".repeat(OpenBaoSecretStore.MAX_RESPONSE_BYTES) + "\"}}");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("larger than")
                .satisfies(e -> assertThat(e.getMessage().length()).isLessThan(500));
    }

    @Test
    public void shouldNotReadAnErrorAnswerThatIsTooLarge() {
        stubJson(LOGIN_PATH, LOGIN_RESPONSE);
        stub(READ_PATH, 500, "s3cret-in-the-answer".repeat(OpenBaoSecretStore.MAX_RESPONSE_BYTES / 10));

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("500")
                .satisfies(OpenBaoSecretStoreTest::assertNothingOfTheAnswer);
    }

    /**
     * A store that sends its headers and then stops: the time limit covers the whole answer.
     */
    @Test
    public void shouldNotWaitForeverForAnAnswerThatStopsAfterItsHeaders() {
        stubJson(LOGIN_PATH, LOGIN_RESPONSE);
        CountDownLatch release = stubStalled(READ_PATH, 200, "{\"data\":{\"password\":\"");
        OpenBaoSecretStore store = newStore().withRequestTimeout(Duration.ofMillis(500));

        try {
            assertTimeoutPreemptively(Duration.ofSeconds(10), () -> assertThatThrownBy(() -> store.read(VAULT_PATH))
                    .isInstanceOf(VaultException.class)
                    .hasMessageContaining(READ_PATH)
                    .hasMessageContaining("no complete answer"));
        }
        finally {
            release.countDown();
        }
    }

    @Test
    public void shouldNotWaitForeverForAnErrorAnswerThatStopsAfterItsHeaders() {
        stubJson(LOGIN_PATH, LOGIN_RESPONSE);
        CountDownLatch release = stubStalled(READ_PATH, 500, "s3cret-in-the-answer");
        OpenBaoSecretStore store = newStore().withRequestTimeout(Duration.ofMillis(500));

        try {
            assertTimeoutPreemptively(Duration.ofSeconds(10), () -> assertThatThrownBy(() -> store.read(VAULT_PATH))
                    .isInstanceOf(VaultException.class)
                    .hasMessageContaining("no complete answer")
                    .satisfies(OpenBaoSecretStoreTest::assertNothingOfTheAnswer));
        }
        finally {
            release.countDown();
        }
    }

    @Test
    public void shouldFailWhenLoginReturnsNoClientToken() {
        stubJson(LOGIN_PATH, "{\"auth\":{}}");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining(ROLE)
                .hasMessageContaining("client_token");
    }

    @Test
    public void shouldFailWhenTheTokenFileIsMissing() {
        Path missing = tempDir.resolve("missing-token");
        OpenBaoSecretStore store = OpenBaoSecretStore.withKubernetesAuth(address, AUTH_MOUNT, ROLE, missing);

        assertThatThrownBy(() -> store.read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining(missing.toString())
                .hasCauseInstanceOf(IOException.class);
    }

    @Test
    public void shouldFailWhenTheTokenFileIsEmpty() throws IOException {
        Files.writeString(tokenFile, "  \n");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("empty");
    }

    @Test
    public void shouldFailWhenTheStoreIsUnreachable() {
        int port = server.getAddress().getPort();
        server.stop(0);
        server = null;
        OpenBaoSecretStore store = OpenBaoSecretStore.withKubernetesAuth("http://127.0.0.1:" + port, AUTH_MOUNT, ROLE, tokenFile);

        assertThatThrownBy(() -> store.read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasCauseInstanceOf(IOException.class);
    }

    @Test
    public void shouldSendTheTokenFromAFileWithoutLoggingIn() throws IOException {
        Path openBaoToken = tempDir.resolve("openbao-token");
        Files.writeString(openBaoToken, "s.from-file\n");
        stubJson(READ_PATH, "{\"data\":{\"username\":\"u\",\"password\":\"p\"}}");

        Map<String, String> values = OpenBaoSecretStore.withTokenAuth(address, openBaoToken).read(VAULT_PATH);

        assertThat(values).containsExactly(entry("username", "u"), entry("password", "p"));
        assertThat(onlyRequestTo(READ_PATH).header("X-Vault-Token")).isEqualTo("s.from-file");
        assertThat(requests).hasSize(1);
    }

    @Test
    public void shouldSendTheTokenGivenInTheConfigurationWithoutLoggingIn() {
        stubJson(READ_PATH, "{\"data\":{\"password\":\"p\"}}");

        OpenBaoSecretStore.withTokenAuth(address, " s.from-configuration ").read(VAULT_PATH);

        assertThat(onlyRequestTo(READ_PATH).header("X-Vault-Token")).isEqualTo("s.from-configuration");
        assertThat(requests).hasSize(1);
    }

    @Test
    public void shouldReadTheTokenFileOnlyOncePerStoreInstance() throws IOException {
        Path openBaoToken = tempDir.resolve("openbao-token");
        Files.writeString(openBaoToken, "s.first");
        stubJson(READ_PATH, "{\"data\":{\"password\":\"p\"}}");

        OpenBaoSecretStore store = OpenBaoSecretStore.withTokenAuth(address, openBaoToken);
        store.read(VAULT_PATH);
        Files.writeString(openBaoToken, "s.second");
        store.read(VAULT_PATH);

        assertThat(requestsTo(READ_PATH)).extracting(request -> request.header("X-Vault-Token"))
                .containsExactly("s.first", "s.first");
    }

    @Test
    public void shouldFailWhenTheOpenBaoTokenFileIsMissing() {
        Path missing = tempDir.resolve("missing-openbao-token");
        OpenBaoSecretStore store = OpenBaoSecretStore.withTokenAuth(address, missing);

        assertThatThrownBy(() -> store.read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining(missing.toString())
                .hasCauseInstanceOf(IOException.class);
        assertThat(requests).isEmpty();
    }

    @Test
    public void shouldFailWhenTheOpenBaoTokenFileIsEmpty() throws IOException {
        Path openBaoToken = tempDir.resolve("openbao-token");
        Files.writeString(openBaoToken, "\n");

        assertThatThrownBy(() -> OpenBaoSecretStore.withTokenAuth(address, openBaoToken).read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("empty");
        assertThat(requests).isEmpty();
    }

    @Test
    public void shouldReportARefusedTokenWithoutTheAnswerOfTheStore() {
        stub(READ_PATH, 403, "{\"errors\":[\"rejected token s3cret-in-the-answer\"]}");

        assertThatThrownBy(() -> OpenBaoSecretStore.withTokenAuth(address, "s.revoked").read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("403")
                .satisfies(OpenBaoSecretStoreTest::assertNothingOfTheAnswer);
    }

    /**
     * The HTTP client refuses a header value with a line break and quotes the value in its
     * refusal. Such a token never gets that far, and is not shown.
     */
    @Test
    public void shouldNotShowATokenGivenInTheConfigurationThatCannotBeSent() {
        stubJson(READ_PATH, "{\"data\":{\"password\":\"x\"}}");

        assertThatThrownBy(() -> OpenBaoSecretStore.withTokenAuth(address, "s3cret\nin-token").read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining(address)
                .hasMessageContaining("line break")
                .satisfies(OpenBaoSecretStoreTest::assertNothingOfTheToken);
        assertThat(requestsTo(READ_PATH)).isEmpty();
    }

    @Test
    public void shouldNotShowATokenFromAFileThatCannotBeSent() throws IOException {
        Path openBaoToken = tempDir.resolve("openbao-token");
        Files.writeString(openBaoToken, "s3cret\r\nin-token\n");

        assertThatThrownBy(() -> OpenBaoSecretStore.withTokenAuth(address, openBaoToken).read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .satisfies(OpenBaoSecretStoreTest::assertNothingOfTheToken);
    }

    /**
     * The answer to a login is not trusted more than any other answer of the store.
     */
    @Test
    public void shouldNotShowATokenFromALoginThatCannotBeSent() {
        stubJson(LOGIN_PATH, "{\"auth\":{\"client_token\":\"s3cret\\nin-token\",\"lease_duration\":3600}}");
        stubJson(READ_PATH, "{\"data\":{\"password\":\"x\"}}");

        assertThatThrownBy(() -> newStore().read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .satisfies(OpenBaoSecretStoreTest::assertNothingOfTheToken);
        assertThat(requestsTo(READ_PATH)).isEmpty();
    }

    @Test
    public void shouldRefuseATokenWithASpaceOrACharacterOutsideAscii() {
        for (String token : List.of("s3cret in-token", "s3cret\tin-token", "s3cret\u00e9in-token", "s3cret\u0000in-token")) {
            assertThatThrownBy(() -> OpenBaoSecretStore.withTokenAuth(address, token).read(VAULT_PATH))
                    .isInstanceOf(VaultException.class)
                    .satisfies(OpenBaoSecretStoreTest::assertNothingOfTheToken);
        }
    }

    @Test
    public void shouldReportAnAddressWithoutSchemeAsAStoreReadFailure() {
        OpenBaoSecretStore store = OpenBaoSecretStore.withTokenAuth("not-a-url", "token");

        assertThatThrownBy(() -> store.read(VAULT_PATH))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("debezium.vault.<name>.address")
                .hasMessageContaining("http:// or https://")
                .hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(requests).isEmpty();
    }

    @Test
    public void shouldReportAPathWithASpaceAsAStoreReadFailure() {
        OpenBaoSecretStore store = OpenBaoSecretStore.withTokenAuth(address, "token");

        assertThatThrownBy(() -> store.read("db/creds with space"))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("cannot hold a space")
                .hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(requests).isEmpty();
    }

    private static void assertNothingOfTheToken(Throwable thrown) {
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            assertThat(t.toString()).doesNotContain("s3cret").doesNotContain("in-token");
        }
    }

    private OpenBaoSecretStore newStore() {
        return OpenBaoSecretStore.withKubernetesAuth(address, AUTH_MOUNT, ROLE, tokenFile);
    }

    /**
     * Neither the exception nor any of its causes repeats what the store answered.
     */
    private static void assertNothingOfTheAnswer(Throwable thrown) {
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            assertThat(String.valueOf(t.getMessage())).doesNotContain("s3cret-in-the-answer").doesNotContain("rejected token");
            assertThat(t.toString()).doesNotContain("s3cret-in-the-answer");
        }
    }

    private void stubLoginAndRead(String readResponse) {
        stubJson(LOGIN_PATH, LOGIN_RESPONSE);
        stubJson(READ_PATH, readResponse);
    }

    private void stubJson(String path, String body) {
        stub(path, 200, body);
    }

    private void stub(String path, int status, String body) {
        server.createContext(path, exchange -> {
            requests.add(new RecordedRequest(
                    exchange.getRequestMethod(),
                    exchange.getRequestURI().getPath(),
                    new LinkedHashMap<>(exchange.getRequestHeaders()),
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            byte[] responseBody = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, responseBody.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(responseBody);
            }
        });
    }

    /**
     * Answers with the status, the headers and the start of a body, then sends nothing more
     * until the returned latch is released.
     */
    private CountDownLatch stubStalled(String path, int status, String startOfBody) {
        CountDownLatch release = new CountDownLatch(1);
        server.createContext(path, exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            // A length of 0 means a body of unknown length, sent in chunks.
            exchange.sendResponseHeaders(status, 0);
            OutputStream out = exchange.getResponseBody();
            out.write(startOfBody.getBytes(StandardCharsets.UTF_8));
            out.flush();
            try {
                release.await();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.close();
        });
        return release;
    }

    private List<RecordedRequest> requestsTo(String path) {
        return requests.stream().filter(request -> request.path().equals(path)).toList();
    }

    private RecordedRequest onlyRequestTo(String path) {
        List<RecordedRequest> matches = requestsTo(path);
        assertThat(matches).hasSize(1);
        return matches.get(0);
    }

    private record RecordedRequest(String method, String path, Map<String, List<String>> headers, String body) {

        String header(String name) {
            return headers.entrySet().stream()
                    .filter(header -> header.getKey().equalsIgnoreCase(name))
                    .flatMap(header -> header.getValue().stream())
                    .findFirst()
                    .orElse(null);
        }
    }
}
