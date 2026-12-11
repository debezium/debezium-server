/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * A {@link SecretStore} backed by OpenBao (or HashiCorp Vault, whose HTTP API this matches).
 * <p>
 * It authenticates in one of two ways, chosen per vault:
 * </p>
 * <ul>
 * <li><b>Kubernetes</b> ({@link #withKubernetesAuth}), the default on a cluster. Nothing injects the
 * store token. The pod presents an audience-scoped ServiceAccount token that the kubelet mounted,
 * OpenBao verifies it with the Kubernetes API's TokenReview endpoint, and the store token comes
 * back as the response to that call. The audience is what contains the blast radius: a token
 * stamped for the secret store cannot be replayed against the Kubernetes API server.</li>
 * <li><b>Token</b> ({@link #withTokenAuth(String, Path)} and {@link #withTokenAuth(String, String)}),
 * for a standalone server. An OpenBao token supplied out of band is sent as it is; there is no
 * login call. Its distribution and rotation are the administrator's job.</li>
 * </ul>
 */
public class OpenBaoSecretStore implements SecretStore {

    private static final Logger LOGGER = LoggerFactory.getLogger(OpenBaoSecretStore.class);

    private static final ObjectMapper MAPPER = new ObjectMapper();
    // For one call, from the request to the last byte of the answer.
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(15);
    // A login answer or a set of credentials is a few kilobytes. The limit is there for a store,
    // or something that stands in its place, that answers without end.
    static final int MAX_RESPONSE_BYTES = 1024 * 1024;
    private static final String TOKEN_HEADER = "X-Vault-Token";

    /**
     * Produces the token sent as {@code X-Vault-Token}. Called at most once per store.
     */
    @FunctionalInterface
    private interface Authentication {
        String obtainStoreToken(OpenBaoSecretStore store);
    }

    private final String address;
    private final Authentication authentication;
    private final Duration requestTimeout;
    private final HttpClient httpClient;

    private volatile String storeToken;

    private OpenBaoSecretStore(String address, Authentication authentication) {
        this(address, authentication, REQUEST_TIMEOUT);
    }

    private OpenBaoSecretStore(String address, Authentication authentication, Duration requestTimeout) {
        this.address = stripTrailingSlash(address);
        this.authentication = authentication;
        this.requestTimeout = requestTimeout;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(requestTimeout)
                .build();
    }

    /**
     * The same store with another time limit for a call. For tests, which cannot wait for the
     * real one.
     */
    OpenBaoSecretStore withRequestTimeout(Duration requestTimeout) {
        return new OpenBaoSecretStore(address, authentication, requestTimeout);
    }

    /**
     * A store that logs in through OpenBao's Kubernetes auth method.
     *
     * @param address the store's base URL
     * @param authMount the mount of the Kubernetes auth method, usually {@code kubernetes}
     * @param authRole the role to log in as
     * @param serviceAccountTokenPath the projected ServiceAccount token presented at login
     */
    public static OpenBaoSecretStore withKubernetesAuth(String address, String authMount, String authRole,
                                                        Path serviceAccountTokenPath) {
        return new OpenBaoSecretStore(address, store -> store.kubernetesLogin(authMount, authRole, serviceAccountTokenPath));
    }

    /**
     * A store that sends an OpenBao token read from a file.
     *
     * @param address the store's base URL
     * @param tokenPath the file that holds the OpenBao token
     */
    public static OpenBaoSecretStore withTokenAuth(String address, Path tokenPath) {
        return new OpenBaoSecretStore(address, store -> {
            String token = readTokenFile(tokenPath, "OpenBao token",
                    "With token authentication the file must hold an OpenBao token readable by the Debezium Server user.");
            LOGGER.info("Using the OpenBao token at {} for {}", tokenPath, store.address);
            return token;
        });
    }

    /**
     * A store that sends the given OpenBao token, for a token supplied through the configuration
     * itself, typically an environment variable.
     *
     * @param address the store's base URL
     * @param token the OpenBao token
     */
    public static OpenBaoSecretStore withTokenAuth(String address, String token) {
        return new OpenBaoSecretStore(address, store -> {
            LOGGER.info("Using the OpenBao token given in the configuration for {}", store.address);
            return token.trim();
        });
    }

    @Override
    public Map<String, String> read(String path) {
        JsonNode response = get("/v1/" + stripLeadingSlash(path), storeToken());
        JsonNode data = response.path("data");

        if (data.isMissingNode() || !data.isObject()) {
            throw new VaultException("No data at '" + path + "'. The path exists but returned nothing readable, "
                    + "which usually means it is a KV v2 mount and needs the 'data/' segment.");
        }

        // KV v2 is versioned, so it wraps the payload one level deeper: the values sit under
        // data.data with the version bookkeeping beside them under data.metadata. No other engine
        // produces that pair, so the shape is detected rather than configured.
        if (data.path("data").isObject() && data.has("metadata")) {
            data = data.get("data");
        }

        Map<String, String> values = new LinkedHashMap<>();
        data.fields().forEachRemaining(field -> {
            // A JSON null is a value node whose asText() is the string "null"; skip it with the
            // nested objects and arrays rather than hand a pipeline the literal password "null".
            if (field.getValue().isValueNode() && !field.getValue().isNull()) {
                values.put(field.getKey(), field.getValue().asText());
            }
        });

        if (values.isEmpty()) {
            throw new VaultException("Read no values from '" + path + "'. The path answered but contained "
                    + "nothing usable as a secret value.");
        }

        // Deliberately logs the keys and not the values. Knowing which keys came back is what makes
        // a mistyped reference diagnosable; the values are the thing this class exists to protect.
        LOGGER.info("Read {} value(s) from '{}': {}", values.size(), path, values.keySet());
        return values;
    }

    /**
     * Obtains the store token once per instance, whichever way the store authenticates.
     */
    private String storeToken() {
        String cached = storeToken;
        if (cached != null) {
            return cached;
        }

        synchronized (this) {
            if (storeToken == null) {
                storeToken = requireWellFormedToken(authentication.obtainStoreToken(this));
            }
            return storeToken;
        }
    }

    /**
     * Validates the token before using it in an HTTP header.
     * <p>
     * Rejects empty tokens and characters outside visible ASCII without exposing the token in the
     * error. This also prevents the HTTP client from including an invalid token in its own exceptions.
     * </p>
     */
    private String requireWellFormedToken(String token) {
        boolean sendable = !token.isEmpty() && token.chars().allMatch(c -> c > 0x20 && c < 0x7F);
        if (!sendable) {
            throw new VaultException("The token for " + address + " is empty or holds a character that a token cannot hold "
                    + "(a space, a line break or a character outside ASCII). It is not shown here: check where it comes from.");
        }
        return token;
    }

    /**
     * Exchanges the pod's ServiceAccount token for a store token.
     */
    private String kubernetesLogin(String authMount, String authRole, Path serviceAccountTokenPath) {
        String serviceAccountToken = readTokenFile(serviceAccountTokenPath, "ServiceAccount token",
                "The pod must mount a projected token whose audience matches the one the store's "
                        + "Kubernetes auth role is bound to.");

        ObjectNode body = MAPPER.createObjectNode()
                .put("role", authRole)
                .put("jwt", serviceAccountToken);

        JsonNode response = post("/v1/auth/" + authMount + "/login", body.toString());
        JsonNode auth = response.path("auth");
        String token = auth.path("client_token").asText(null);

        if (token == null || token.isBlank()) {
            throw new VaultException("Login to " + address + " as role '" + authRole + "' returned no client_token.");
        }

        LOGGER.info("Authenticated to {} as role '{}'; lease {}s, renewable={}",
                address, authRole, auth.path("lease_duration").asLong(), auth.path("renewable").asBoolean());

        return token;
    }

    private static String readTokenFile(Path path, String what, String hint) {
        try {
            String token = Files.readString(path, StandardCharsets.UTF_8).trim();
            if (token.isEmpty()) {
                throw new VaultException("The " + what + " at " + path + " is empty.");
            }
            return token;
        }
        catch (IOException e) {
            throw new VaultException("Cannot read the " + what + " at " + path + ". " + hint, e);
        }
    }

    private JsonNode post(String path, String body) {
        HttpRequest request = requestTo(path)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        return send(request, path);
    }

    private JsonNode get(String path, String token) {
        HttpRequest request = requestTo(path)
                .header(TOKEN_HEADER, token)
                .GET()
                .build();
        return send(request, path);
    }

    /**
     * A request to a path of the store. The address comes from the server settings and the path
     * from the reference, and either can be something no request can be made to: a path with a
     * space in it, an address without {@code http://}. The JDK refusal becomes the same kind of
     * store-read failure as any other.
     */
    private HttpRequest.Builder requestTo(String path) {
        try {
            return HttpRequest.newBuilder(URI.create(address + path)).timeout(requestTimeout);
        }
        catch (IllegalArgumentException e) {
            throw new VaultException("No request can be made to '" + address + path + "'. Check the address of the secret store "
                    + "(debezium.vault.<name>.address, which starts with http:// or https://) and the path, which cannot hold a space.", e);
        }
    }

    /**
     * Sends the request and waits for the whole answer, for no longer than the time limit. The
     * limit of the request itself ends when the headers arrive, so the wait is on the exchange:
     * a store that sends its headers and then nothing more does not hold Debezium Server up.
     */
    private JsonNode send(HttpRequest request, String path) {
        CompletableFuture<HttpResponse<byte[]>> exchange = httpClient.sendAsync(request, OpenBaoSecretStore::readBodyOnlyOnSuccess);
        try {
            HttpResponse<byte[]> response = exchange.get(requestTimeout.toMillis(), TimeUnit.MILLISECONDS);

            if (!isSuccess(response.statusCode())) {
                // The answer of the store is not repeated: whatever answers at this address
                // decides what it holds, and an exception ends up in a log. The reason of a
                // refusal is in the audit log of the store.
                throw new VaultException("Request to " + path + " failed with HTTP " + response.statusCode()
                        + hint(response.statusCode()));
            }
            if (response.body().length > MAX_RESPONSE_BYTES) {
                throw new VaultException("The answer to " + path + " is larger than " + MAX_RESPONSE_BYTES + " bytes and was not read.");
            }
            return parse(response.body(), path);
        }
        catch (TimeoutException e) {
            // Cancelling the exchange closes the connection.
            exchange.cancel(true);
            throw new VaultException("Request to " + address + path + " got no complete answer within "
                    + requestTimeout.toSeconds() + " seconds.");
        }
        catch (ExecutionException e) {
            throw new VaultException("Request to " + address + path + " failed.", e.getCause());
        }
        catch (InterruptedException e) {
            exchange.cancel(true);
            Thread.currentThread().interrupt();
            throw new VaultException("Interrupted while calling " + address + path + ".", e);
        }
    }

    /**
     * Decides what to do with the body of an answer. It is called when the status of the answer
     * is known and before its body is read.
     * <ul>
     * <li>Success (a 2xx status): the body is read, up to {@link #MAX_RESPONSE_BYTES}. It holds
     * the secret, or the token of a login.</li>
     * <li>Any other status: the body is thrown away without being read. An error must never
     * repeat what the store answered, so the body has no use.</li>
     * </ul>
     */
    private static HttpResponse.BodySubscriber<byte[]> readBodyOnlyOnSuccess(HttpResponse.ResponseInfo answer) {
        return isSuccess(answer.statusCode())
                ? new BoundedBody(MAX_RESPONSE_BYTES + 1)
                : HttpResponse.BodySubscribers.replacing(new byte[0]);
    }

    /**
     * Keeps the first bytes of a body and stops reading once it has as many as it may keep. The
     * limit is one byte above the largest answer accepted, which is how an answer that is too
     * large is told from one that just fits.
     */
    private static final class BoundedBody implements HttpResponse.BodySubscriber<byte[]> {

        private final int limit;
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private final CompletableFuture<byte[]> body = new CompletableFuture<>();
        private Flow.Subscription subscription;

        BoundedBody(int limit) {
            this.limit = limit;
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return body;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(1);
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            if (body.isDone()) {
                return;
            }
            for (ByteBuffer buffer : buffers) {
                byte[] chunk = new byte[Math.min(buffer.remaining(), limit - bytes.size())];
                buffer.get(chunk);
                bytes.writeBytes(chunk);
            }
            if (bytes.size() >= limit) {
                subscription.cancel();
                body.complete(bytes.toByteArray());
            }
            else {
                subscription.request(1);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            body.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {
            body.complete(bytes.toByteArray());
        }
    }

    /**
     * A parser quotes what it could not read. The error is reported without it, for the same
     * reason an error answer is not repeated.
     */
    private static JsonNode parse(byte[] bytes, String path) {
        try {
            return MAPPER.readTree(bytes);
        }
        catch (IOException e) {
            throw new VaultException("The answer to " + path + " is not valid JSON.");
        }
    }

    /**
     * What a status usually means, in words of our own.
     */
    private static String hint(int status) {
        return switch (status) {
            case 400 -> " (the store did not accept the request: check the role and the login mount)";
            case 403 -> " (the store refused: check the role, the audience of the token and the policy)";
            case 404 -> " (nothing is at this path: check the path and the login mount)";
            case 503 -> " (the store is sealed or not ready)";
            default -> "";
        };
    }

    /**
     * Whether a status means success: 200 to 299.
     */
    private static boolean isSuccess(int status) {
        return status >= 200 && status < 300;
    }

    private static String stripTrailingSlash(String value) {
        return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
    }

    private static String stripLeadingSlash(String value) {
        return value.startsWith("/") ? value.substring(1) : value;
    }
}
