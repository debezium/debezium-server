/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.smallrye.config.ConfigSourceContext;
import io.smallrye.config.ConfigValue;
import io.smallrye.config.SecretKeysHandler;

/**
 * Unit tests for {@link VaultSecretKeysHandlerFactory}.
 */
public class VaultSecretKeysHandlerFactoryTest {

    private static final String KNOWN_VAULTS_MARKER = "Known vaults: [";

    private final VaultSecretKeysHandlerFactory factory = new VaultSecretKeysHandlerFactory();

    @Test
    public void shouldBuildEveryVaultListedInNames() {
        SecretKeysHandler handler = factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a, b",
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-role", "a-role",
                "debezium.vault.b.address", "http://unreachable.invalid:1",
                "debezium.vault.b.path", "b/path",
                "debezium.vault.b.auth-role", "b-role")));

        assertThatThrownBy(() -> handler.decode("c/x"))
                .isInstanceOf(VaultException.class)
                .satisfies(e -> assertThat(knownVaults(e.getMessage())).containsExactlyInAnyOrder("a", "b"));
    }

    /**
     * As environment variables, the settings of {@code prod-db}, {@code prod.db} and
     * {@code prod_db} are the same ones ({@code DEBEZIUM_VAULT_PROD_DB_ADDRESS}), and a name with
     * a slash cannot be told from the key in a reference.
     */
    @ParameterizedTest
    @ValueSource(strings = { "prod.db", "prod_db", "Prod", "-prod", "prod-", "prod/db", "prod db" })
    public void shouldRefuseANameThatIsNotLowerCaseLettersDigitsAndDashes(String name) {
        assertThatThrownBy(() -> factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a," + name,
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-role", "a-role"))))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("'" + name + "'")
                .hasMessageContaining("debezium.vault.names");
    }

    @Test
    public void shouldRefuseAnUnresolvableVaultNameExpression() {
        assertThatThrownBy(() -> factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "${x}"))))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("Cannot expand the configuration property debezium.vault.names");
    }

    @ParameterizedTest
    @ValueSource(strings = { "a", "a1", "prod-db", "2nd-site", "kafka" })
    public void shouldAcceptANameOfLowerCaseLettersDigitsAndDashes(String name) {
        SecretKeysHandler handler = factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", name,
                "debezium.vault." + name + ".address", "http://unreachable.invalid:1",
                "debezium.vault." + name + ".path", "a/path",
                "debezium.vault." + name + ".auth-role", "a-role")));

        assertThatThrownBy(() -> handler.decode("other/x"))
                .isInstanceOf(VaultException.class)
                .satisfies(e -> assertThat(knownVaults(e.getMessage())).containsExactly(name));
    }

    @Test
    public void shouldConfigureNoVaultWhenNamesIsUnset() {
        SecretKeysHandler handler = factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-role", "a-role")));

        assertThatThrownBy(() -> handler.decode("a/x"))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("No vault named 'a'")
                .satisfies(e -> assertThat(knownVaults(e.getMessage())).isEmpty());
    }

    @Test
    public void shouldConfigureNoVaultWhenNamesIsBlank() {
        SecretKeysHandler handler = factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", " , ",
                "debezium.vault.a.address", "http://unreachable.invalid:1")));

        assertThatThrownBy(() -> handler.decode("a/x"))
                .isInstanceOf(VaultException.class)
                .satisfies(e -> assertThat(knownVaults(e.getMessage())).isEmpty());
    }

    @Test
    public void shouldNotDiscoverVaultsOutsideTheDeclaredNames() {
        SecretKeysHandler handler = factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a",
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-role", "a-role",
                "debezium.vault.z.address", "http://unreachable.invalid:1",
                "debezium.vault.z.path", "z/path",
                "debezium.vault.z.auth-role", "z-role")));

        assertThatThrownBy(() -> handler.decode("z/x"))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("No vault named 'z'")
                .satisfies(e -> assertThat(knownVaults(e.getMessage())).containsExactly("a"));
    }

    @Test
    public void shouldFailWhenANamedVaultHasNoAddress() {
        assertThatThrownBy(() -> factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-role", "a-role"))))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("debezium.vault.a.address");
    }

    @Test
    public void shouldFailWhenANamedVaultHasNoPath() {
        assertThatThrownBy(() -> factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a",
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.auth-role", "a-role"))))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("debezium.vault.a.path");
    }

    @Test
    public void shouldUseKubernetesAuthenticationByDefaultAndRequireARole() {
        assertThatThrownBy(() -> factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a",
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path"))))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("debezium.vault.a.auth-role");
    }

    @Test
    public void shouldNotRequireARoleWithTokenAuthentication() {
        SecretKeysHandler handler = factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a",
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-method", "token",
                "debezium.vault.a.auth-token-path", "/run/secrets/openbao-token")));

        assertThatThrownBy(() -> handler.decode("c/x"))
                .isInstanceOf(VaultException.class)
                .satisfies(e -> assertThat(knownVaults(e.getMessage())).containsExactly("a"));
    }

    @Test
    public void shouldAcceptATokenGivenInTheConfiguration() {
        SecretKeysHandler handler = factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a",
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-method", "token",
                "debezium.vault.a.auth-token", "s.token")));

        assertThatThrownBy(() -> handler.decode("c/x"))
                .isInstanceOf(VaultException.class)
                .satisfies(e -> assertThat(knownVaults(e.getMessage())).containsExactly("a"));
    }

    @Test
    public void shouldFailWhenTokenAuthenticationHasNoToken() {
        assertThatThrownBy(() -> factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a",
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-method", "token"))))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("debezium.vault.a.auth-token-path")
                .hasMessageContaining("debezium.vault.a.auth-token.");
    }

    @Test
    public void shouldFailWhenTokenAuthenticationHasBothATokenAndATokenPath() {
        assertThatThrownBy(() -> factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a",
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-method", "token",
                "debezium.vault.a.auth-token", "s.token",
                "debezium.vault.a.auth-token-path", "/run/secrets/openbao-token"))))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("exactly one of");
    }

    @ParameterizedTest
    @ValueSource(strings = { "0", "-1", "abc", "9223372036854775807" })
    public void shouldRefuseAnInvalidRequestTimeout(String timeout) {
        assertThatThrownBy(() -> factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a",
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-method", "token",
                "debezium.vault.a.auth-token", "s.token",
                "debezium.vault.a.request-timeout", timeout))))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("debezium.vault.a.request-timeout")
                .hasMessageContaining("between 1 and 3600");
    }

    @Test
    public void shouldFailOnAnUnknownAuthenticationMethod() {
        assertThatThrownBy(() -> factory.getSecretKeysHandler(context(Map.of(
                "debezium.vault.names", "a",
                "debezium.vault.a.address", "http://unreachable.invalid:1",
                "debezium.vault.a.path", "a/path",
                "debezium.vault.a.auth-method", "approle"))))
                .isInstanceOf(VaultException.class)
                .hasMessageContaining("debezium.vault.a.auth-method")
                .hasMessageContaining("approle");
    }

    /**
     * Extracts the names from the {@code Known vaults: [...]} tail of a handler error message.
     */
    private static List<String> knownVaults(String message) {
        int start = message.indexOf(KNOWN_VAULTS_MARKER);
        int end = message.lastIndexOf(']');
        if (start < 0 || end < start) {
            return List.of();
        }
        String inside = message.substring(start + KNOWN_VAULTS_MARKER.length(), end).trim();
        return inside.isEmpty() ? List.of() : List.of(inside.split(", "));
    }

    private static ConfigSourceContext context(Map<String, String> properties) {
        return new MapConfigSourceContext(properties);
    }

    /**
     * Minimal {@link ConfigSourceContext} backed by a fixed map, so the factory can be exercised
     * without the full MicroProfile Config runtime.
     */
    private static final class MapConfigSourceContext implements ConfigSourceContext {

        private final Map<String, String> properties;

        MapConfigSourceContext(Map<String, String> properties) {
            this.properties = properties;
        }

        @Override
        public ConfigValue getValue(String name) {
            String value = properties.get(name);
            return value == null ? null : ConfigValue.builder().withName(name).withValue(value).build();
        }

        @Override
        public Iterator<String> iterateNames() {
            return properties.keySet().iterator();
        }
    }
}
