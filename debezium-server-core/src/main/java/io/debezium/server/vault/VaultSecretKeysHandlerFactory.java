/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.vault;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.smallrye.config.ConfigSourceContext;
import io.smallrye.config.ConfigValue;
import io.smallrye.config.SecretKeysHandler;
import io.smallrye.config.SecretKeysHandlerFactory;

/**
 * Builds the {@link VaultSecretKeysHandler} from {@code debezium.vault.<name>.*} configuration,
 * registered through {@code META-INF/services/io.smallrye.config.SecretKeysHandlerFactory}.
 * <p>
 * The factory form is used rather than registering the handler directly because it receives a
 * {@link ConfigSourceContext}: the addresses, paths and token locations are themselves ordinary
 * configuration, and the context resolves them before any secret expression is evaluated.
 * </p>
 * <p>
 * This sits alongside {@code DebeziumServerConfigSourceFactory}, which is registered the same way
 * and remaps {@code debezium.*} onto {@code quarkus.debezium.*}. Extending SmallRye configuration
 * from this module is an established pattern here, not a new one.
 * </p>
 *
 * <h2>Configuration</h2>
 *
 * <p>
 * Nothing is configured, and nothing changes, unless {@code debezium.vault.names} is set.
 * </p>
 *
 * <pre>
 * debezium.vault.names=ecommerce
 * debezium.vault.ecommerce.address=http://openbao.openbao.svc.cluster.local:8200
 * debezium.vault.ecommerce.path=db/ecommerce/creds/pipeline
 * debezium.vault.ecommerce.auth-method=kubernetes
 * debezium.vault.ecommerce.auth-role=pipeline
 * debezium.vault.ecommerce.auth-token-path=/debezium/external/openbao-token/token
 * debezium.source.database.user=${vault::ecommerce/username}
 * debezium.source.database.password=${vault::ecommerce/password}
 * </pre>
 *
 * <p>
 * {@code auth-method} is {@code kubernetes} (the default) or {@code token}. With
 * {@code kubernetes}, {@code auth-role} is required and {@code auth-token-path} is the projected
 * ServiceAccount token presented at login. With {@code token} there is no login:
 * {@code auth-token-path} is a file that holds an OpenBao token, or {@code auth-token} carries the
 * token itself, which is how an environment variable supplies it
 * ({@code DEBEZIUM_VAULT_ECOMMERCE_AUTH_TOKEN}).
 * </p>
 */
public class VaultSecretKeysHandlerFactory implements SecretKeysHandlerFactory {

    private static final Logger LOGGER = LoggerFactory.getLogger(VaultSecretKeysHandlerFactory.class);

    private static final String PREFIX = "debezium.vault.";
    private static final String NAMES = "debezium.vault.names";
    private static final String ADDRESS = "address";
    private static final String PATH = "path";
    private static final String AUTH_METHOD = "auth-method";
    private static final String AUTH_MOUNT = "auth-mount";
    private static final String AUTH_ROLE = "auth-role";
    private static final String AUTH_TOKEN = "auth-token";
    private static final String AUTH_TOKEN_PATH = "auth-token-path";

    private static final String METHOD_KUBERNETES = "kubernetes";
    private static final String METHOD_TOKEN = "token";

    /**
     * Lower-case letters, digits and dashes, starting and ending with a letter or a digit, like a
     * Kubernetes name. A name is part of every reference ({@code <name>/<key>}) and of the
     * properties of its vault ({@code debezium.vault.<name>.*}), which are also read from
     * environment variables: there a dash, a dot and an underscore become the same character and
     * case is lost, so that {@code prod-db} and {@code prod.db} would share their settings.
     */
    private static final Pattern VAULT_NAME = Pattern.compile("[a-z0-9]([a-z0-9-]*[a-z0-9])?");

    private static final String DEFAULT_AUTH_MOUNT = "kubernetes";
    private static final String DEFAULT_TOKEN_PATH = "/debezium/external/openbao-token/token";

    @Override
    public SecretKeysHandler getSecretKeysHandler(ConfigSourceContext context) {
        Map<String, Vault> vaults = new LinkedHashMap<>();

        for (String name : vaultNames(context)) {
            vaults.put(name, buildVault(context, name));
        }

        if (vaults.isEmpty()) {
            // Not an error. The handler is always registered because registration happens at build
            // time, while whether any vault exists is a deployment-time question. A configuration
            // with no vaults and no ${vault::...} expressions is perfectly normal.
            LOGGER.debug("No vaults configured; '{}' expressions will fail if any are used", VaultSecretKeysHandler.NAME);
        }
        else {
            LOGGER.info("Configured vault(s): {}", vaults.keySet());
        }

        return new VaultSecretKeysHandler(vaults);
    }

    /**
     * The vaults named in {@code debezium.vault.names}, and no others.
     * <p>
     * The list is the only switch: without it no vault exists, whatever other
     * {@code debezium.vault.*} properties are present. Vaults are not discovered by scanning
     * property names, because that does not survive environment variables. A variable is named
     * {@code DEBEZIUM_VAULT_PROD_POSTGRES_ADDRESS}, which maps back to
     * {@code debezium.vault.prod.postgres.address}: the vault name and the property beneath it
     * become indistinguishable. Looking a property up by name is unaffected, because SmallRye
     * converts in the other direction; only enumeration is lossy. This matters because a Debezium
     * Server pod is configured by environment variables whenever the operator configures it.
     * </p>
     */
    private static Set<String> vaultNames(ConfigSourceContext context) {
        Set<String> names = new LinkedHashSet<>();
        ConfigValue declared = context.getValue(NAMES);

        if (declared != null && declared.getValue() != null) {
            for (String name : declared.getValue().split(",")) {
                String trimmed = name.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                if (!VAULT_NAME.matcher(trimmed).matches()) {
                    throw new VaultException("'" + trimmed + "' in " + NAMES + " is not a valid vault name. A name is made of "
                            + "lower-case letters, digits and dashes, and starts and ends with a letter or a digit.");
                }
                names.add(trimmed);
            }
        }

        return names;
    }

    private static Vault buildVault(ConfigSourceContext context, String name) {
        String address = required(context, name, ADDRESS);
        String path = required(context, name, PATH);
        String method = optional(context, name, AUTH_METHOD, METHOD_KUBERNETES);

        SecretStore store = switch (method) {
            case METHOD_KUBERNETES -> kubernetesStore(context, name, address);
            case METHOD_TOKEN -> tokenStore(context, name, address);
            default -> throw new VaultException("Vault '" + name + "' has an unknown " + PREFIX + name + "." + AUTH_METHOD
                    + " '" + method + "'. Use '" + METHOD_KUBERNETES + "' or '" + METHOD_TOKEN + "'.");
        };

        return new Vault(name, path, store);
    }

    private static SecretStore kubernetesStore(ConfigSourceContext context, String name, String address) {
        String role = required(context, name, AUTH_ROLE);
        String mount = optional(context, name, AUTH_MOUNT, DEFAULT_AUTH_MOUNT);
        String tokenPath = optional(context, name, AUTH_TOKEN_PATH, DEFAULT_TOKEN_PATH);

        return OpenBaoSecretStore.withKubernetesAuth(address, mount, role, Path.of(tokenPath));
    }

    /**
     * With token authentication the token has no default location: it comes from a file or from
     * the configuration, and naming both is refused rather than silently preferring one.
     */
    private static SecretStore tokenStore(ConfigSourceContext context, String name, String address) {
        String token = value(context, name, AUTH_TOKEN);
        String tokenPath = value(context, name, AUTH_TOKEN_PATH);
        boolean hasToken = token != null && !token.isBlank();
        boolean hasTokenPath = tokenPath != null && !tokenPath.isBlank();

        if (hasToken == hasTokenPath) {
            throw new VaultException("Vault '" + name + "' uses token authentication and needs exactly one of "
                    + PREFIX + name + "." + AUTH_TOKEN_PATH + " and " + PREFIX + name + "." + AUTH_TOKEN + ".");
        }

        return hasToken
                ? OpenBaoSecretStore.withTokenAuth(address, token)
                : OpenBaoSecretStore.withTokenAuth(address, Path.of(tokenPath));
    }

    private static String required(ConfigSourceContext context, String vault, String key) {
        String value = value(context, vault, key);

        if (value == null || value.isBlank()) {
            throw new VaultException("Vault '" + vault + "' is missing the required property "
                    + PREFIX + vault + "." + key);
        }

        return value;
    }

    private static String optional(ConfigSourceContext context, String vault, String key, String fallback) {
        String value = value(context, vault, key);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static String value(ConfigSourceContext context, String vault, String key) {
        ConfigValue configValue = context.getValue(PREFIX + vault + "." + key);
        return configValue == null ? null : configValue.getValue();
    }

    @Override
    public String getName() {
        return VaultSecretKeysHandler.NAME;
    }
}
