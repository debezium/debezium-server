/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.ydb;

import java.time.Duration;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;

import io.debezium.server.Images;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;

import tech.ydb.auth.NopAuthProvider;
import tech.ydb.common.transaction.TxMode;
import tech.ydb.core.StatusCode;
import tech.ydb.core.grpc.GrpcTransport;
import tech.ydb.query.QueryClient;
import tech.ydb.query.tools.SessionRetryContext;
import tech.ydb.test.integration.docker.GrpcProxyServer;

/**
 * Single-node YDB with a dynamically mapped gRPC port for integration tests.
 */
public class YdbTestResourceLifecycleManager implements QuarkusTestResourceLifecycleManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(YdbTestResourceLifecycleManager.class);

    private static final int GRPC_PORT = 2136;
    private static GrpcProxyServer proxy;
    private static ManagedChannel channel;

    public static final String DATABASE = "/local";
    public static final String JDBC_USER = "debezium";
    public static final String JDBC_PASSWORD = "dbzpass";

    private static final Duration READY_TIMEOUT = Duration.ofMinutes(3);
    private static final long POLL_INTERVAL_MS = 5_000;

    private static final GenericContainer<?> container = new GenericContainer<>(Images.YDB_IMAGE)
            .withCreateContainerCmdModifier(cmd -> cmd.withPlatform("linux/amd64"))
            .withEnv("YDB_USE_IN_MEMORY_PDISKS", "true")
            .withEnv("YDB_DEFAULT_LOG_LEVEL", "NOTICE")
            .withEnv("GRPC_PORT", String.valueOf(GRPC_PORT))
            .withExposedPorts(GRPC_PORT)
            .withStartupTimeout(READY_TIMEOUT);

    static String endpoint() {
        return "grpc://" + proxy.endpoint().getHostAndPort();
    }

    static String jdbcUrl() {
        return "jdbc:ydb:" + endpoint() + DATABASE;
    }

    @Override
    public Map<String, String> start() {
        try {
            container.start();
            container.followOutput(new Slf4jLogConsumer(LOGGER));

            // Local YDB advertises its internal port. Rewrite discovery responses for both SDK and JDBC clients.
            channel = Grpc.newChannelBuilderForAddress(container.getHost(), container.getMappedPort(GRPC_PORT),
                    InsecureChannelCredentials.create()).build();
            proxy = new GrpcProxyServer(channel, 0);
            waitForYdbReady();
            ensureDebeziumUser();
            ensurePrecreatedTopics();
        }
        catch (InterruptedException e) {
            stop();
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        catch (RuntimeException e) {
            stop();
            throw e;
        }
        return Map.of("debezium.sink.ydb.endpoint", endpoint(),
                "debezium.source.offset.storage.jdbc.connection.url", jdbcUrl());
    }

    private static void ensurePrecreatedTopics() {
        try (TestUtils.YdbAdmin admin = TestUtils.openAdmin()) {
            admin.createTopic(YdbTestConfigSource.prefixedTopic(YdbTestConfigSource.DESTINATION_CUSTOMERS),
                    YdbTestConfigSource.CONSUMER);
            admin.createTopic(YdbTestConfigSource.prefixedTopic(YdbTestConfigSource.DESTINATION_PRODUCTS),
                    YdbTestConfigSource.CONSUMER);
        }
    }

    @Override
    public void stop() {
        if (proxy != null) {
            proxy.close();
            proxy = null;
        }
        if (channel != null) {
            channel.shutdownNow();
            channel = null;
        }
        container.stop();
    }

    public static void pause() {
        container.getDockerClient().pauseContainerCmd(container.getContainerId()).exec();
    }

    public static void unpause() {
        container.getDockerClient().unpauseContainerCmd(container.getContainerId()).exec();
    }

    public static void waitUntilReady() throws InterruptedException {
        waitForYdbReady();
    }

    private static void waitForYdbReady() throws InterruptedException {
        long deadline = System.currentTimeMillis() + READY_TIMEOUT.toMillis();
        Throwable lastError = null;
        String probeTable = "dbz_ydb_readiness_probe";
        String createDdl = "CREATE TABLE IF NOT EXISTS `" + probeTable + "` (id Utf8, PRIMARY KEY(id))";
        String dropDdl = "DROP TABLE IF EXISTS `" + probeTable + "`";
        Thread.sleep(POLL_INTERVAL_MS);
        while (System.currentTimeMillis() < deadline) {
            try (GrpcTransport transport = openTransport();
                    QueryClient queryClient = QueryClient.newClient(transport).build()) {
                SessionRetryContext retryCtx = SessionRetryContext.create(queryClient).build();
                retryCtx.supplyResult(s -> s.createQuery(createDdl, TxMode.NONE).execute())
                        .join().getStatus().expectSuccess("readiness CREATE");
                retryCtx.supplyResult(s -> s.createQuery(dropDdl, TxMode.NONE).execute())
                        .join().getStatus().expectSuccess("readiness DROP");
                LOGGER.info("YDB ready");
                return;
            }
            catch (Throwable t) {
                lastError = t;
                Thread.sleep(POLL_INTERVAL_MS);
            }
        }
        throw new IllegalStateException("YDB did not become ready on " + endpoint()
                + " within " + READY_TIMEOUT + " (last error: " + lastError + ")", lastError);
    }

    private static void ensureDebeziumUser() {
        String createUser = "CREATE USER " + JDBC_USER + " PASSWORD '" + JDBC_PASSWORD + "'";
        String grantAll = "GRANT ALL ON `" + DATABASE + "` TO " + JDBC_USER;
        try (GrpcTransport transport = openTransport();
                QueryClient queryClient = QueryClient.newClient(transport).build()) {
            SessionRetryContext retryCtx = SessionRetryContext.create(queryClient).build();
            runIgnoringAlreadyExists(retryCtx, createUser);
            retryCtx.supplyResult(s -> s.createQuery(grantAll, TxMode.NONE).execute())
                    .join().getStatus().expectSuccess("grant ALL on " + DATABASE + " to " + JDBC_USER);
            LOGGER.info("Ensured YDB user {} with ALL on {}", JDBC_USER, DATABASE);
        }
    }

    private static void runIgnoringAlreadyExists(SessionRetryContext retryCtx, String yql) {
        tech.ydb.core.Status status = retryCtx
                .supplyResult(s -> s.createQuery(yql, TxMode.NONE).execute())
                .join().getStatus();
        if (status.isSuccess()) {
            return;
        }
        if (status.getCode() == StatusCode.PRECONDITION_FAILED
                || status.getCode() == StatusCode.ALREADY_EXISTS) {
            return;
        }
        status.expectSuccess(yql);
    }

    private static GrpcTransport openTransport() {
        return GrpcTransport.forEndpoint(endpoint(), DATABASE)
                .withAuthProvider(NopAuthProvider.INSTANCE)
                .build();
    }
}
