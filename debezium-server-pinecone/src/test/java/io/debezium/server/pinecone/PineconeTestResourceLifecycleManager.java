/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.server.pinecone;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import io.debezium.DebeziumException;
import io.debezium.server.Images;
import io.pinecone.clients.Pinecone;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;

public class PineconeTestResourceLifecycleManager implements QuarkusTestResourceLifecycleManager {

    public static final String API_KEY = "pclocal";
    public static final int PINECONE_CONTROL_PORT = 5080;
    // The emulator returns the address of an index in the control plane responses,
    // so the whole range of ports must be reachable at the same number from the host.
    public static final int PINECONE_LAST_PORT = 5090;

    @SuppressWarnings("resource")
    private static final GenericContainer<?> container = new GenericContainer<>(Images.PINECONE_IMAGE)
            .withExposedPorts(PINECONE_CONTROL_PORT)
            .withEnv("PORT", Integer.toString(PINECONE_CONTROL_PORT))
            .withEnv("PINECONE_HOST", "localhost")
            .waitingFor(Wait.forListeningPort())
            .withStartupTimeout(Duration.ofSeconds(90));

    static {
        final var bindings = new String[PINECONE_LAST_PORT - PINECONE_CONTROL_PORT + 1];
        for (var port = PINECONE_CONTROL_PORT; port <= PINECONE_LAST_PORT; port++) {
            bindings[port - PINECONE_CONTROL_PORT] = "%d:%d".formatted(port, port);
        }
        container.setPortBindings(List.of(bindings));
    }

    @Override
    public Map<String, String> start() {
        container.start();
        createPineconeIndexes();

        Map<String, String> params = new ConcurrentHashMap<>();
        params.put("debezium.sink.pinecone.api.key", API_KEY);
        params.put("debezium.sink.pinecone.host", getHost());

        return params;
    }

    @Override
    public void stop() {
        try {
            if (container != null) {
                container.stop();
                container.close();
            }
        }
        catch (Exception e) {
            // ignored
        }
    }

    private void createPineconeIndexes() {
        try {
            final var client = new Pinecone.Builder(API_KEY)
                    .withHost(getHost())
                    .withTlsEnabled(false)
                    .build();
            client.createServerlessIndex(PineconeIT.INDEX_NAME, "euclidean", 3, "aws", "us-east-1", "disabled", null);
        }
        catch (Exception e) {
            throw new DebeziumException(e);
        }
    }

    protected String getHost() {
        return "http://%s:%d".formatted(container.getHost(), container.getMappedPort(PINECONE_CONTROL_PORT));
    }

}
