/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.redis;

import static io.debezium.jdbc.JdbcConnection.patternBasedFactory;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import jakarta.enterprise.inject.Alternative;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnector;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.doc.FixFor;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.history.SchemaHistory;
import io.debezium.relational.history.SchemaHistoryMetrics;
import io.debezium.runtime.Connector;
import io.debezium.runtime.Debezium;
import io.debezium.runtime.DebeziumEngineFilterStrategy;
import io.debezium.storage.redis.history.RedisSchemaHistory;
import io.debezium.testing.testcontainers.MySqlTestResourceLifecycleManager;
import io.debezium.util.Testing;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;

import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.resps.StreamEntry;

/**
 * Integration test that verifies reading and writing database schema history from Redis key value store
 *
 * @author Oren Elias
 */
@QuarkusTest
@TestProfile(RedisSchemaHistoryTestProfile.class)
public class RedisSchemaHistoryIT {

    private static final String STREAM_NAME = "metadata:debezium:schema_history";
    private static final int INIT_HISTORY_SIZE = 16; // Initial number of entries in the schema history stream.

    protected static Jedis jedis;
    protected SchemaHistory history;

    @BeforeEach
    public void beforeEach() {
        this.history = new RedisSchemaHistory();

        history.configure(Configuration.create()
                .with("schema.history.internal.redis.address",
                        HostAndPort.from(RedisTestResourceLifecycleManager.getRedisContainerAddress()))
                .build(), null, SchemaHistoryMetrics.NOOP, true);
        history.start();
    }

    @AfterEach
    public void afterEach() {
        if (this.history != null) {
            this.history.stop();
        }
        try {
            RedisTestResourceLifecycleManager.unpause();
        }
        catch (Exception ignored) {
        }
    }

    @Test
    @FixFor({ "DBZ-4771", "debezium/dbz#3410" })
    public void testSchemaHistoryIsSaved() {
        jedis = new Jedis(HostAndPort.from(RedisTestResourceLifecycleManager.getRedisContainerAddress()));
        TestUtils.awaitStreamLengthGte(jedis, STREAM_NAME, INIT_HISTORY_SIZE);

        final List<StreamEntry> entries = jedis.xrange(STREAM_NAME, (StreamEntryID) null, (StreamEntryID) null);
        // If the whole test case is run, there are also one or more entries for the table created by testRedisConnectionRetry.
        assertEquals(INIT_HISTORY_SIZE, entries.stream().filter(item -> !isRedisTestEntry(item)).count());
        assertTrue(entries.stream().anyMatch(item -> item.getFields().get("schema").contains("CREATE TABLE `customers`")));
    }

    /**
    * Test retry mechanism when encountering Redis connectivity issues:
    * 1. Make Redis unavailable while the server is up
    * 2. Create a new table named redis_test in MySQL
    * 3. Bring Redis up again and make sure the database schema  has been written successfully
    */
    @Test
    @FixFor({ "DBZ-4509", "debezium/dbz#3410" })
    public void testRedisConnectionRetry() throws Exception {
        Testing.Print.enable();

        Jedis jedis = new Jedis(HostAndPort.from(RedisTestResourceLifecycleManager.getRedisContainerAddress()));
        // Wait until all initial schema history entries are written. If Redis is paused while one of them is being written,
        // the write times out and is retried, and Redis stores the entry twice once it is unpaused.
        TestUtils.awaitStreamLengthGte(jedis, STREAM_NAME, INIT_HISTORY_SIZE);

        // pause container
        Testing.print("Pausing container");
        RedisTestResourceLifecycleManager.pause();

        final JdbcConnection connection = getMySqlConnection();
        connection.connect();
        Testing.print("Creating new redis_test table and inserting 5 records to it");
        connection.execute("CREATE TABLE IF NOT EXISTS inventory.redis_test (id INT PRIMARY KEY)");
        Testing.print("Table created");
        connection.close();

        // Longer than the default Redis socket timeout (2000 ms), so that the write is retried
        Testing.print("Sleeping for 3 seconds so that the schema history write times out");
        Thread.sleep(3000);
        Testing.print("Unpausing container");
        RedisTestResourceLifecycleManager.unpause();

        // wait until the redis_test table is written to the db schema history
        TestUtils.awaitStreamLengthGte(jedis, STREAM_NAME, INIT_HISTORY_SIZE + 1);

        final List<StreamEntry> entries = jedis.xrange(STREAM_NAME, (StreamEntryID) null, (StreamEntryID) null);

        // Redis may store the entry twice: it still runs the write that timed out once it is unpaused, and then the retried one.
        assertTrue(entries.subList(0, INIT_HISTORY_SIZE).stream().noneMatch(RedisSchemaHistoryIT::isRedisTestEntry));
        assertTrue(entries.subList(INIT_HISTORY_SIZE, entries.size()).stream().allMatch(RedisSchemaHistoryIT::isRedisTestEntry));
    }

    private static boolean isRedisTestEntry(StreamEntry entry) {
        return entry.getFields().get("schema").contains("redis_test");
    }

    private JdbcConnection getMySqlConnection() {
        final Configuration config = Configuration.create()
                .with("database.user", MySqlTestResourceLifecycleManager.PRIVILEGED_USER)
                .with("database.password", MySqlTestResourceLifecycleManager.PRIVILEGED_PASSWORD)
                .with("database.dbname", MySqlTestResourceLifecycleManager.DBNAME)
                .with("database.hostname", MySqlTestResourceLifecycleManager.HOST)
                .with("database.port", MySqlTestResourceLifecycleManager.getContainer().getMappedPort(MySqlTestResourceLifecycleManager.PORT))
                .with("driver.protocol", "tcp")
                .build();

        // Intentionally set URI protocol as "jdbc:mysql" to avoid conflict with driver.protocol specified above
        final String url = "jdbc:mysql://${hostname}:${port}/?useInformationSchema=true&nullCatalogMeansCurrent=false"
                + "&useUnicode=true&characterEncoding=UTF-8&characterSetResults=UTF-8&zeroDateTimeBehavior=CONVERT_TO_NULL"
                + "&connectTimeout=30000";

        // Using JdbcConnection here to avoid the need to depend on internals of the MySQL
        // connector which could be refactored or changed at various points.
        final MySqlConnectorConfig connectorConfig = new MySqlConnectorConfig(config);

        // Creating the JdbcConnection directly
        return new JdbcConnection(
                connectorConfig.getJdbcConfig(),
                patternBasedFactory(url, MySqlConnectorConfig.JDBC_PROTOCOL),
                "`",
                "`");
    }

    @Alternative
    static class TestDebeziumEngineFilterStrategy implements DebeziumEngineFilterStrategy {
        @Override
        public boolean test(Debezium debezium) {
            return debezium.connector().equals(new Connector(MySqlConnector.class.getCanonicalName()));
        }
    }

}
