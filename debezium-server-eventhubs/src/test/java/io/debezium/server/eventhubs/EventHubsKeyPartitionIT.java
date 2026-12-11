/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.eventhubs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.annotation.Annotation;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.util.TypeLiteral;

import org.apache.kafka.connect.source.SourceRecord;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.awaitility.Awaitility;
import org.eclipse.microprofile.config.Config;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.azure.AzuriteContainer;
import org.testcontainers.azure.EventHubsEmulatorContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.utility.MountableFile;

import com.azure.core.amqp.exception.AmqpException;
import com.azure.messaging.eventhubs.EventData;
import com.azure.messaging.eventhubs.EventHubClientBuilder;
import com.azure.messaging.eventhubs.EventHubConsumerClient;
import com.azure.messaging.eventhubs.EventHubProducerClient;
import com.azure.messaging.eventhubs.models.CreateBatchOptions;
import com.azure.messaging.eventhubs.models.EventPosition;
import com.azure.messaging.eventhubs.models.PartitionEvent;

import io.debezium.DebeziumException;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;

/**
 * Integration tests that run {@link EventHubsChangeConsumer} against the Event Hubs emulator to verify how
 * records are batched and which partition and partition key each event ends up with.
 * <p>
 * The emulator doesn't place partition keys the way {@link EventHubsChangeConsumer} does in {@code keypartition}
 * mode, so these tests never compare the placement of the two.
 */
public class EventHubsKeyPartitionIT {

    private static final String AZURITE_IMAGE = "mcr.microsoft.com/azure-storage/azurite:3.33.0";
    private static final String EMULATOR_IMAGE = "mcr.microsoft.com/azure-messaging/eventhubs-emulator:2.0.1";

    private static final String HUB_NAME = "keypartition";
    private static final String CONSUMER_GROUP = "cg1";
    private static final int PARTITION_COUNT = 4;

    private static Network network;
    private static AzuriteContainer azurite;
    private static EventHubsEmulatorContainer emulator;
    private static EventHubConsumerClient consumer;
    private static List<String> partitionIds;

    private final Map<String, Long> initialSequenceNumbers = new HashMap<>();
    private EventHubsChangeConsumer sink;
    private int commits;

    @BeforeAll
    static void startEmulator() {
        network = Network.newNetwork();

        azurite = new AzuriteContainer(AZURITE_IMAGE).withNetwork(network);
        azurite.start();

        emulator = new EventHubsEmulatorContainer(EMULATOR_IMAGE)
                .acceptLicense()
                .withNetwork(network)
                .withConfig(MountableFile.forClasspathResource("/eventhubs-emulator-config.json"))
                .withAzuriteContainer(azurite);
        emulator.start();

        consumer = new EventHubClientBuilder()
                .connectionString(connectionString(), HUB_NAME)
                .consumerGroup(CONSUMER_GROUP)
                .buildConsumerClient();

        // The emulator can report that it is up before it is able to answer management requests.
        Awaitility.await()
                .atMost(Duration.ofSeconds(60))
                .ignoreExceptions()
                .untilAsserted(() -> {
                    partitionIds = consumer.getPartitionIds().stream().toList();
                    assertThat(partitionIds).hasSize(PARTITION_COUNT);
                    partitionIds.forEach(EventHubsKeyPartitionIT::lastSequenceNumber);
                });
    }

    @AfterAll
    static void stopEmulator() {
        if (consumer != null) {
            consumer.close();
        }
        if (emulator != null) {
            emulator.stop();
        }
        if (azurite != null) {
            azurite.stop();
        }
        if (network != null) {
            network.close();
        }
    }

    @BeforeEach
    void rememberPositions() {
        partitionIds.forEach(partitionId -> initialSequenceNumbers.put(partitionId, lastSequenceNumber(partitionId)));
    }

    @AfterEach
    void closeSink() {
        if (sink != null) {
            sink.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "java", "sha256" })
    public void shouldBatchDistinctKeysByPartition(String hashFunction) {
        startSink(Map.of("dynamicpartitionrouting", "keypartition", "hashmessagekeyfunction", hashFunction));

        sink.handle(events(IntStream.range(0, 200).mapToObj(i -> event("key-" + i, "value-" + i, null)).toList()));

        assertThat(keyBatches()).isEmpty();
        assertThat(partitionBatches()).hasSizeBetween(1, PARTITION_COUNT);
        assertThat(commits).isEqualTo(200);

        final Function<String, String> hash = hashFunction.isEmpty() ? Function.identity() : HashFunction.fromString(hashFunction).hash();
        final List<PartitionEvent> received = receive();
        assertThat(received).hasSize(200);
        assertThat(received).allSatisfy(event -> {
            final String expectedKey = hash.apply(body(event).replace("value-", "key-"));
            assertThat(event.getData().getPartitionKey()).isEqualTo(expectedKey);
            assertThat(partitionId(event)).isEqualTo(PartitionKeyResolver.resolve(expectedKey, partitionIds));
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void shouldNotShareKeyWithUnkeyedEventsInSameBatch(boolean keyedFirst) {
        startSink(Map.of("dynamicpartitionrouting", "keypartition"));

        final BatchEvent keyed = event(keyForPartition("2", 0), "keyed", null);
        final BatchEvent unkeyed = event(null, "unkeyed", 2);
        sink.handle(events(keyedFirst ? List.of(keyed, unkeyed) : List.of(unkeyed, keyed)));

        assertThat(partitionBatches()).hasSize(1);

        final List<PartitionEvent> received = receive();
        assertThat(received).extracting(EventHubsKeyPartitionIT::body)
                .containsExactly(keyedFirst ? new String[]{ "keyed", "unkeyed" } : new String[]{ "unkeyed", "keyed" });
        assertThat(received).allSatisfy(event -> {
            assertThat(partitionId(event)).isEqualTo("2");
            assertThat(event.getData().getPartitionKey()).isEqualTo("keyed".equals(body(event)) ? keyForPartition("2", 0) : null);
        });
    }

    @Test
    public void shouldKeepOrderAcrossFullBatchesAndPolls() {
        startSink(Map.of("dynamicpartitionrouting", "keypartition", "maxbatchsize", "2048"));

        // Two keys on the same partition, each with several events
        final List<String> keys = List.of(keyForPartition("1", 0), keyForPartition("1", 1));
        final List<String> values = IntStream.range(0, 60).mapToObj(i -> i + "-" + "x".repeat(100)).toList();

        for (int poll = 0; poll < 2; poll++) {
            final int start = poll * 30;
            sink.handle(events(IntStream.range(start, start + 30)
                    .mapToObj(i -> event(keys.get(i % 2), values.get(i), null))
                    .toList()));

            // The last batch has only some of the events, so the others were sent in full batches before it.
            assertThat(partitionBatches()).hasSize(1);
            assertThat(partitionBatches().get(0).getCount()).isBetween(1, 29);
        }

        final List<PartitionEvent> received = receive();
        assertThat(received).extracting(EventHubsKeyPartitionIT::body).containsExactlyElementsOf(values);
        assertThat(received).extracting(event -> event.getData().getPartitionKey())
                .containsExactlyElementsOf(IntStream.range(0, 60).mapToObj(i -> keys.get(i % 2)).toList());
        assertThat(commits).isEqualTo(60);
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "   " })
    public void shouldUseDefaultKeyForBlankKeys(String key) {
        startSink(Map.of("dynamicpartitionrouting", "keypartition"));

        sink.handle(events(List.of(event(key, "value", null))));

        final List<PartitionEvent> received = receive();
        assertThat(received).hasSize(1);
        assertThat(received.get(0).getData().getPartitionKey()).isEqualTo("default");
        assertThat(partitionId(received.get(0))).isEqualTo(PartitionKeyResolver.resolve("default", partitionIds));
    }

    @Test
    public void shouldAcceptLongestKeyAndRejectLongerKey() {
        startSink(Map.of("dynamicpartitionrouting", "keypartition"));

        final String longestKey = "k".repeat(128);
        sink.handle(events(List.of(event(longestKey, "value", null))));
        assertThat(commits).isEqualTo(1);

        final String longerKey = "k".repeat(129);
        assertThatThrownBy(() -> sink.handle(events(List.of(event("key", "other", null), event(longerKey, "rejected", null)))))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("129 characters")
                .hasMessageNotContaining(longerKey);
        assertThat(commits).isEqualTo(1);

        final List<PartitionEvent> received = receive();
        assertThat(received).hasSize(1);
        assertThat(received.get(0).getData().getPartitionKey()).isEqualTo(longestKey);
    }

    @Test
    public void shouldCountKeyTowardBatchSize() {
        final int maxBatchSize = 1024;
        final String largestValue = "x".repeat(largestValueSize(maxBatchSize));
        startSink(Map.of("dynamicpartitionrouting", "keypartition", "maxbatchsize", String.valueOf(maxBatchSize)));

        sink.handle(events(List.of(event(null, largestValue, 0))));
        assertThat(commits).isEqualTo(1);

        assertThatThrownBy(() -> sink.handle(events(List.of(event("key", largestValue, null)))))
                .isInstanceOf(DebeziumException.class);
        assertThat(commits).isEqualTo(1);
        assertThat(receive()).hasSize(1);
    }

    @Test
    public void shouldUseRecordPartitionOrNoPartitionWithoutKey() {
        startSink(Map.of("dynamicpartitionrouting", "keypartition"));

        sink.handle(events(List.of(event(null, "partition", 3), event(null, "none", null))));

        assertThat(partitionBatches()).hasSize(2);
        final List<PartitionEvent> received = receive();
        assertThat(received).extracting(EventHubsKeyPartitionIT::body).containsExactlyInAnyOrder("partition", "none");
        assertThat(received).allSatisfy(event -> {
            assertThat(event.getData().getPartitionKey()).isNull();
            if ("partition".equals(body(event))) {
                assertThat(partitionId(event)).isEqualTo("3");
            }
        });
    }

    @Test
    public void shouldUseRecordPartitionOrNoPartitionWithPartitionIdRouting() {
        startSink(Map.of("dynamicpartitionrouting", "partitionid"));

        sink.handle(events(List.of(event("key-1", "partition", 3), event("key-2", "none", null))));

        assertThat(partitionBatches()).hasSize(2);
        assertThat(commits).isEqualTo(2);
        final List<PartitionEvent> received = receive();
        assertThat(received).extracting(EventHubsKeyPartitionIT::body).containsExactlyInAnyOrder("partition", "none");
        assertThat(received).allSatisfy(event -> {
            assertThat(event.getData().getPartitionKey()).isNull();
            if ("partition".equals(body(event))) {
                assertThat(partitionId(event)).isEqualTo("3");
            }
        });
    }

    @Test
    public void shouldPreferConfiguredPartitionId() {
        startSink(Map.of("dynamicpartitionrouting", "keypartition", "partitionid", "1"));

        sink.handle(events(IntStream.range(0, 20).mapToObj(i -> event("key-" + i, "value-" + i, null)).toList()));

        final List<PartitionEvent> received = receive();
        assertThat(received).hasSize(20);
        assertThat(received).allSatisfy(event -> {
            assertThat(partitionId(event)).isEqualTo("1");
            assertThat(event.getData().getPartitionKey()).isNull();
        });
    }

    @Test
    public void shouldPreferConfiguredPartitionKey() {
        startSink(Map.of("dynamicpartitionrouting", "keypartition", "partitionkey", "fixed"));

        sink.handle(events(IntStream.range(0, 20).mapToObj(i -> event("key-" + i, "value-" + i, null)).toList()));

        final List<PartitionEvent> received = receive();
        assertThat(received).hasSize(20);
        assertThat(received).extracting(event -> event.getData().getPartitionKey()).containsOnly("fixed");
        assertThat(received).extracting(EventHubsKeyPartitionIT::partitionId).containsOnly(partitionId(received.get(0)));
    }

    @ParameterizedTest
    @ValueSource(strings = { "default", "key" })
    public void shouldStillBatchByKeyWithOtherRouting(String routing) {
        startSink(Map.of("dynamicpartitionrouting", routing));

        sink.handle(events(IntStream.range(0, 20).mapToObj(i -> event("key-" + i % 10, "value-" + i % 10, null)).toList()));

        assertThat(keyBatches()).hasSize(10);
        assertThat(partitionBatches()).isEmpty();

        final List<PartitionEvent> received = receive();
        assertThat(received).hasSize(20);
        assertThat(received).allSatisfy(event -> assertThat(event.getData().getPartitionKey())
                .isEqualTo(body(event).replace("value-", "key-")));
    }

    @Test
    public void shouldNotCommitWhenSendFails() {
        startSink(Map.of("dynamicpartitionrouting", "keypartition"));

        // The first event creates the batch, then the producer is closed so that only sending the batch can fail.
        final String key = keyForPartition("0", 0);
        final BatchEvent closingEvent = new TestEvent(key, () -> {
            sink.close();
            return "second";
        }, null, () -> commits++);

        assertThatThrownBy(() -> sink.handle(events(List.of(event(key, "first", null), closingEvent))))
                .isInstanceOf(DebeziumException.class)
                .hasStackTraceContaining("EventDataBatchProxy.emit");
        assertThat(commits).isZero();
        assertThat(receive()).isEmpty();
    }

    private static String keyForPartition(String partitionId, int index) {
        return IntStream.iterate(0, i -> i + 1)
                .mapToObj(i -> "key-" + i)
                .filter(key -> PartitionKeyResolver.resolve(key, partitionIds).equals(partitionId))
                .skip(index)
                .findFirst()
                .orElseThrow();
    }

    /**
     * Finds the size of the largest value that fits into a batch by partition when its event has no key.
     */
    private static int largestValueSize(int maxBatchSize) {
        try (EventHubProducerClient producer = new EventHubClientBuilder()
                .connectionString(connectionString(), HUB_NAME)
                .buildProducerClient()) {
            return IntStream.iterate(maxBatchSize, size -> size > 0, size -> size - 1)
                    .filter(size -> fits(producer, size, maxBatchSize))
                    .findFirst()
                    .orElseThrow();
        }
    }

    private static boolean fits(EventHubProducerClient producer, int size, int maxBatchSize) {
        final var options = new CreateBatchOptions().setPartitionId("0").setMaximumSizeInBytes(maxBatchSize);
        try {
            return producer.createBatch(options).tryAdd(new EventData("x".repeat(size)));
        }
        catch (AmqpException e) {
            return false;
        }
    }

    private void startSink(Map<String, String> settings) {
        final Map<String, Object> allSettings = new HashMap<>(settings);
        allSettings.put("connectionstring", connectionString());
        allSettings.put("hubname", HUB_NAME);

        // The global configuration may already exist and doesn't see properties that are added later.
        sink = new EventHubsChangeConsumer() {
            @Override
            protected Map<String, Object> getConfigSubset(Config config, String prefix) {
                return allSettings;
            }
        };
        sink.customProducer = new NoCustomProducer();
        sink.connect();
    }

    // The sink appends the entity path after a semicolon of its own.
    private static String connectionString() {
        return emulator.getConnectionString().replaceAll(";$", "");
    }

    /**
     * Returns the batches by partition key that were sent at the end of the last poll.
     */
    private List<EventDataBatchProxy> keyBatches() {
        return sentBatches("batchManager.dynamicPartitionKeyBatches");
    }

    /**
     * Returns the batches by partition, or without one, that were sent at the end of the last poll.
     */
    private List<EventDataBatchProxy> partitionBatches() {
        return sentBatches("batchManager.staticBatches");
    }

    private List<EventDataBatchProxy> sentBatches(String field) {
        return assertThat(sink).extracting(field, InstanceOfAssertFactories.MAP)
                .actual()
                .values()
                .stream()
                .map(EventDataBatchProxy.class::cast)
                .filter(batch -> batch.getCount() > 0)
                .toList();
    }

    private static long lastSequenceNumber(String partitionId) {
        final var properties = consumer.getPartitionProperties(partitionId);
        return properties.isEmpty() ? -1 : properties.getLastEnqueuedSequenceNumber();
    }

    /**
     * Reads every event added since the start of the test, ordered by sequence number within each partition.
     */
    private List<PartitionEvent> receive() {
        final List<PartitionEvent> received = new ArrayList<>();
        for (Map.Entry<String, Long> entry : initialSequenceNumbers.entrySet()) {
            final long initial = entry.getValue();
            final int count = (int) (lastSequenceNumber(entry.getKey()) - initial);
            if (count > 0) {
                final EventPosition position = initial < 0 ? EventPosition.earliest() : EventPosition.fromSequenceNumber(initial);
                consumer.receiveFromPartition(entry.getKey(), count, position, Duration.ofSeconds(30)).forEach(received::add);
            }
        }
        return received;
    }

    private static String body(PartitionEvent event) {
        return event.getData().getBodyAsString();
    }

    private static String partitionId(PartitionEvent event) {
        return event.getPartitionContext().getPartitionId();
    }

    private BatchEvent event(String key, String value, Integer partition) {
        return new TestEvent(key, () -> value, partition, () -> commits++);
    }

    private static CapturingEvents<BatchEvent> events(List<BatchEvent> records) {
        return new CapturingEvents<>() {
            @Override
            public List<BatchEvent> records() {
                return records;
            }

            @Override
            public String destination() {
                return HUB_NAME;
            }

            @Override
            public String source() {
                return "";
            }

            @Override
            public String engine() {
                return "";
            }
        };
    }

    private record TestEvent(Object key, Supplier<Object> valueSupplier, Integer partition, Runnable onCommit) implements BatchEvent {

        @Override
        public Object value() {
            return valueSupplier.get();
        }

        @Override
        public SourceRecord record() {
            return null;
        }

        @Override
        public String destination() {
            return HUB_NAME;
        }

        @Override
        public void commit() {
            onCommit.run();
        }
    }

    /**
     * Injection point without a custom producer, so that the sink creates its own.
     */
    private static class NoCustomProducer implements Instance<EventHubProducerClient> {

        @Override
        public Instance<EventHubProducerClient> select(Annotation... qualifiers) {
            return this;
        }

        @Override
        public <U extends EventHubProducerClient> Instance<U> select(Class<U> subtype, Annotation... qualifiers) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <U extends EventHubProducerClient> Instance<U> select(TypeLiteral<U> subtype, Annotation... qualifiers) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isUnsatisfied() {
            return true;
        }

        @Override
        public boolean isAmbiguous() {
            return false;
        }

        @Override
        public void destroy(EventHubProducerClient instance) {
        }

        @Override
        public Handle<EventHubProducerClient> getHandle() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Iterable<? extends Handle<EventHubProducerClient>> handles() {
            return Collections.emptyList();
        }

        @Override
        public EventHubProducerClient get() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Iterator<EventHubProducerClient> iterator() {
            return Collections.emptyIterator();
        }
    }
}
