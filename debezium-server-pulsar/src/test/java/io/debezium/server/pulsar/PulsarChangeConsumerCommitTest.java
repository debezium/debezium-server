/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.pulsar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.connect.source.SourceRecord;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.doc.FixFor;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;

public class PulsarChangeConsumerCommitTest {

    private static final String ORDERS_TOPIC = "inventory.orders";
    private static final String CUSTOMERS_TOPIC = "inventory.customers";

    private final List<String> committed = new ArrayList<>();
    private final CompletableFuture<MessageId> ordersSend = new CompletableFuture<>();
    private final CompletableFuture<MessageId> customersSend = new CompletableFuture<>();
    private Runnable onFlush = () -> {
    };
    private PulsarChangeConsumer consumer;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        consumer = new PulsarChangeConsumer();
        setField(consumer, "config", new PulsarChangeConsumerConfig(Configuration.empty()));
        final Map<String, Producer<?>> producers = (Map<String, Producer<?>>) getField(consumer, "producers");
        producers.put(ORDERS_TOPIC, producer(ordersSend));
        producers.put(CUSTOMERS_TOPIC, producer(customersSend));
    }

    @Test
    @FixFor("debezium/dbz#3222")
    void shouldNotCommitAnyRecordOfBatchWhenAnEarlierSendFails() {
        ordersSend.completeExceptionally(new PulsarClientException.TimeoutException("send timed out"));
        customersSend.complete(MessageId.earliest);

        assertThatThrownBy(() -> consumer.handle(events(
                event("1", ORDERS_TOPIC),
                event("2", CUSTOMERS_TOPIC))))
                .isInstanceOf(DebeziumException.class);

        assertThat(committed).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#3222")
    void shouldCommitRecordsInBatchOrderWhenSendsCompleteOutOfOrder() throws Exception {
        onFlush = () -> {
            customersSend.complete(MessageId.earliest);
            ordersSend.complete(MessageId.earliest);
        };

        consumer.handle(events(
                event("1", ORDERS_TOPIC),
                event("2", CUSTOMERS_TOPIC)));

        assertThat(committed).containsExactly("1", "2");
    }

    @SuppressWarnings("unchecked")
    private Producer<Object> producer(CompletableFuture<MessageId> sendResult) {
        final Producer<Object> producer = mock(Producer.class);
        when(producer.newMessage()).thenAnswer(invocation -> {
            final TypedMessageBuilder<Object> message = mock(TypedMessageBuilder.class, RETURNS_SELF);
            when(message.sendAsync()).thenReturn(sendResult);
            return message;
        });
        when(producer.flushAsync()).thenAnswer(invocation -> {
            onFlush.run();
            return CompletableFuture.completedFuture(null);
        });
        return producer;
    }

    private BatchEvent event(String id, String destination) {
        return new BatchEvent() {
            @Override
            public Object key() {
                return id;
            }

            @Override
            public Object value() {
                return id.getBytes();
            }

            @Override
            public Integer partition() {
                return null;
            }

            @Override
            public SourceRecord record() {
                return null;
            }

            @Override
            public <H> List<io.debezium.engine.Header<H>> headers() {
                return List.of();
            }

            @Override
            public String destination() {
                return destination;
            }

            @Override
            public void commit() {
                committed.add(id);
            }
        };
    }

    private static CapturingEvents<BatchEvent> events(BatchEvent... records) {
        return new CapturingEvents<>() {
            @Override
            public List<BatchEvent> records() {
                return List.of(records);
            }

            @Override
            public String destination() {
                return CUSTOMERS_TOPIC;
            }

            @Override
            public String source() {
                return "default";
            }

            @Override
            public String engine() {
                return "default";
            }
        };
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        final Field field = PulsarChangeConsumer.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static Object getField(Object target, String name) throws Exception {
        final Field field = PulsarChangeConsumer.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }
}
