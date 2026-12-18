/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.rabbitmq;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.doc.FixFor;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;

/**
 * Runs {@link RabbitMqStreamChangeConsumer} against a real broker, because the unroutable check
 * relies on RabbitMQ sending {@code basic.return} before the confirm of the same message.
 */
@EnabledIfSystemProperty(named = "debezium.sink.type", matches = "rabbitmq")
class RabbitMqFailOnUnroutableIT {

    private static final String UNBOUND_EXCHANGE = "unbound";

    private static final RabbitMqContainer container = new RabbitMqContainer();

    @BeforeAll
    static void startBroker() {
        container.start();
    }

    @AfterAll
    static void stopBroker() {
        container.stop();
    }

    @Test
    @FixFor("debezium/dbz#3122")
    void shouldNotCommitBatchWhenBrokerReturnsUnroutableMessage() throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(container.getHost());
        factory.setPort(container.getMappedPort(RabbitMqContainer.BROKER_PORT));

        try (Connection connection = factory.newConnection()) {
            try (Channel admin = connection.createChannel()) {
                // An exchange with no binding: every publish to it is unroutable
                admin.exchangeDeclare(UNBOUND_EXCHANGE, BuiltinExchangeType.DIRECT);
            }

            RabbitMqStreamChangeConsumer consumer = new RabbitMqStreamChangeConsumer();
            consumer.config = new RabbitMqStreamChangeConsumerConfig(Configuration.create()
                    .with(RabbitMqStreamChangeConsumerConfig.EXCHANGE, UNBOUND_EXCHANGE)
                    .with(RabbitMqStreamChangeConsumerConfig.ROUTING_KEY, "customers")
                    .with(RabbitMqStreamChangeConsumerConfig.FAIL_ON_UNROUTABLE, true)
                    .build());
            consumer.channel = consumer.createChannel(connection);

            BatchEvent record = mock(BatchEvent.class);
            when(record.value()).thenReturn("row");
            when(record.headers()).thenReturn(List.of());

            assertThatThrownBy(() -> consumer.handle(batchOf(record)))
                    .isInstanceOf(DebeziumException.class)
                    .hasMessage("RabbitMQ could not route a message in the batch, so the batch was not committed. "
                            + "Exchange 'unbound', routing key 'customers', reply 312 NO_ROUTE. "
                            + "Check that a queue is bound to the exchange with this routing key.");
            verify(record, never()).commit();
        }
    }

    private static CapturingEvents<BatchEvent> batchOf(BatchEvent record) {
        return new CapturingEvents<>() {
            @Override
            public List<BatchEvent> records() {
                return List.of(record);
            }

            @Override
            public String destination() {
                return "testc.inventory.customers";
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
}
