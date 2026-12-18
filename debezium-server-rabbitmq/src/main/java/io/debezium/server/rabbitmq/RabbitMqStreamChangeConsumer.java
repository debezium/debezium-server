/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.rabbitmq;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.Dependent;
import jakarta.inject.Named;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.ConnectionFactoryConfigurator;
import com.rabbitmq.client.Return;

import io.debezium.DebeziumException;
import io.debezium.Module;
import io.debezium.annotation.VisibleForTesting;
import io.debezium.config.Field;
import io.debezium.engine.Header;
import io.debezium.metadata.ComponentMetadata;
import io.debezium.metadata.ComponentMetadataFactory;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;
import io.debezium.server.BaseChangeConsumer;
import io.debezium.server.StreamNameMapper;
import io.debezium.server.api.DebeziumServerConsumer;
import io.debezium.server.api.DebeziumServerSink;

/**
 * Implementation of the consumer that delivers the messages into RabbitMQ Stream destination.
 *
 * @author Olivier Boudet
 *
 */
@Named("rabbitmq")
@Dependent
public class RabbitMqStreamChangeConsumer extends BaseChangeConsumer implements DebeziumServerConsumer<CapturingEvents<BatchEvent>>, DebeziumServerSink {

    private static final Logger LOGGER = LoggerFactory.getLogger(RabbitMqStreamChangeConsumer.class);

    private final ComponentMetadataFactory componentMetadataFactory = new ComponentMetadataFactory();

    private static final String PROP_PREFIX = "debezium.sink.rabbitmq.";
    private static final String PROP_CONNECTION_PREFIX = PROP_PREFIX + "connection.";

    /**
     * Routing key is calculated from topic name using stream name mapper
     */
    private static final String TOPIC_ROUTING_KEY_SOURCE = "topic";

    /**
     * Routing key statically defined
     */
    private static final String STATIC_ROUTING_KEY_SOURCE = "static";

    /**
     * Routing key is the record key
     */
    private static final String KEY_ROUTING_KEY_SOURCE = "key";

    private static final String EMPTY_ROUTING_KEY = "";

    RabbitMqStreamChangeConsumerConfig config; // package-private for testing

    Connection connection;

    Channel channel;

    /**
     * The first message the broker returned as unroutable during the current batch.
     * Written by the return listener on the connection thread and read by {@link #handle}.
     * The broker sends a return before the confirm of the same message,
     * so this is set by the time {@link Channel#waitForConfirmsOrDie(long)} returns.
     */
    private volatile Return unroutableMessage;

    @PostConstruct
    void connect() {
        final Config mpConfig = ConfigProvider.getConfig();

        // Load configuration
        this.config = new RabbitMqStreamChangeConsumerConfig(getConfiguration(mpConfig, PROP_PREFIX));

        ConnectionFactory factory = new ConnectionFactory();
        Map<String, String> configProperties = getConfigSubset(mpConfig, PROP_CONNECTION_PREFIX).entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey,
                        entry -> (entry.getValue() == null) ? null : entry.getValue().toString()));
        ConnectionFactoryConfigurator.load(factory, configProperties, "");

        LOGGER.info("Using connection to {}:{}", factory.getHost(), factory.getPort());

        if (config.isRoutingKeyFromTopicName()) {
            LOGGER.warn("Using deprecated `{}` config value. Please, use `{}` with value `topic` instead", PROP_PREFIX + "routingKeyFromTopicName",
                    PROP_PREFIX + "routingKey.source");
        }

        try {
            connection = factory.newConnection();
            channel = createChannel(connection);

            if (!isTopicRoutingKeySource() && config.isAutoCreateRoutingKey()) {
                final var routingKeyName = config.getRoutingKey();
                LOGGER.info("Creating queue for routing key named '{}'", routingKeyName);
                channel.queueDeclare(routingKeyName, config.isRoutingKeyDurable(), false, false, null);
            }
        }
        catch (IOException | TimeoutException e) {
            throw new DebeziumException(e);
        }
    }

    @VisibleForTesting
    Channel createChannel(Connection connection) throws IOException {
        final Channel newChannel = connection.createChannel();
        newChannel.confirmSelect();
        if (config.isFailOnUnroutable()) {
            newChannel.addReturnListener(returned -> {
                if (unroutableMessage == null) {
                    unroutableMessage = returned;
                }
            });
        }
        return newChannel;
    }

    @PreDestroy
    @Override
    public void close() {

        try {
            if (channel != null) {
                channel.close();
            }
            if (connection != null) {
                connection.close();
            }
        }
        catch (IOException | TimeoutException e) {
            throw new DebeziumException(e);
        }

    }

    @Override
    public void handle(CapturingEvents<BatchEvent> events) throws InterruptedException {
        unroutableMessage = null;

        for (BatchEvent record : events.records()) {
            LOGGER.trace("Received event '{}'", record);

            final String exchangeName = (config.getExchange() != null && !config.getExchange().isEmpty())
                    ? config.getExchange()
                    : streamNameMapper.map(record.destination());
            final String routingKeyName = getRoutingKey(record, record.destination());

            try {
                if (isTopicRoutingKeySource() && config.isAutoCreateRoutingKey()) {
                    LOGGER.trace("Creating queue for routing key named '{}'", routingKeyName);
                    channel.queueDeclare(routingKeyName, config.isRoutingKeyDurable(), false, false, null);
                }

                final Object value = (record.value() != null) ? record.value() : config.getNullValue();
                channel.basicPublish(exchangeName, routingKeyName, config.isFailOnUnroutable(),
                        new AMQP.BasicProperties.Builder()
                                .deliveryMode(config.getDeliveryMode())
                                .headers(convertRabbitMqHeaders(record))
                                .build(),
                        getBytes(value));
            }
            catch (IOException e) {
                throw new DebeziumException(e);
            }
        }

        try {
            channel.waitForConfirmsOrDie(config.getAckTimeout());
        }
        catch (IOException | TimeoutException e) {
            throw new DebeziumException(e);
        }

        final Return returned = unroutableMessage;
        if (returned != null) {
            throw new DebeziumException(String.format(
                    "RabbitMQ could not route a message in the batch, so the batch was not committed. "
                            + "Exchange '%s', routing key '%s', reply %d %s. "
                            + "Check that a queue is bound to the exchange with this routing key.",
                    returned.getExchange(), returned.getRoutingKey(), returned.getReplyCode(), returned.getReplyText()));
        }

        LOGGER.trace("Marking {} records as processed.", events.records().size());
        for (BatchEvent record : events.records()) {
            record.commit();
        }

        LOGGER.trace("Batch marked finished");
    }

    private String getRoutingKey(BatchEvent eventRecord, String destination) {
        if (isStaticRoutingKeySource()) {
            return config.getRoutingKey();
        }
        else if (isTopicRoutingKeySource()) {
            return streamNameMapper.map(destination);
        }
        else if (isKeyRoutingKeySource()) {
            return eventRecord.key() != null ? getString(eventRecord.key()) : EMPTY_ROUTING_KEY;
        }
        return EMPTY_ROUTING_KEY;
    }

    private boolean isStaticRoutingKeySource() {
        return STATIC_ROUTING_KEY_SOURCE.equals(config.getRoutingKeySource());
    }

    private boolean isTopicRoutingKeySource() {
        return TOPIC_ROUTING_KEY_SOURCE.equals(config.getRoutingKeySource());
    }

    private boolean isKeyRoutingKeySource() {
        return KEY_ROUTING_KEY_SOURCE.equals(config.getRoutingKeySource());
    }

    private static Map<String, Object> convertRabbitMqHeaders(BatchEvent record) {
        List<Header<Object>> headers = record.headers();
        Map<String, Object> rabbitMqHeaders = new HashMap<>();
        for (Header<Object> header : headers) {
            rabbitMqHeaders.put(header.getKey(), header.getValue());
        }
        return rabbitMqHeaders;
    }

    @VisibleForTesting
    void setStreamNameMapper(StreamNameMapper streamNameMapper) {
        this.streamNameMapper = streamNameMapper;
    }

    @Override
    public Optional<Boolean> tombstoneSupport() {
        return Optional.of(true);
    }

    @Override
    public Field.Set getConfigFields() {
        return Field.setOf(
                RabbitMqStreamChangeConsumerConfig.EXCHANGE,
                RabbitMqStreamChangeConsumerConfig.ROUTING_KEY,
                RabbitMqStreamChangeConsumerConfig.AUTO_CREATE_ROUTING_KEY,
                RabbitMqStreamChangeConsumerConfig.ROUTING_KEY_DURABLE,
                RabbitMqStreamChangeConsumerConfig.ROUTING_KEY_SOURCE,
                RabbitMqStreamChangeConsumerConfig.ROUTING_KEY_FROM_TOPIC_NAME,
                RabbitMqStreamChangeConsumerConfig.DELIVERY_MODE,
                RabbitMqStreamChangeConsumerConfig.ACK_TIMEOUT,
                RabbitMqStreamChangeConsumerConfig.FAIL_ON_UNROUTABLE,
                RabbitMqStreamChangeConsumerConfig.NULL_VALUE);
    }

    @Override
    public List<ComponentMetadata> getConnectorMetadata() {
        return List.of(componentMetadataFactory.createComponentMetadata(
                this,
                null,
                "Delivers change events to RabbitMQ exchange using AMQP.",
                Module.version()));
    }
}
