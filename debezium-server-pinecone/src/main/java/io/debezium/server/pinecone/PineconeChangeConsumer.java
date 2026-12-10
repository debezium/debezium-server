/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.pinecone;

import static io.pinecone.commons.IndexInterface.buildUpsertVectorWithUnsignedIndices;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.inject.Named;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.Module;
import io.debezium.data.Envelope;
import io.debezium.data.Envelope.Operation;
import io.debezium.metadata.ComponentMetadata;
import io.debezium.metadata.ComponentMetadataFactory;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;
import io.debezium.schema.SchemaFactory;
import io.debezium.server.BaseChangeConsumer;
import io.debezium.server.CustomConsumerBuilder;
import io.debezium.server.api.DebeziumServerConsumer;
import io.debezium.server.api.DebeziumServerSink;
import io.pinecone.clients.Index;
import io.pinecone.clients.Pinecone;

/**
 * Implementation of the consumer that delivers the messages into a Pinecone
 * vector database.
 *
 * @author Jiri Pechanec
 *
 */
@Named("pinecone")
@Dependent
public class PineconeChangeConsumer extends BaseChangeConsumer
        implements DebeziumServerConsumer<CapturingEvents<BatchEvent>>, DebeziumServerSink {

    private static final Logger LOGGER = LoggerFactory.getLogger(PineconeChangeConsumer.class);

    private final ComponentMetadataFactory componentMetadataFactory = new ComponentMetadataFactory();

    private static final String PROP_PREFIX = "debezium.sink.pinecone.";
    private static final String FIELD_INCLUDE_LIST_PROP_PREFIX = PROP_PREFIX + "field.include.list.";

    private final Map<String, Index> indexes = new ConcurrentHashMap<>();

    private PineconeChangeConsumerConfig config;
    private Pinecone pinecone;
    private String namespace;
    private PineconeMessageFactory messageFactory;

    @Inject
    @CustomConsumerBuilder
    Instance<Pinecone> customClient;

    @PostConstruct
    void connect() {
        final Config mpConfig = ConfigProvider.getConfig();

        // Load configuration
        io.debezium.config.Configuration configuration = io.debezium.config.Configuration.from(getConfigSubset(mpConfig, PROP_PREFIX));
        this.config = new PineconeChangeConsumerConfig(configuration);

        if (customClient.isResolvable()) {
            pinecone = customClient.get();
            LOGGER.info("Obtained custom configured Pinecone client '{}'", pinecone);
        }
        else {
            var builder = new Pinecone.Builder(config.getApiKey());
            if (config.getHost() != null) {
                builder = builder.withHost(config.getHost());
                if (config.getHost().startsWith("http://")) {
                    // Local emulator does not use TLS
                    builder = builder.withTlsEnabled(false);
                }
            }
            pinecone = builder.build();
            LOGGER.info("Created standard Pinecone client '{}'", pinecone);
        }
        namespace = config.getNamespace();

        messageFactory = new PineconeMessageFactory(
                config.getVectorFieldNames() != null ? Optional.of(config.getVectorFieldNames()) : Optional.empty(),
                getConfigSubset(mpConfig, FIELD_INCLUDE_LIST_PROP_PREFIX));
    }

    @PreDestroy
    @Override
    public void close() {
        // The Pinecone client itself holds no closeable resources, only index connections do
        for (final var index : indexes.values()) {
            try {
                index.close();
            }
            catch (Exception e) {
                LOGGER.warn("Exception while closing index connection", e);
            }
        }
        indexes.clear();
    }

    private Index indexFor(String indexName) {
        return indexes.computeIfAbsent(indexName, pinecone::getIndexConnection);
    }

    @Override
    public void handle(CapturingEvents<BatchEvent> events)
            throws InterruptedException {

        for (final BatchEvent record : events.records()) {
            LOGGER.trace("Received event '{}'", record);

            // Pinecone index names do not allow dots
            final var collectionName = streamNameMapper.map(record.destination()).replace('.', '-');

            if (isSchemaChange(record.record())) {
                LOGGER.debug("Schema change event, ignoring it");
                record.commit();
                continue;
            }

            if (record.key() == null) {
                throw new DebeziumException("Pinecone does not support collections without primary key");
            }

            messageFactory.validateKey(collectionName, record.record().keySchema());

            if (record.record().value() == null) {
                deleteRecord(collectionName, record);
            }
            else if (Envelope.isEnvelopeSchema(record.record().valueSchema())) {
                final var valueStruct = (Struct) record.record().value();
                final var payload = ((Struct) record.record().value()).getStruct(Envelope.FieldName.AFTER);
                switch (Operation.forCode(valueStruct.getString(Envelope.FieldName.OPERATION))) {
                    case Operation.READ:
                    case Operation.CREATE:
                    case Operation.UPDATE:
                        upsertRecord(collectionName, record, payload);
                        break;
                    case Operation.DELETE:
                        deleteRecord(collectionName, record);
                        break;
                    default:
                        LOGGER.info("Unsupported operation, skipping record '{}'", record);
                }
            }
            else {
                // Extracted new record state
                final var payload = (Struct) record.record().value();
                upsertRecord(collectionName, record, payload);
            }
        }

    }

    private boolean isSchemaChange(final SourceRecord record) {
        return record.valueSchema() != null && record.valueSchema().name() != null
                && SchemaFactory.get().isSchemaChangeSchema(record.valueSchema());
    }

    private void upsertRecord(String collectionName, BatchEvent record, Struct payload)
            throws InterruptedException {
        final var key = ((Struct) record.record().key());

        final var id = messageFactory.toRecordId(key);
        final var vector = buildUpsertVectorWithUnsignedIndices(
                id,
                messageFactory.toVector(collectionName, payload),
                null,
                null,
                messageFactory.toMetadata(collectionName, key, payload));

        try {
            indexFor(collectionName).upsert(List.of(vector), namespace);
        }
        catch (Exception e) {
            throw new DebeziumException("Error while upserting data into Pinecone", e);
        }

        record.commit();
    }

    private void deleteRecord(String collectionName, BatchEvent record)
            throws InterruptedException {
        final var key = ((Struct) record.record().key());

        try {
            indexFor(collectionName).deleteByIds(List.of(messageFactory.toRecordId(key)), namespace);
        }
        catch (Exception e) {
            throw new DebeziumException("Error while deleting data from Pinecone", e);
        }

        record.commit();
    }

    @Override
    public io.debezium.config.Field.Set getConfigFields() {
        return io.debezium.config.Field.setOf(
                PineconeChangeConsumerConfig.API_KEY,
                PineconeChangeConsumerConfig.HOST,
                PineconeChangeConsumerConfig.NAMESPACE,
                PineconeChangeConsumerConfig.VECTOR_FIELD_NAMES);
    }

    @Override
    public List<ComponentMetadata> getConnectorMetadata() {
        return List.of(componentMetadataFactory.createComponentMetadata(
                this,
                null,
                "Delivers change events to a Pinecone vector database.",
                Module.version()));
    }

}
