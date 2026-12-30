/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;
import org.eclipse.microprofile.config.Config;

import io.debezium.DebeziumException;

/**
 * Tells the position of a change event in the source, by which exactly-once delivery recognizes the events that the source
 * sends again after a restart: the {@code op} and {@code source.sequence} values of the event. The connector gives an event
 * the same {@code source.sequence} when it sends the event again, and the records of one change that share it, such as the
 * delete and the create of a primary key change, have different operations.
 * <p>
 * The values come from the {@code op} field and the {@code source} block of the change event. A transformation that
 * flattens the event, such as {@code ExtractNewRecordState}, removes them, unless its {@code add.headers} or
 * {@code add.fields} option adds them back, by default as the {@code __op} and {@code __source_sequence} headers or fields.
 */
final class ZerobusEventPositions {

    static final String TRANSFORMS_PROP = "debezium.transforms";
    static final String DEFAULT_PREFIX = "__";
    private static final List<String> FLATTENING_TRANSFORMS = List.of("ExtractNewRecordState", "ExtractNewDocumentState");
    private static final String OP = "op";
    private static final String SOURCE_SEQUENCE = "source.sequence";

    private final String headerPrefix;
    private final String fieldPrefix;

    private ZerobusEventPositions(String headerPrefix, String fieldPrefix) {
        this.headerPrefix = headerPrefix;
        this.fieldPrefix = fieldPrefix;
    }

    /**
     * Returns how to read the positions of the events with the transformations of the configuration, and fails when a
     * transformation flattens the events without keeping their {@code op} and {@code source.sequence} values: exactly-once
     * delivery could then recognize no replayed event, and would write every one again after a restart.
     */
    static ZerobusEventPositions fromConfig(Config config) {
        String headerPrefix = DEFAULT_PREFIX;
        String fieldPrefix = DEFAULT_PREFIX;
        for (String name : list(config.getOptionalValue(TRANSFORMS_PROP, String.class).orElse(""))) {
            final String prefix = TRANSFORMS_PROP + "." + name + ".";
            final String type = config.getOptionalValue(prefix + "type", String.class).orElse("");
            if (FLATTENING_TRANSFORMS.stream().noneMatch(type::endsWith)) {
                continue;
            }
            final List<String> headers = list(config.getOptionalValue(prefix + "add.headers", String.class).orElse(""));
            final List<String> fields = list(config.getOptionalValue(prefix + "add.fields", String.class).orElse(""));
            if (headers.containsAll(List.of(OP, SOURCE_SEQUENCE))) {
                headerPrefix = config.getOptionalValue(prefix + "add.headers.prefix", String.class).orElse(DEFAULT_PREFIX);
            }
            else if (fields.containsAll(List.of(OP, SOURCE_SEQUENCE))) {
                fieldPrefix = config.getOptionalValue(prefix + "add.fields.prefix", String.class).orElse(DEFAULT_PREFIX);
            }
            else {
                throw new DebeziumException("'delivery.guarantee=exactly-once' requires the transformation '" + name + "' to keep the "
                        + "position of the change events, by which the sink recognizes the events that the source sends again after a "
                        + "restart: add 'op,source.sequence' to '" + prefix + "add.headers'");
            }
        }
        return new ZerobusEventPositions(headerPrefix, fieldPrefix);
    }

    /**
     * @return the position of the event, or empty when it has none: the events that a snapshot reads, schema change events,
     *         tombstones, and the events of a connector that does not fill {@code source.sequence}
     */
    Optional<String> of(SourceRecord record) {
        if (record == null) {
            return Optional.empty();
        }
        if (record.value() instanceof Struct value) {
            if (value.schema().field("source") != null && value.schema().field(OP) != null) {
                final Struct source = value.getStruct("source");
                return source == null || source.schema().field("sequence") == null
                        ? Optional.empty()
                        : position(value.getString(OP), source.getString("sequence"));
            }
            final String sequenceField = fieldPrefix + "source_sequence";
            if (value.schema().field(sequenceField) != null && value.schema().field(fieldPrefix + OP) != null) {
                return position(value.getString(fieldPrefix + OP), value.getString(sequenceField));
            }
        }
        return position(header(record, headerPrefix + OP), header(record, headerPrefix + "source_sequence"));
    }

    private static Optional<String> position(String operation, String sequence) {
        return operation == null || sequence == null ? Optional.empty() : Optional.of(operation + " " + sequence);
    }

    private static String header(SourceRecord record, String key) {
        final Header header = record.headers().lastWithName(key);
        return header == null || header.value() == null ? null : header.value().toString();
    }

    private static List<String> list(String value) {
        final List<String> items = new ArrayList<>();
        Arrays.stream(value.split(",")).map(String::trim).filter(item -> !item.isEmpty()).forEach(items::add);
        return items;
    }
}
