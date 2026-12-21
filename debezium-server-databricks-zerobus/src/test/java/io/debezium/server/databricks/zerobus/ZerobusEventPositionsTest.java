/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;

/**
 * Tests that the sink reads the position of a change event from its {@code op} and {@code source.sequence} values, in the
 * envelope or in the headers and fields that a flattening transformation adds.
 */
public class ZerobusEventPositionsTest {

    private static final Map<String, ?> PARTITION = Map.of("server", "inventory");
    private static final Map<String, ?> OFFSET = Map.of("lsn", 1L);
    private static final Schema SOURCE = SchemaBuilder.struct()
            .field("sequence", Schema.OPTIONAL_STRING_SCHEMA)
            .field("snapshot", Schema.OPTIONAL_STRING_SCHEMA)
            .build();
    private static final Schema ENVELOPE = SchemaBuilder.struct()
            .field("op", Schema.STRING_SCHEMA)
            .field("source", SOURCE)
            .build();

    private final ZerobusEventPositions positions = positions(Map.of());

    @Test
    @FixFor("debezium/dbz#3266")
    void readsThePositionOfAChangeEventFromItsEnvelope() {
        final Struct value = new Struct(ENVELOPE).put("op", "u").put("source", new Struct(SOURCE).put("sequence", "[\"1\",\"2\"]"));

        assertThat(positions.of(record(value))).contains("u [\"1\",\"2\"]");
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void eventWithoutASequenceHasNoPosition() {
        // A snapshot read, or an event of a connector that does not fill source.sequence
        final Struct value = new Struct(ENVELOPE).put("op", "r").put("source", new Struct(SOURCE).put("snapshot", "true"));

        assertThat(positions.of(record(value))).isEmpty();
        assertThat(positions.of(record(null))).isEmpty();
        assertThat(positions.of(null)).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void readsThePositionOfAFlattenedEventFromItsHeaders() {
        final SourceRecord record = record(flattened(SchemaBuilder.struct().field("id", Schema.INT64_SCHEMA).build()));
        record.headers().addString("__op", "c").addString("__source_sequence", "[\"7\"]");

        assertThat(positions.of(record)).contains("c [\"7\"]");
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void readsThePositionOfAFlattenedEventFromItsFieldsAndWithThePrefixOfTheTransformation() {
        final ZerobusEventPositions withPrefix = positions(Map.of("debezium.transforms", "unwrap",
                "debezium.transforms.unwrap.type", "io.debezium.transforms.ExtractNewRecordState",
                "debezium.transforms.unwrap.add.fields", "op,source.sequence",
                "debezium.transforms.unwrap.add.fields.prefix", "dbz_"));
        final Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT64_SCHEMA)
                .field("dbz_op", Schema.STRING_SCHEMA)
                .field("dbz_source_sequence", Schema.OPTIONAL_STRING_SCHEMA)
                .build();
        final Struct value = new Struct(schema).put("id", 1L).put("dbz_op", "d").put("dbz_source_sequence", "[\"8\"]");

        assertThat(withPrefix.of(record(value))).contains("d [\"8\"]");
        // Without the values, the flattened event has no position
        assertThat(positions.of(record(value))).isEmpty();
    }

    private static Struct flattened(Schema schema) {
        return new Struct(schema).put("id", 1L);
    }

    private static SourceRecord record(Struct value) {
        return new SourceRecord(PARTITION, OFFSET, "inventory.customers", null, null, null, value == null ? null : value.schema(), value);
    }

    private static ZerobusEventPositions positions(Map<String, String> properties) {
        return ZerobusEventPositions.fromConfig(new SmallRyeConfigBuilder().withSources(new PropertiesConfigSource(properties, "test", 100)).build());
    }
}
