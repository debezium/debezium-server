/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.eventhubs;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class DynamicPartitionRoutingStrategyTest {

    @ParameterizedTest
    @ValueSource(strings = { "keypartition", "KEYPARTITION", "KeyPartition" })
    public void shouldParseKeyPartitionIgnoringCase(String value) {
        assertThat(DynamicPartitionRoutingStrategy.fromString(value)).isEqualTo(DynamicPartitionRoutingStrategy.KEYPARTITION);
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "key-partition", "keypartitionid", "unknown" })
    public void shouldUseDefaultForUnknownValues(String value) {
        assertThat(DynamicPartitionRoutingStrategy.fromString(value)).isEqualTo(DynamicPartitionRoutingStrategy.DEFAULT);
    }
}
