/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.eventhubs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;

import org.jboss.logmanager.LogContext;
import org.jboss.logmanager.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;

public class PartitionListTest {

    // This module logs through JBoss LogManager, which LogInterceptor doesn't support.
    private final Logger logger = LogContext.getLogContext().getLogger(PartitionList.class.getName());
    private final WarningHandler warnings = new WarningHandler();
    private final PartitionList partitionList = new PartitionList();

    @BeforeEach
    void captureWarnings() {
        logger.addHandler(warnings);
    }

    @AfterEach
    void stopCapturingWarnings() {
        logger.removeHandler(warnings);
    }

    @Test
    public void shouldNotWarnWhenPartitionsStayTheSame() {
        partitionList.update(List.of("0", "1", "2", "3"));
        partitionList.update(List.of("0", "1", "2", "3"));

        assertThat(warnings.count).isZero();
        assertThat(partitionList.resolve("key-1")).isEqualTo("2");
    }

    @Test
    public void shouldWarnAndUseNewPartitionsWhenCountChanges() {
        partitionList.update(List.of("0", "1", "2", "3"));
        assertThat(partitionList.resolve("key-2")).isEqualTo("1");

        partitionList.update(List.of("0", "1", "2", "3", "4", "5", "6"));

        assertThat(warnings.count).isEqualTo(1);
        assertThat(partitionList.resolve("key-2")).isEqualTo("6");
    }

    @Test
    public void shouldWarnAndKeepNewOrderWhenOrderChanges() {
        partitionList.update(List.of("0", "1", "2", "3"));
        assertThat(partitionList.resolve("key-1")).isEqualTo("2");

        partitionList.update(List.of("3", "2", "1", "0"));

        assertThat(warnings.count).isEqualTo(1);
        assertThat(partitionList.resolve("key-1")).isEqualTo("1");
    }

    @Test
    public void shouldKeepUsingSamePartitionsUntilNextUpdate() {
        final List<String> partitionIds = new ArrayList<>(List.of("0", "1", "2", "3"));
        partitionList.update(partitionIds);

        partitionIds.addAll(List.of("4", "5", "6"));

        assertThat(partitionList.resolve("key-2")).isEqualTo("1");
    }

    @Test
    public void shouldRejectEmptyPartitions() {
        assertThatThrownBy(() -> partitionList.update(List.of()))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("no partitions");
    }

    private static class WarningHandler extends Handler {

        private int count;

        @Override
        public void publish(LogRecord record) {
            if (record.getLevel().intValue() == Level.WARNING.intValue()) {
                count++;
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    }
}
