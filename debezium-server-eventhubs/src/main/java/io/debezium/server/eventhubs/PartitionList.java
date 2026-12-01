/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.eventhubs;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;

/**
 * The partition IDs used to place keys during a poll, in the order returned by Event Hubs. Both their number and
 * their order determine the partition of a key, so they must not be sorted.
 */
class PartitionList {

    private static final Logger LOGGER = LoggerFactory.getLogger(PartitionList.class);

    private List<String> partitionIds = List.of();

    /**
     * Replaces the partition IDs at the start of a poll, and logs a warning if they are not the same as before.
     */
    void update(List<String> latestPartitionIds) {
        if (latestPartitionIds.isEmpty()) {
            throw new DebeziumException("Event Hubs returned no partitions, unable to choose a partition by key");
        }
        if (!partitionIds.isEmpty() && !partitionIds.equals(latestPartitionIds)) {
            LOGGER.warn("Event Hubs partitions changed from {} to {}. Keys may move to other partitions, so events with the same key may be out of order.",
                    partitionIds, latestPartitionIds);
        }
        partitionIds = List.copyOf(latestPartitionIds);
    }

    /**
     * Returns the ID of the partition for the given key.
     */
    String resolve(String partitionKey) {
        return PartitionKeyResolver.resolve(partitionKey, partitionIds);
    }
}
