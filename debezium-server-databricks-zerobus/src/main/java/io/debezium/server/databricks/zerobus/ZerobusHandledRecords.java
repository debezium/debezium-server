/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The records that the exactly-once path handled, by source partition, so that an offset commit can tell which of them it
 * covered.
 * <p>
 * Every record the sink handles, whether it sends it, skips it or has no table for it, gets the next sequence number of its
 * source partition. A commit stores, for each partition, the offset of the last record marked as processed, so the last
 * record handled with an equal offset is the last record of the partition that the commit covered. Offsets are compared for
 * equality only, and a commit whose offset is not the one of a record the sink handled, for example of a record that a
 * transformation dropped, covers nothing.
 * <p>
 * It keeps, for each partition, the records of the last two batches that had records of the partition: a commit stores the
 * offset of a record of the batch whose records are being marked, or of the batch before it.
 */
final class ZerobusHandledRecords {

    private final Map<String, Partition> partitions = new ConcurrentHashMap<>();

    private record Handled(long sequence, Map<String, ?> offset) {
    }

    private static final class Partition {
        private final Deque<Handled> records = new ArrayDeque<>();
        private long next;
        private long lastBatchStart;
    }

    /**
     * The id of a source partition: the first 16 hex digits of the SHA-256 of the partition, with its keys sorted.
     */
    static String partitionId(Map<String, ?> sourcePartition) {
        final String canonical = sourcePartition == null ? "{}" : new TreeMap<>(sourcePartition).toString();
        return sha256Hex(canonical).substring(0, 16);
    }

    static String sha256Hex(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    /** @return a new batch, through which the records of one batch are handled */
    Batch batch() {
        return new Batch();
    }

    /**
     * The records of one batch, handled in the order of the batch.
     */
    final class Batch {
        private final Set<String> seen = new HashSet<>();

        /**
         * Handles a record of {@code partition} with source offset {@code offset}.
         *
         * @return the sequence number of the record in its partition
         */
        long handled(String partition, Map<String, ?> offset) {
            final Partition state = partitions.computeIfAbsent(partition, p -> new Partition());
            synchronized (state) {
                final long sequence = state.next++;
                if (seen.add(partition)) {
                    // The first record of the partition in this batch: the batches before the last one are not needed any more.
                    state.records.removeIf(handled -> handled.sequence() < state.lastBatchStart);
                    state.lastBatchStart = sequence;
                }
                state.records.addLast(new Handled(sequence, offset));
                return sequence;
            }
        }
    }

    /**
     * Tells which records of {@code partition} a commit that stored {@code storedOffset} covered, and forgets them.
     *
     * @return the sequence number of the last record covered, or empty if the sink handled no record with that offset
     */
    OptionalLong covered(String partition, Map<String, ?> storedOffset) {
        final Partition state = partitions.get(partition);
        if (state == null || storedOffset == null) {
            return OptionalLong.empty();
        }
        synchronized (state) {
            for (Iterator<Handled> it = state.records.descendingIterator(); it.hasNext();) {
                final Handled handled = it.next();
                if (storedOffset.equals(handled.offset())) {
                    state.records.removeIf(h -> h.sequence() <= handled.sequence());
                    return OptionalLong.of(handled.sequence());
                }
            }
            return OptionalLong.empty();
        }
    }
}
