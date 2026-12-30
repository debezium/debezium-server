/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;

class ZerobusHandledRecordsTest {

    private static final String P = ZerobusHandledRecords.partitionId(Map.of("server", "a"));
    private static final String Q = ZerobusHandledRecords.partitionId(Map.of("server", "b"));

    @Test
    @FixFor("debezium/dbz#3266")
    void aCommitCoversTheRecordsUpToTheLastOneWithTheStoredOffset() {
        final ZerobusHandledRecords records = new ZerobusHandledRecords();
        final ZerobusHandledRecords.Batch batch = records.batch();
        assertThat(batch.handled(P, offset(1))).isZero();
        assertThat(batch.handled(P, offset(2))).isEqualTo(1);
        // A delete and its tombstone have the same offset.
        assertThat(batch.handled(P, offset(2))).isEqualTo(2);
        assertThat(batch.handled(P, offset(3))).isEqualTo(3);

        assertThat(records.covered(P, offset(2))).hasValue(2);
        // The covered records are forgotten, the others are not.
        assertThat(records.covered(P, offset(1))).isEmpty();
        assertThat(records.covered(P, offset(3))).hasValue(3);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void aCommitOfAnOffsetItDidNotHandleCoversNothing() {
        final ZerobusHandledRecords records = new ZerobusHandledRecords();
        records.batch().handled(P, offset(1));

        // For example, the offset of a record that a transformation dropped.
        assertThat(records.covered(P, offset(7))).isEmpty();
        assertThat(records.covered(Q, offset(1))).isEmpty();
        assertThat(records.covered(P, offset(1))).hasValue(0);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void numbersTheRecordsOfEachPartitionOnTheirOwn() {
        final ZerobusHandledRecords records = new ZerobusHandledRecords();
        final ZerobusHandledRecords.Batch batch = records.batch();
        assertThat(batch.handled(P, offset(1))).isZero();
        assertThat(batch.handled(Q, offset(1))).isZero();
        assertThat(batch.handled(P, offset(2))).isEqualTo(1);

        assertThat(records.covered(Q, offset(1))).hasValue(0);
        assertThat(records.covered(P, offset(2))).hasValue(1);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void keepsTheRecordsOfTheLastTwoBatchesOfAPartition() {
        final ZerobusHandledRecords records = new ZerobusHandledRecords();
        records.batch().handled(P, offset(1));
        records.batch().handled(P, offset(2));
        // A batch without records of P does not count.
        records.batch().handled(Q, offset(9));
        records.batch().handled(P, offset(3));

        assertThat(records.covered(P, offset(1))).isEmpty();
        assertThat(records.covered(P, offset(2))).hasValue(1);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void identifiesAPartitionByItsContent() {
        final Map<String, Object> reordered = new LinkedHashMap<>();
        reordered.put("database", "inventory");
        reordered.put("server", "a");
        final Map<String, Object> sorted = new LinkedHashMap<>();
        sorted.put("server", "a");
        sorted.put("database", "inventory");

        assertThat(ZerobusHandledRecords.partitionId(reordered)).hasSize(16).isEqualTo(ZerobusHandledRecords.partitionId(sorted))
                .isNotEqualTo(ZerobusHandledRecords.partitionId(Map.of("server", "a")));
        assertThat(ZerobusHandledRecords.partitionId(null)).isEqualTo(ZerobusHandledRecords.partitionId(Map.of()));
    }

    private static Map<String, ?> offset(long lsn) {
        return Map.of("lsn", lsn);
    }
}
