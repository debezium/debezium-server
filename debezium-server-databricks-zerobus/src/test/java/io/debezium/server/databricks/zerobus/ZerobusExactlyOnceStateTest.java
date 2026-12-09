/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.DebeziumException;
import io.debezium.doc.FixFor;

/**
 * Tests the exactly-once state log and the helpers the exactly-once path relies on.
 */
class ZerobusExactlyOnceStateTest {

    private static final String TABLE = "main.cdc.customers";
    private static final String P = ZerobusHandledRecords.partitionId(Map.of("server", "a"));
    private static final String Q = ZerobusHandledRecords.partitionId(Map.of("server", "b"));

    @TempDir
    Path dir;

    @Test
    @FixFor("debezium/dbz#3266")
    void keepsTheStreamIdAcrossRuns() {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.streamId()).isEmpty();
            state.saveStreamId("stream-1");
        }
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.streamId()).contains("stream-1");
            assertThat(state.writtenByEarlierVersion()).isFalse();
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void reportsTheRecordsAtOrBelowTheWatermarkAsDeliveredAndDropsTheOthers() {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, P, 0, "a", "b", "c", "d"));
        }
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            // The server committed offsets 0..1: a and b landed, c and d did not.
            assertThat(state.reconcile(Optional.of(1L))).containsOnly(Map.entry(k("a"), 1), Map.entry(k("b"), 1));
            // c and d are sent again with new offsets, so their old entries must not come back.
            state.append(entries(2, P, 0, "c2", "d2"));
        }
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.reconcile(Optional.of(3L)))
                    .containsOnly(Map.entry(k("a"), 1), Map.entry(k("b"), 1), Map.entry(k("c2"), 1), Map.entry(k("d2"), 1));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void reportsNothingDeliveredWhenTheServerCommittedNothing() {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, P, 0, "a", "b"));
            assertThat(state.reconcile(Optional.empty())).isEmpty();
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void countsEntriesThatShareAKey() {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, P, 0, "same", "same", "other"));
            assertThat(state.reconcile(Optional.of(2L))).containsOnly(Map.entry(k("same"), 2), Map.entry(k("other"), 1));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void ignoresALastLineTornByACrash() throws Exception {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, P, 0, "a"));
        }
        Files.writeString(dir.resolve(TABLE + ".log"), "R 1 " + k("b"), StandardCharsets.UTF_8, StandardOpenOption.APPEND);
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.reconcile(Optional.of(5L))).containsOnly(Map.entry(k("a"), 1));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void startsDespiteALineThatIsNotACompleteEntry() throws Exception {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, P, 0, "a"));
        }
        // The log is rewritten whenever a stream is opened, so a torn line is never continued; but if a line is not a
        // complete entry, the start must not fail on it.
        Files.writeString(dir.resolve(TABLE + ".log"), "R 1" + "R 2 " + k("c") + " " + P + "\n", StandardCharsets.UTF_8,
                StandardOpenOption.APPEND);
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.reconcile(Optional.of(5L))).containsOnly(Map.entry(k("a"), 1));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void namesTheLogAfterTheTableWithUnsafeCharactersEncoded() {
        assertThat(ZerobusExactlyOnceState.fileName("main.cdc.customers")).isEqualTo("main.cdc.customers.log");
        assertThat(ZerobusExactlyOnceState.fileName("main.cdc.a/b c")).isEqualTo("main.cdc.a%2Fb%20c.log");
        assertThat(ZerobusExactlyOnceState.fileName("main.cdc.café")).isEqualTo("main.cdc.caf%C3%A9.log");
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void keepsAtMostTheRetainedRecordsAndCountsTheEntriesItDrops() throws Exception {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 3)) {
            state.saveStreamId("stream-1");
            // No commit covered a and b, so the source may still replay their records.
            assertThat(state.append(entries(0, P, 0, "a", "b", "c", "d", "e"))).isEqualTo(2);
            assertThat(state.oldestOffset()).contains(2L);
            assertThat(state.reconcile(Optional.of(4L))).containsOnlyKeys(k("c"), k("d"), k("e"));
        }
        assertThat(Files.readAllLines(dir.resolve(TABLE + ".log"))).containsExactly("V 2", "S stream-1",
                "R 2 " + k("c") + " " + P, "R 3 " + k("d") + " " + P, "R 4 " + k("e") + " " + P);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void dropsTheEntriesThatACommitCoveredAlsoForTheNextRun() {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, P, 10, "a", "b", "c", "d"));
            // The commit covered the records of P up to the one with sequence number 11, that is a and b.
            state.committed(P, 11);
            assertThat(state.size()).isEqualTo(2);
            assertThat(state.oldestOffset()).contains(2L);
        }
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.reconcile(Optional.of(3L))).containsOnlyKeys(k("c"), k("d"));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void aCommitDropsOnlyTheEntriesOfItsPartition() {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(List.of(entry(0, "p0", P, 0), entry(1, "q0", Q, 0), entry(2, "p1", P, 1), entry(3, "q1", Q, 1)));
            state.committed(P, 1);
            assertThat(state.size()).isEqualTo(2);
            // Sequence numbers count per partition: Q's first record is covered on its own.
            state.committed(Q, 0);
        }
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.reconcile(Optional.of(3L))).containsOnlyKeys(k("q1"));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void anEntryOfAnEarlierRunIsCoveredByTheCommitOfItsReplayedRecord() {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, P, 0, "a", "b", "c"));
        }
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.reconcile(Optional.of(2L))).containsOnlyKeys(k("a"), k("b"), k("c"));
            // The source resumed after a, and replayed b as the record with sequence number 0 of this run.
            state.replayed(k("b"), 0);
            // A commit that covers nothing replayed in this run does not touch the entries of the earlier run.
            state.committed(P, -1);
            assertThat(state.size()).isEqualTo(3);
            // b is covered; a was logged before it and was not replayed, so the source will not replay it any more.
            state.committed(P, 0);
            assertThat(state.size()).isEqualTo(1);
        }
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.reconcile(Optional.of(2L))).containsOnlyKeys(k("c"));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void keepsOnlyTheStreamIdOfALogWrittenByAnEarlierVersion() throws Exception {
        // The earlier version wrote no version line, and keyed the records by their source offset.
        Files.writeString(dir.resolve(TABLE + ".log"), "S stream-1\nR 0 " + k("a") + "\n", StandardCharsets.UTF_8);
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.writtenByEarlierVersion()).isTrue();
            assertThat(state.streamId()).contains("stream-1");
            assertThat(state.reconcile(Optional.of(0L))).isEmpty();
        }
        assertThat(Files.readAllLines(dir.resolve(TABLE + ".log"))).containsExactly("V 2", "S stream-1");
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void refusesALogWrittenByALaterVersion() throws Exception {
        Files.writeString(dir.resolve(TABLE + ".log"), "V 3\nS stream-1\n", StandardCharsets.UTF_8);
        assertThatThrownBy(() -> ZerobusExactlyOnceState.open(dir, TABLE, 100))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("later version");
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void recognizesAStreamStillHeldByAnEarlierSession() {
        assertThat(ZerobusChangeConsumer.isHeldByEarlierSession(new RuntimeException("wrapped", new RuntimeException(
                "Persistent stream x is already open on this server; retry after the previous session closes. Error Code: 14006"))))
                .isTrue();
        assertThat(ZerobusChangeConsumer.isHeldByEarlierSession(new RuntimeException("Stream is closed"))).isFalse();
    }

    private static List<ZerobusExactlyOnceState.Entry> entries(long firstOffset, String partition, long firstSequence, String... keys) {
        final ZerobusExactlyOnceState.Entry[] entries = new ZerobusExactlyOnceState.Entry[keys.length];
        for (int i = 0; i < keys.length; i++) {
            entries[i] = entry(firstOffset + i, keys[i], partition, firstSequence + i);
        }
        return List.of(entries);
    }

    private static ZerobusExactlyOnceState.Entry entry(long offset, String key, String partition, long sequence) {
        return new ZerobusExactlyOnceState.Entry(offset, k(key), partition, sequence);
    }

    /** A key, as the sink computes them from event positions: 64 hex characters. */
    private static String k(String name) {
        return ZerobusHandledRecords.sha256Hex(name);
    }
}
