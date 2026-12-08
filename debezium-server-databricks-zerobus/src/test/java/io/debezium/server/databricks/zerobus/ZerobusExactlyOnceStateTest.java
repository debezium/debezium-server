/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.doc.FixFor;
import io.debezium.runtime.BatchEvent;

/**
 * Tests the exactly-once state log and the helpers the exactly-once path relies on.
 */
class ZerobusExactlyOnceStateTest {

    private static final String TABLE = "main.cdc.customers";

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
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void reportsTheRecordsAtOrBelowTheWatermarkAsDeliveredAndDropsTheOthers() {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, "a", "b", "c", "d"), 0, Long.MAX_VALUE);
        }
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            // The server committed offsets 0..1: a and b landed, c and d did not.
            assertThat(state.reconcile(Optional.of(1L))).containsOnly(Map.entry(k("a"), 1), Map.entry(k("b"), 1));
            // c and d are sent again with new offsets, so their old entries must not come back.
            state.append(entries(2, "c2", "d2"), 0, Long.MAX_VALUE);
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
            state.append(entries(0, "a", "b"), 0, Long.MAX_VALUE);
            assertThat(state.reconcile(Optional.empty())).isEmpty();
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void countsRecordsThatShareASourceKey() {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, "same", "same", "other"), 0, Long.MAX_VALUE);
            assertThat(state.reconcile(Optional.of(2L))).containsOnly(Map.entry(k("same"), 2), Map.entry(k("other"), 1));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void ignoresALastLineTornByACrash() throws Exception {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, "a"), 0, Long.MAX_VALUE);
        }
        Files.writeString(dir.resolve(TABLE + ".log"), "R 1", StandardCharsets.UTF_8, StandardOpenOption.APPEND);
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            assertThat(state.reconcile(Optional.of(5L))).containsOnly(Map.entry(k("a"), 1));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void startsDespiteALineThatIsNotACompleteEntry() throws Exception {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 100)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, "a"), 0, Long.MAX_VALUE);
        }
        // The log is rewritten whenever a stream is opened, so a torn line is never continued; but if a line is not a
        // complete entry, the start must not fail on it.
        Files.writeString(dir.resolve(TABLE + ".log"), "R 1" + "R 2 " + k("c") + "\n", StandardCharsets.UTF_8, StandardOpenOption.APPEND);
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
    void keepsOnlyTheMostRecentRecordsWhenTheLogGrows() throws Exception {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 3)) {
            state.saveStreamId("stream-1");
            state.append(entries(0, "a", "b", "c", "d", "e"), 0, Long.MAX_VALUE);
        }
        assertThat(Files.readAllLines(dir.resolve(TABLE + ".log"))).containsExactly("S stream-1", "R 2 " + k("c"), "R 3 " + k("d"), "R 4 " + k("e"));
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 3)) {
            assertThat(state.streamId()).contains("stream-1");
            assertThat(state.reconcile(Optional.of(4L))).containsOnlyKeys(k("c"), k("d"), k("e"));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void countsTheDroppedEntriesWhoseOffsetsMayNotBeCommitted() throws Exception {
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 3)) {
            state.saveStreamId("stream-1");
            assertThat(state.append(entries(0, "a", "b", "c"), 100, 50)).isZero();
            // a and b were appended before the time since which offsets may not be committed.
            assertThat(state.append(entries(3, "d", "e"), 200, 150)).isZero();
            // c is old enough, d is not.
            assertThat(state.append(entries(5, "f", "g"), 300, 150)).isEqualTo(1);
            assertThat(state.oldestOffset()).contains(4L);
        }
        // The entries read from the log were appended by an earlier run, so dropping them is not counted.
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(dir, TABLE, 3)) {
            assertThat(state.append(entries(7, "h", "i", "j"), 400, Long.MIN_VALUE + 1)).isZero();
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void sourceKeyIdentifiesAStreamingPositionAndSkipsSnapshotRecords() {
        final BatchEvent streaming = event(Map.of("lsn", 100L, "txId", 7L));
        assertThat(ZerobusChangeConsumer.sourceKey(streaming)).hasSize(64)
                .isEqualTo(ZerobusChangeConsumer.sourceKey(event(Map.of("txId", 7L, "lsn", 100L))))
                .isNotEqualTo(ZerobusChangeConsumer.sourceKey(event(Map.of("lsn", 101L, "txId", 7L))));

        assertThat(ZerobusChangeConsumer.sourceKey(event(Map.of("lsn", 100L, "snapshot", "INITIAL")))).isNull();
        assertThat(ZerobusChangeConsumer.sourceKey(event(Map.of("file", "binlog.1", "snapshot", true)))).isNull();
        assertThat(ZerobusChangeConsumer.sourceKey(event(Map.of("file", "binlog.1", "snapshot", false)))).isNotNull();
        // Oracle LogMiner: the resume SCN in "scn" changes when a record is read again; commit_scn, txId and txSeq do not.
        final Map<String, Object> oracle = Map.of("commit_scn", "2995535:1:07001300bc010000", "scn", "2995535", "snapshot_scn", "2994249",
                "txId", "04001500b1010000", "txSeq", 1);
        final Map<String, Object> oracleResumedElsewhere = new java.util.HashMap<>(oracle);
        oracleResumedElsewhere.put("scn", "2995460");
        final Map<String, Object> oracleNextInTransaction = new java.util.HashMap<>(oracle);
        oracleNextInTransaction.put("txSeq", 2);
        assertThat(ZerobusChangeConsumer.sourceKey(event(oracle))).isEqualTo(ZerobusChangeConsumer.sourceKey(event(oracleResumedElsewhere)))
                .isNotEqualTo(ZerobusChangeConsumer.sourceKey(event(oracleNextInTransaction)));
        // Without the Oracle keys, "scn" is part of the identity like any other key.
        assertThat(ZerobusChangeConsumer.sourceKey(event(Map.of("scn", "1")))).isNotEqualTo(ZerobusChangeConsumer.sourceKey(event(Map.of("scn", "2"))));

        // MongoDB marks the offsets of its initial snapshot with "initsync".
        assertThat(ZerobusChangeConsumer.sourceKey(event(Map.of("sec", 1700000000, "ord", 1, "initsync", true)))).isNull();
        assertThat(ZerobusChangeConsumer.sourceKey(event(Map.of("sec", 1700000000, "ord", 1)))).isNotNull();
        // An incremental snapshot sends a whole chunk with one offset, so its records are not matched by position.
        assertThat(ZerobusChangeConsumer.sourceKey(event(Map.of("lsn", 100L, "incremental_snapshot_correlation_id", "c1",
                "incremental_snapshot_collections", "[]")))).isNull();
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void sourceKeyTellsApartTheRecordsOfAnOpenLogReplicatorTransaction() {
        // OpenLogReplicator: every record of a transaction has the transaction's SCN in "scn", an empty commit_scn and no
        // txSeq; only scn_idx tells them apart.
        final Map<String, Object> first = new java.util.HashMap<>();
        first.put("commit_scn", null);
        first.put("scn", "2995535");
        first.put("scn_idx", 1L);
        first.put("txId", "04001500b1010000");
        final Map<String, Object> second = new java.util.HashMap<>(first);
        second.put("scn_idx", 2L);
        final Map<String, Object> nextTransaction = new java.util.HashMap<>(first);
        nextTransaction.put("scn", "2995600");
        assertThat(ZerobusChangeConsumer.sourceKey(event(first)))
                .isEqualTo(ZerobusChangeConsumer.sourceKey(event(new java.util.HashMap<>(first))))
                .isNotEqualTo(ZerobusChangeConsumer.sourceKey(event(second)))
                .isNotEqualTo(ZerobusChangeConsumer.sourceKey(event(nextTransaction)));
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void recognizesAStreamStillHeldByAnEarlierSession() {
        assertThat(ZerobusChangeConsumer.isHeldByEarlierSession(new RuntimeException("wrapped", new RuntimeException(
                "Persistent stream x is already open on this server; retry after the previous session closes. Error Code: 14006"))))
                .isTrue();
        assertThat(ZerobusChangeConsumer.isHeldByEarlierSession(new RuntimeException("Stream is closed"))).isFalse();
    }

    private static List<ZerobusExactlyOnceState.Entry> entries(long firstOffset, String... keys) {
        final ZerobusExactlyOnceState.Entry[] entries = new ZerobusExactlyOnceState.Entry[keys.length];
        for (int i = 0; i < keys.length; i++) {
            entries[i] = new ZerobusExactlyOnceState.Entry(firstOffset + i, k(keys[i]));
        }
        return List.of(entries);
    }

    /** A source key, as {@link ZerobusChangeConsumer#sourceKey} computes them: 64 hex characters. */
    private static String k(String name) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(name.getBytes(StandardCharsets.UTF_8)));
        }
        catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static BatchEvent event(Map<String, ?> offset) {
        final BatchEvent event = mock(BatchEvent.class);
        when(event.record()).thenReturn(new SourceRecord(Map.of("server", "inventory"), offset, "topic", null, null));
        return event;
    }
}
