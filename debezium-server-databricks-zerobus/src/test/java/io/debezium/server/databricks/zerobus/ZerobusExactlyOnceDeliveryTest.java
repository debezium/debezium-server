/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.eclipse.microprofile.config.Config;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.databricks.zerobus.ZerobusException;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.doc.FixFor;
import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;
import io.debezium.server.databricks.zerobus.metrics.ZerobusSinkMetrics;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;

/**
 * Tests exactly-once delivery against a fake Zerobus server, which commits a stream's records only when the stream is
 * flushed, and which can lose the records a client sent but did not flush, as happens when the client crashes.
 * <p>
 * A restart is a new consumer on the same state directory and the same server, fed the events after the Debezium
 * offset that was stored, which can be behind what the sink delivered.
 */
class ZerobusExactlyOnceDeliveryTest {

    private static final String TABLE = "main.cdc.customers";
    private static final Map<String, ?> PARTITION = Map.of("server", "inventory");

    @TempDir
    Path stateDir;

    private final Map<String, FakeTable> server = new HashMap<>();

    @Test
    @FixFor("debezium/dbz#3266")
    void skipsTheReplayedRecordsThatTheServerAlreadyCommitted() throws Exception {
        final TestConsumer first = consumer("typed", "json");
        first.handle(events(typed(0, 1, 2)));
        first.handle(events(typed(3, 4, 5)));
        first.close();

        // The Debezium offset was stored after event 2 only, so the source replays from event 3.
        final TestConsumer second = consumer("typed", "json");
        second.handle(events(typed(3, 4, 5, 6, 7)));

        assertThat(table().committedIds()).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L);
        assertThat(table().created).isEqualTo(1);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void reportsTheReplayedRecordsWrittenAgainBecauseTheStateNoLongerKeptThem() throws Exception {
        final TestConsumer first = consumer("typed", "json", 2);
        first.handle(events(typed(0, 1, 2, 3)));
        first.close();

        // The Debezium offset was stored before event 0, but the state keeps only the entries of events 2 and 3.
        final TestConsumer second = consumer("typed", "json", 2);
        second.handle(events(typed(0, 1, 2, 3, 4)));

        assertThat(table().committedIds()).containsExactly(0L, 1L, 2L, 3L, 0L, 1L, 4L);
        assertThat(second.writtenAgain).containsExactly(Map.entry(TABLE, 2L));
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void doesNotReportNewRecordsAsWrittenAgain() throws Exception {
        final TestConsumer first = consumer("typed", "json", 2);
        first.handle(events(typed(0, 1, 2, 3)));
        first.close();

        // The Debezium offset was stored after event 3, so the source replays nothing.
        final TestConsumer second = consumer("typed", "json", 2);
        second.handle(events(typed(4, 5, 6)));

        assertThat(table().committedIds()).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L);
        assertThat(second.writtenAgain).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void reportsTheEntriesDroppedBeforeACommitCoveredThem() throws Exception {
        final TestConsumer consumer = consumer("typed", "json", 2);
        // No commit covered event 0 when the state dropped its entry, so a crash could make the sink write it again.
        consumer.handle(events(typed(0, 1, 2)));
        assertThat(consumer.droppedUncommitted).containsExactly(Map.entry(TABLE, 1L));

        // Once a commit covered the records, their entries are dropped, and the next records fit.
        consumer.offsetsCommitted(committed(Map.of(PARTITION, offset(2))));
        consumer.handle(events(typed(3, 4)));
        assertThat(consumer.droppedUncommitted).containsExactly(Map.entry(TABLE, 1L));
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void sendsAgainTheRecordsThatWereLostBeforeTheServerCommittedThem() throws Exception {
        final TestConsumer first = consumer("typed", "json");
        first.handle(events(typed(0, 1, 2)));
        // A crash after the records of the next batch were sent, but before the server committed all of them.
        table().commitOnlyTheFirstOnNextFlush(2);
        assertThatThrownBy(() -> first.handle(events(typed(3, 4, 5)))).isInstanceOf(DebeziumException.class);

        final TestConsumer second = consumer("typed", "json");
        second.handle(events(typed(3, 4, 5, 6)));

        assertThat(table().committedIds()).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void skipsADeleteAndItsTombstoneOnlyAsFarAsTheServerCommittedThem() throws Exception {
        final TestConsumer first = consumer("envelope", "json");
        first.handle(events(create(0), delete(1), tombstone(1)));
        // The server commits the create and the delete of the next batch, and loses its tombstone.
        table().commitOnlyTheFirstOnNextFlush(2);
        assertThatThrownBy(() -> first.handle(events(create(2), delete(3), tombstone(3)))).isInstanceOf(DebeziumException.class);

        final TestConsumer second = consumer("envelope", "json");
        second.handle(events(create(2), delete(3), tombstone(3), create(4)));

        assertThat(table().committedOperations())
                .containsExactly("0:create", "1:delete", "1:tombstone", "2:create", "3:delete", "3:tombstone", "4:create");
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void skipsAReplayedTombstoneByThePositionOfItsDelete() throws Exception {
        final TestConsumer first = consumer("envelope", "json");
        first.handle(events(create(0), delete(1), tombstone(1)));
        first.close();

        // The source sends the delete and its tombstone again after a restart; the tombstone has no source.sequence.
        final TestConsumer second = consumer("envelope", "json");
        second.handle(events(delete(1), tombstone(1), create(2)));

        assertThat(table().committedOperations()).containsExactly("0:create", "1:delete", "1:tombstone", "2:create");
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void writesProtobufEnvelopesExactlyOnce() throws Exception {
        final TestConsumer first = consumer("envelope", "protobuf");
        first.handle(events(create(0), create(1)));
        first.close();

        final TestConsumer second = consumer("envelope", "protobuf");
        second.handle(events(create(1), create(2)));

        assertThat(table().committed).hasSize(3).allSatisfy(record -> assertThat(record).isInstanceOf(byte[].class));
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void savesTheStreamIdBeforeTheFirstRecordIsSent() throws Exception {
        final TestConsumer first = consumer("typed", "json");
        table().failIngestion = true;
        assertThatThrownBy(() -> first.handle(events(typed(0)))).isInstanceOf(DebeziumException.class);
        table().failIngestion = false;

        final TestConsumer second = consumer("typed", "json");
        second.handle(events(typed(0)));

        // The second run resumed the stream the first one created instead of creating another one.
        assertThat(table().created).isEqualTo(1);
        assertThat(table().committedIds()).containsExactly(0L);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void retriesTheResumeWhileTheServerStillHoldsTheStream() throws Exception {
        consumer("typed", "json").handle(events(typed(0)));
        table().heldResumes.set(2);

        final TestConsumer second = consumer("typed", "json");
        second.handle(events(typed(1)));

        assertThat(table().heldResumes.get()).isZero();
        assertThat(table().committedIds()).containsExactly(0L, 1L);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void stopsWhenTheResumeKeepsFailingForAnotherReason() throws Exception {
        consumer("typed", "json").handle(events(typed(0)));
        table().resumeError = new RuntimeException("Stream not found");

        assertThatThrownBy(() -> consumer("typed", "json").handle(events(typed(1))))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("Could not resume");
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void failsWhenTheStreamAssignsAnUnexpectedOffset() throws Exception {
        final TestConsumer consumer = consumer("typed", "json");
        consumer.handle(events(typed(0)));
        table().offsetSkew = 1;

        assertThatThrownBy(() -> consumer.handle(events(typed(1))))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("Failed to ingest");
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void writesTheRecordsWithoutAnEventPositionAtLeastOnce() throws Exception {
        final TestConsumer first = consumer("typed", "json");
        first.handle(events(event(0, "{\"id\":0}", Map.of("lsn", 0L, "snapshot", "true"), null)));
        first.close();

        final TestConsumer second = consumer("typed", "json");
        second.handle(events(event(0, "{\"id\":0}", Map.of("lsn", 0L, "snapshot", "true"), null)));

        // A snapshot record has no event position, so a restarted snapshot is written again.
        assertThat(table().committedIds()).containsExactly(0L, 0L);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void skipsNoUnsentRecordOfATransactionReplayedFromTheMiddle() throws Exception {
        // OpenLogReplicator-like: the ten changes of a transaction share the transaction's SCN, and only their index within
        // the transaction tells them apart, in the offset and in the event position.
        final TestConsumer first = consumer("typed", "json");
        first.handle(events(transaction(0, 1, 2, 3, 4)));
        // A crash after the next batch was sent, but before the server committed more than two of its changes.
        table().commitOnlyTheFirstOnNextFlush(2);
        assertThatThrownBy(() -> first.handle(events(transaction(5, 6, 7, 8, 9)))).isInstanceOf(DebeziumException.class);

        // The engine had stored the offset of change 2, in the middle of the transaction, but the sink stopped before it
        // learned it, so the state still has the entries of changes 0 to 6. The source resumes after change 2: 3 to 6 are in
        // the table, 7 to 9 never landed.
        final TestConsumer second = consumer("typed", "json");
        second.handle(events(transaction(3, 4, 5, 6, 7, 8, 9)));

        assertThat(table().committedIds()).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void dropsTheEntriesThatACommitCovered() throws Exception {
        final TestConsumer first = consumer("typed", "json");
        // The last record of the batch has no event position and is not logged, but a commit of its offset covers the others.
        first.handle(events(event(0, "{\"id\":0}", offset(0), position(0)), event(1, "{\"id\":1}", offset(1), position(1)),
                event(2, "{\"id\":2}", offset(2), null)));
        first.offsetsCommitted(committed(Map.of(PARTITION, offset(2))));
        first.handle(events(typed(3, 4)));
        // A commit of another partition, or of an offset the sink did not handle, covers nothing.
        first.offsetsCommitted(committed(Map.of(Map.of("server", "other"), offset(4), PARTITION, offset(99))));
        first.close();

        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(stateDir, TABLE, 100)) {
            assertThat(state.reconcile(Optional.of(10L))).containsOnlyKeys(key(3), key(4));
        }
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void resumesTheStreamOfAStateWrittenByAnEarlierVersionAndWritesItsReplayedRecordsAgain() throws Exception {
        final TestConsumer first = consumer("typed", "json");
        first.handle(events(typed(0, 1)));
        first.close();
        // The earlier version had no version line, and keyed its records by their source offset.
        Files.writeString(stateDir.resolve(TABLE + ".log"), "S " + table().streamId + "\nR 1 " + "0".repeat(64) + "\n");

        final TestConsumer second = consumer("typed", "json");
        second.handle(events(typed(1, 2)));

        assertThat(table().created).isEqualTo(1);
        assertThat(table().committedIds()).containsExactly(0L, 1L, 1L, 2L);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void countsTheStreamingRecordsWrittenWithoutAnEventPosition() throws Exception {
        final TestConsumer consumer = consumer("typed", "json");
        consumer.handle(events(change(0, "c", position(0)), change(1, "u", null), change(2, "r", null), change(3, "d", null)));

        // The snapshot read (op r) is not counted.
        assertThat(consumer.metricsRecordsWithoutEventPosition()).isEqualTo(2);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void twoTasksWriteOneTableExactlyOnce() throws Exception {
        final Map<String, ?> a = Map.of("server", "a");
        final Map<String, ?> b = Map.of("server", "b");
        table().slowIngestion = true;
        final TestConsumer first = consumer("typed", "json");
        runTasks(first, batches(a, 0, 100), batches(b, 1000, 1050));
        // One commit stored the offsets of both tasks, and the tasks went on.
        first.offsetsCommitted(committed(Map.of(a, offset(99), b, offset(1049))));
        runTasks(first, batches(a, 100, 200), batches(b, 1050, 1200));
        first.close();
        try (ZerobusExactlyOnceState state = ZerobusExactlyOnceState.open(stateDir, TABLE, 100_000)) {
            // Records 100 to 199 of a and 1050 to 1199 of b may be replayed.
            assertThat(state.size()).isEqualTo(250);
        }

        // Each task resumes after its own stored offset.
        final TestConsumer second = consumer("typed", "json");
        runTasks(second, batches(a, 100, 250), batches(b, 1050, 1250));

        final List<Long> expected = new ArrayList<>();
        LongStream.range(0, 250).forEach(expected::add);
        LongStream.range(1000, 1250).forEach(expected::add);
        assertThat(table().committedIds()).hasSize(expected.size()).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void doesNotReportTheNewRecordsOfOneTaskAsWrittenAgainWhenAnotherTaskReplays() throws Exception {
        final Map<String, ?> a = Map.of("server", "a");
        final Map<String, ?> b = Map.of("server", "b");
        final TestConsumer first = consumer("typed", "json");
        for (CapturingEvents<BatchEvent> batch : batches(a, 0, 100)) {
            first.handle(batch);
        }
        for (CapturingEvents<BatchEvent> batch : batches(b, 1000, 1100)) {
            first.handle(batch);
        }
        first.close();

        // No offset was stored: task a replays its records, then sends new ones, before task b replays its own.
        final TestConsumer second = consumer("typed", "json");
        for (CapturingEvents<BatchEvent> batch : batches(a, 0, 150)) {
            second.handle(batch);
        }
        for (CapturingEvents<BatchEvent> batch : batches(b, 1000, 1100)) {
            second.handle(batch);
        }

        assertThat(table().committedIds()).hasSize(250).doesNotHaveDuplicates();
        assertThat(second.writtenAgain).isEmpty();
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void requiresAFlatteningTransformationToKeepThePositionOfTheEvents() {
        final Map<String, String> unwrap = Map.of("debezium.transforms", "unwrap,route",
                "debezium.transforms.unwrap.type", "io.debezium.transforms.ExtractNewRecordState",
                "debezium.transforms.route.type", "org.apache.kafka.connect.transforms.RegexRouter");
        assertThatThrownBy(() -> ZerobusEventPositions.fromConfig(config(unwrap)))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("debezium.transforms.unwrap.add.headers");
        final Map<String, String> withoutSequence = new HashMap<>(unwrap);
        withoutSequence.put("debezium.transforms.unwrap.add.headers", "op");
        assertThatThrownBy(() -> ZerobusEventPositions.fromConfig(config(withoutSequence))).isInstanceOf(DebeziumException.class);

        final Map<String, String> withHeaders = new HashMap<>(unwrap);
        withHeaders.put("debezium.transforms.unwrap.add.headers", "op, source.sequence");
        ZerobusEventPositions.fromConfig(config(withHeaders));
        final Map<String, String> withFields = new HashMap<>(unwrap);
        withFields.put("debezium.transforms.unwrap.add.fields", "op,source.sequence,source.ts_ms");
        ZerobusEventPositions.fromConfig(config(withFields));
        ZerobusEventPositions.fromConfig(config(Map.of()));
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void requiresAStateDirectory() {
        assertThatThrownBy(() -> new ZerobusChangeConsumerConfig(baseConfig("typed", "json")
                .with("delivery.guarantee", "exactly-once").build()))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("exactly.once.state.dir");
    }

    @Test
    @FixFor("debezium/dbz#3266")
    void rejectsAnUnknownDeliveryGuarantee() {
        assertThatThrownBy(() -> new ZerobusChangeConsumerConfig(baseConfig("typed", "json")
                .with("delivery.guarantee", "at-most-once").build()))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("at-most-once");
    }

    // --- the fake server -----------------------------------------------------

    /** One table on the fake server, with its single persistent stream. */
    private static final class FakeTable {
        String streamId;
        int created;
        final List<Object> committed = new ArrayList<>();
        final List<Object> pending = new ArrayList<>();
        // When set, the next flush commits only this many of the records sent since the last flush, and fails.
        Integer commitOnFlush;
        boolean failIngestion;
        volatile boolean slowIngestion;
        long offsetSkew;
        final AtomicInteger heldResumes = new AtomicInteger();
        RuntimeException resumeError;

        void commitOnlyTheFirstOnNextFlush(int count) {
            commitOnFlush = count;
        }

        Optional<Long> watermark() {
            return committed.isEmpty() ? Optional.empty() : Optional.of((long) committed.size() - 1);
        }

        List<Long> committedIds() {
            final List<Long> ids = new ArrayList<>();
            for (Object record : committed) {
                final String json = (String) record;
                ids.add(Long.parseLong(json.replaceAll(".*\"id\":(\\d+).*", "$1")));
            }
            return ids;
        }

        List<String> committedOperations() {
            final List<String> operations = new ArrayList<>();
            for (Object record : committed) {
                final String json = (String) record;
                operations.add(json.replaceAll(".*\\\\\"id\\\\\":(\\d+).*", "$1") + ":" + json.replaceAll(".*\"operation\":\"(\\w+)\".*", "$1"));
            }
            return operations;
        }
    }

    private FakeTable table() {
        return server.computeIfAbsent(TABLE, t -> new FakeTable());
    }

    private static final class FakeStream<P> extends ZerobusPersistentStreamHandle<P> {
        private final FakeTable table;
        private final Optional<Long> watermark;

        FakeStream(FakeTable table) {
            this.table = table;
            this.watermark = table.watermark();
            // A new session starts from what the server committed: whatever an earlier client did not flush is gone.
            table.pending.clear();
        }

        @Override
        String streamId() {
            return table.streamId;
        }

        @Override
        Optional<Long> resumeWatermark() {
            return watermark;
        }

        @Override
        public long ingest(P payload) throws ZerobusException {
            if (table.slowIngestion) {
                // Lets another task's thread run, so that two tasks that write to the table interleave if the sink lets them.
                try {
                    Thread.sleep(1);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            synchronized (table) {
                if (table.failIngestion) {
                    throw new ZerobusException("ingestion failed");
                }
                table.pending.add(payload);
                return table.committed.size() + table.pending.size() - 1 + table.offsetSkew;
            }
        }

        @Override
        public void waitForOffset(long offset) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void flush() throws ZerobusException {
            synchronized (table) {
                flushPending();
            }
        }

        private void flushPending() throws ZerobusException {
            if (table.commitOnFlush != null) {
                table.committed.addAll(table.pending.subList(0, Math.min(table.commitOnFlush, table.pending.size())));
                table.pending.clear();
                table.commitOnFlush = null;
                throw new ZerobusException("connection lost");
            }
            table.committed.addAll(table.pending);
            table.pending.clear();
        }

        @Override
        public void close() {
            table.pending.clear();
        }
    }

    /** A consumer whose persistent streams live on the fake server. */
    private final class TestConsumer extends ZerobusChangeConsumer {
        long metricsRecordsWithoutEventPosition() throws Exception {
            final Field f = ZerobusChangeConsumer.class.getDeclaredField("metrics");
            f.setAccessible(true);
            return ((ZerobusSinkMetrics) f.get(this)).getTotalRecordsWithoutEventPosition();
        }

        @Override
        <P> ZerobusPersistentStreamHandle<P> openOrResumePersistentStream(String table, ZerobusPersistentStreamHandle.Opener<P> opener,
                                                                          String streamId) {
            final FakeTable fake = server.computeIfAbsent(table, t -> new FakeTable());
            if (streamId == null) {
                fake.streamId = UUID.randomUUID().toString();
                fake.created++;
                return new FakeStream<>(fake);
            }
            assertThat(streamId).isEqualTo(fake.streamId);
            if (fake.resumeError != null) {
                throw fake.resumeError;
            }
            if (fake.heldResumes.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                throw new RuntimeException("Persistent stream " + streamId
                        + " is already open on this server; retry after the previous session closes. Error Code: 14006");
            }
            return new FakeStream<>(fake);
        }
    }

    private TestConsumer consumer(String payloadMode, String recordFormat) throws Exception {
        return consumer(payloadMode, recordFormat, 100_000);
    }

    private TestConsumer consumer(String payloadMode, String recordFormat, int retainedRecords) throws Exception {
        final TestConsumer consumer = new TestConsumer();
        final Configuration config = baseConfig(payloadMode, recordFormat)
                .with("delivery.guarantee", "exactly-once")
                .with("exactly.once.state.dir", stateDir.toString())
                .with("exactly.once.resume.timeout.ms", 5_000)
                .with("exactly.once.retained.records", retainedRecords)
                .build();
        set(consumer, "config", new ZerobusChangeConsumerConfig(config));
        consumer.resumeRetryIntervalMs = 1;
        consumer.eventPositions = ZerobusEventPositions.fromConfig(config(Map.of()));
        consumer.configureEnvelopePath();
        return consumer;
    }

    private static Configuration.Builder baseConfig(String payloadMode, String recordFormat) {
        return Configuration.create()
                .with("endpoint", "unused.example.com")
                .with("workspace.url", "https://dbc.example.com")
                .with("client.id", "c").with("client.secret", "s")
                .with("table", TABLE)
                .with("payload.mode", payloadMode)
                .with("record.format", recordFormat)
                .with("json.flexible.fields.encoding", "string");
    }

    // --- events --------------------------------------------------------------

    private static BatchEvent[] typed(long... ids) {
        final BatchEvent[] events = new BatchEvent[ids.length];
        for (int i = 0; i < ids.length; i++) {
            events[i] = event(ids[i], "{\"id\":" + ids[i] + "}", offset(ids[i]), position(ids[i]));
        }
        return events;
    }

    /** The changes of one transaction, as OpenLogReplicator sends them: one SCN, and an index within the transaction. */
    private static BatchEvent[] transaction(long... indexes) {
        final BatchEvent[] events = new BatchEvent[indexes.length];
        for (int i = 0; i < indexes.length; i++) {
            events[i] = event(indexes[i], "{\"id\":" + indexes[i] + "}", transactionOffset(indexes[i]),
                    "c [\"2995535\",\"" + indexes[i] + "\"]");
        }
        return events;
    }

    private static Map<String, ?> transactionOffset(long index) {
        return Map.of("scn", "2995535", "scn_idx", index);
    }

    /** The batches of one task, of ten records each, with the ids {@code from} to {@code to - 1} of {@code partition}. */
    private static List<CapturingEvents<BatchEvent>> batches(Map<String, ?> partition, long from, long to) {
        final List<CapturingEvents<BatchEvent>> batches = new ArrayList<>();
        for (long start = from; start < to; start += 10) {
            final List<BatchEvent> records = new ArrayList<>();
            for (long id = start; id < Math.min(start + 10, to); id++) {
                final SourceRecord record = new SourceRecord(partition, offset(id), "inventory.customers", null, null, null, null,
                        "{\"id\":" + id + "}");
                records.add(event(record, null, "{\"id\":" + id + "}", position(id)));
            }
            batches.add(events(records.toArray(new BatchEvent[0])));
        }
        return batches;
    }

    /** Runs the batches of each task on a thread of its own, as the engine does with more than one task. */
    @SafeVarargs
    private static void runTasks(TestConsumer consumer, List<CapturingEvents<BatchEvent>>... tasks) throws Exception {
        final ExecutorService executor = Executors.newFixedThreadPool(tasks.length);
        try {
            final CountDownLatch start = new CountDownLatch(1);
            final List<Future<?>> running = new ArrayList<>();
            for (List<CapturingEvents<BatchEvent>> batches : tasks) {
                running.add(executor.submit(() -> {
                    start.await();
                    for (CapturingEvents<BatchEvent> batch : batches) {
                        consumer.handle(batch);
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> task : running) {
                task.get(30, TimeUnit.SECONDS);
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    private static Map<String, ?> offset(long id) {
        return Map.of("lsn", id);
    }

    /** The position of the create of {@code id}: its operation and its {@code source.sequence}. */
    private static String position(long id) {
        return "c [\"" + id + "\"]";
    }

    private static String key(long id) {
        return ZerobusHandledRecords.sha256Hex(ZerobusHandledRecords.partitionId(PARTITION) + " " + position(id));
    }

    private static BatchEvent create(long id) {
        return event(id, "{\"op\":\"c\",\"before\":null,\"after\":{\"id\":" + id + "}}", offset(id), position(id));
    }

    private static BatchEvent delete(long id) {
        return event(id, "{\"op\":\"d\",\"before\":{\"id\":" + id + "},\"after\":null}", offset(id), "d [\"" + id + "\"]");
    }

    /** A tombstone has no position of its own: the sink gives it the one of the delete before it. */
    private static BatchEvent tombstone(long id) {
        return event(id, null, offset(id), null);
    }

    /** A change event whose value is a {@link Struct} with an {@code op} field, as the connectors send them. */
    private static BatchEvent change(long id, String op, String position) {
        final Schema schema = SchemaBuilder.struct().field("id", Schema.INT64_SCHEMA).field("op", Schema.STRING_SCHEMA).build();
        final Struct value = new Struct(schema).put("id", id).put("op", op);
        final SourceRecord record = new SourceRecord(PARTITION, offset(id), "inventory.customers", null, null, null, schema, value);
        return event(record, "{\"id\":" + id + "}", value, position);
    }

    private static BatchEvent event(long id, String value, Map<String, ?> offset, String position) {
        final String key = "{\"id\":" + id + "}";
        final SourceRecord record = new SourceRecord(PARTITION, offset, "inventory.customers", null, null, key, null, value);
        return event(record, key, value, position);
    }

    /**
     * An event whose position, when it has one, is in the {@code __op} and {@code __source_sequence} headers, as
     * {@code ExtractNewRecordState} adds them with {@code add.headers=op,source.sequence}.
     */
    private static BatchEvent event(SourceRecord record, Object key, Object value, String position) {
        if (position != null) {
            final int space = position.indexOf(' ');
            record.headers().addString("__op", position.substring(0, space)).addString("__source_sequence", position.substring(space + 1));
        }
        return new BatchEvent() {
            @Override
            public Object key() {
                return key;
            }

            @Override
            public Object value() {
                return value;
            }

            @Override
            public Integer partition() {
                return 0;
            }

            @Override
            public SourceRecord record() {
                return record;
            }

            @Override
            public String destination() {
                return "inventory.customers";
            }

            @Override
            public void commit() {
            }
        };
    }

    private static CommittedOffsets committed(Map<Map<String, ?>, Map<String, ?>> offsets) {
        return new CommittedOffsets() {
            @Override
            public long id() {
                return 1;
            }

            @Override
            public Map<Map<String, ?>, Map<String, ?>> offsets() {
                return offsets;
            }
        };
    }

    private static Config config(Map<String, String> properties) {
        return new SmallRyeConfigBuilder().withSources(new PropertiesConfigSource(properties, "test", 100)).build();
    }

    private static CapturingEvents<BatchEvent> events(BatchEvent... records) {
        final List<BatchEvent> list = List.of(records);
        return new CapturingEvents<>() {
            @Override
            public List<BatchEvent> records() {
                return list;
            }

            @Override
            public String destination() {
                return null;
            }

            @Override
            public String source() {
                return null;
            }

            @Override
            public String engine() {
                return null;
            }
        };
    }

    private static void set(Object target, String field, Object value) throws Exception {
        final Field f = ZerobusChangeConsumer.class.getDeclaredField(field);
        f.setAccessible(true);
        f.set(target, value);
    }
}
