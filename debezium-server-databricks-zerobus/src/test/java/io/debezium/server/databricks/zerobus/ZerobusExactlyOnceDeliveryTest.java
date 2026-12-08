/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.databricks.zerobus.ZerobusException;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.doc.FixFor;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;

/**
 * Tests exactly-once delivery against a fake Zerobus server, which commits a stream's records only when the stream is
 * flushed, and which can lose the records a client sent but did not flush, as happens when the client crashes.
 * <p>
 * A restart is a new consumer on the same state directory and the same server, fed the events after the Debezium
 * offset that was stored, which can be behind what the sink delivered.
 */
class ZerobusExactlyOnceDeliveryTest {

    private static final String TABLE = "main.cdc.customers";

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
    void reportsTheEntriesDroppedWhileTheirOffsetsMayNotBeCommitted() throws Exception {
        final TestConsumer first = consumer("typed", "json", 2);
        // The offsets of a batch are committed after it, so dropping the entry of event 0 from the same batch is unsafe.
        first.handle(events(typed(0, 1, 2)));
        assertThat(first.droppedUncommitted).containsExactly(Map.entry(TABLE, 1L));
        first.close();

        // After a restart, dropping the entries that an earlier run logged is not reported.
        final TestConsumer second = consumer("typed", "json", 2);
        second.handle(events(typed(3)));
        assertThat(second.droppedUncommitted).isEmpty();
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
    void doesNotSkipSnapshotRecords() throws Exception {
        final TestConsumer first = consumer("typed", "json");
        first.handle(events(event(0, "{\"id\":0}", Map.of("lsn", 0L, "snapshot", "true"))));
        first.close();

        final TestConsumer second = consumer("typed", "json");
        second.handle(events(event(0, "{\"id\":0}", Map.of("lsn", 0L, "snapshot", "true"))));

        // Snapshot records share their offset, so a restarted snapshot is written again.
        assertThat(table().committedIds()).containsExactly(0L, 0L);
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
            if (table.failIngestion) {
                throw new ZerobusException("ingestion failed");
            }
            table.pending.add(payload);
            return table.committed.size() + table.pending.size() - 1 + table.offsetSkew;
        }

        @Override
        public void waitForOffset(long offset) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void flush() throws ZerobusException {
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
            events[i] = event(ids[i], "{\"id\":" + ids[i] + "}", Map.of("lsn", ids[i]));
        }
        return events;
    }

    private static BatchEvent create(long id) {
        return event(id, "{\"op\":\"c\",\"before\":null,\"after\":{\"id\":" + id + "}}", Map.of("lsn", id));
    }

    private static BatchEvent delete(long id) {
        return event(id, "{\"op\":\"d\",\"before\":{\"id\":" + id + "},\"after\":null}", Map.of("lsn", id));
    }

    private static BatchEvent tombstone(long id) {
        return event(id, null, Map.of("lsn", id));
    }

    private static BatchEvent event(long id, String value, Map<String, ?> offset) {
        final String key = "{\"id\":" + id + "}";
        final SourceRecord record = new SourceRecord(Map.of("server", "inventory"), offset, "inventory.customers", null, null, key, null, value);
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
