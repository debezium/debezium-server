/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.inject.Named;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.databricks.zerobus.PersistentStreamBuilder;
import com.databricks.zerobus.StreamConfigurationOptions;
import com.databricks.zerobus.ZerobusJsonStream;
import com.databricks.zerobus.ZerobusSdk;

import io.debezium.DebeziumException;
import io.debezium.Module;
import io.debezium.config.Field;
import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.metadata.ComponentMetadata;
import io.debezium.metadata.ComponentMetadataFactory;
import io.debezium.runtime.BatchEvent;
import io.debezium.runtime.CapturingEvents;
import io.debezium.server.BaseChangeConsumer;
import io.debezium.server.CustomConsumerBuilder;
import io.debezium.server.api.DebeziumServerConsumer;
import io.debezium.server.api.DebeziumServerSink;
import io.debezium.server.databricks.zerobus.metrics.ZerobusSinkMetrics;

/**
 * Debezium Server sink that writes change events directly into Databricks Zerobus Ingest using the
 * Zerobus Java SDK (gRPC transport, GA). Typed mode normalizes each event to the target table's
 * columns and writes JSON. Envelope mode preserves key, value, source position, headers, operation,
 * and deterministic source identity, encoded as JSON or Protobuf. Both modes use a per-table
 * {@link ZerobusStreamHandle}.
 * <p>
 * Zerobus binds one stream to one managed Delta table. This consumer therefore keeps a stream per
 * resolved table name. The target table for a record is the mapped destination (topic) name, unless
 * a fully-qualified default table is configured via {@code debezium.sink.zerobus.table}.
 * <p>
 * By default delivery is at-least-once: each contiguous table group is acknowledged before processing
 * continues, while source offsets are committed only after the whole batch succeeds. A later group failure
 * can therefore replay an earlier durable group. Deduplicate downstream using {@code idempotency_key}; the
 * readable Debezium source position remains available in {@code source_position}.
 * <p>
 * With {@code delivery.guarantee=exactly-once} the sink writes through Zerobus persistent streams, one per
 * table, and keeps a small state log per table in {@code exactly.once.state.dir} (see
 * {@link ZerobusExactlyOnceState}). When a stream is resumed after a restart, the server returns the last
 * offset it committed, and the sink skips the replayed records that already landed in the table. It recognizes
 * them by their position in the source, the {@code op} and {@code source.sequence} values of the change event (see
 * {@link ZerobusEventPositions}).
 */
@Named("zerobus")
@Dependent
public class ZerobusChangeConsumer extends BaseChangeConsumer
        implements DebeziumServerConsumer<CapturingEvents<BatchEvent>>, DebeziumServerSink {

    private static final Logger LOGGER = LoggerFactory.getLogger(ZerobusChangeConsumer.class);

    private static final String PROP_PREFIX = "debezium.sink.zerobus.";

    private final ComponentMetadataFactory componentMetadataFactory = new ComponentMetadataFactory();

    private ZerobusChangeConsumerConfig config;
    private ZerobusSdk sdk;
    private final ZerobusSinkMetrics metrics = new ZerobusSinkMetrics("grpc");
    private final ZerobusAckWaitMonitor ackWaits = new ZerobusAckWaitMonitor(LOGGER);
    private long batchesSinceLog = 0;

    // One stream per target table (Zerobus: 1 stream = 1 table). Access-ordered so that iteration
    // yields the least recently used table first, which is what bounds the number of open streams.
    // The typed path always writes JSON strings; the envelope path stores whatever encoding its
    // serializer produces, so its stream map is wildcarded and the payload type is recovered locally.
    private final Map<String, ZerobusStreamHandle<String>> streams = new LinkedHashMap<>(16, 0.75f, true);
    private final Map<String, ZerobusStreamHandle<?>> envelopeStreams = new LinkedHashMap<>(16, 0.75f, true);
    private ZerobusEnvelopeMapper envelopeMapper;
    private ZerobusEnvelopeSerializer<?> envelopeSerializer;

    // Exactly-once delivery. Per table: the state log, the keys of the records the server already
    // has (with how many records had each key), and the offset the stream assigns to the next record.
    // The engine reports offset commits from the threads of its tasks, which iterate the states.
    private final Map<String, ZerobusExactlyOnceState> exactlyOnceStates = new ConcurrentHashMap<>();
    private final Map<String, Map<String, Integer>> deliveredKeys = new ConcurrentHashMap<>();
    private final Map<String, Long> nextOffsets = new ConcurrentHashMap<>();
    // With more than one task, handle() runs on the thread of each task: the records of a table are written while its
    // lock is held, and the maps above and below are only read or changed for a table whose lock is held.
    private final Map<String, ReentrantLock> tableLocks = new ConcurrentHashMap<>();
    // How long to wait between two attempts to resume a stream the server still holds for an earlier session.
    long resumeRetryIntervalMs = 5_000L;
    // How often the engine commits the source offsets: the source replays at most the records sent since then.
    long offsetFlushIntervalMs = DEFAULT_OFFSET_FLUSH_INTERVAL_MS;
    // Per table, since the stream was resumed: per source partition, the replayed records the state did not know, since
    // the last one of that partition it knew; and how many replayed records were written again because the state no
    // longer kept their entries.
    private final Map<String, Map<String, Long>> unknownReplayed = new ConcurrentHashMap<>();
    final Map<String, Long> writtenAgain = new ConcurrentHashMap<>();
    // Per table: how many entries were dropped while their records' offsets were not committed, how many of them were
    // reported, and when.
    final Map<String, Long> droppedUncommitted = new ConcurrentHashMap<>();
    private final Map<String, Long> reportedDroppedUncommitted = new ConcurrentHashMap<>();
    private final Map<String, Long> lastDroppedUncommittedReportMillis = new ConcurrentHashMap<>();
    // The records handled, by source partition, to tell which ones an offset commit covered.
    final ZerobusHandledRecords handledRecords = new ZerobusHandledRecords();
    // The records without an event position that were not read by a snapshot, since the last warning about them.
    private long withoutPositionSinceReport;
    private long lastWithoutPositionReportMillis = Long.MIN_VALUE;
    // How to read the position of the change events, with the transformations of the configuration.
    ZerobusEventPositions eventPositions;
    // Per source partition: the source offset and the position of the last record that had a value, which a tombstone
    // that follows its delete takes.
    private final Map<String, LastPosition> lastPositions = new ConcurrentHashMap<>();

    private static final String OFFSET_FLUSH_INTERVAL_MS_PROP = "debezium.source.offset.flush.interval.ms";
    private static final long DEFAULT_OFFSET_FLUSH_INTERVAL_MS = 60_000L;
    private static final long DROPPED_UNCOMMITTED_REPORT_INTERVAL_MS = 60_000L;
    private static final long WITHOUT_POSITION_REPORT_INTERVAL_MS = 60_000L;

    /**
     * Lets a deployment supply its own {@link ZerobusSdk}, for example to point at a different
     * endpoint or to wrap the client, following the injection point the other Debezium Server sinks
     * expose. When no such bean is provided, the SDK is built from the connector configuration.
     */
    @Inject
    @CustomConsumerBuilder
    Instance<ZerobusSdk> customZerobusSdk;

    @Inject
    ZerobusOffsetCommits offsetCommits;
    private final Consumer<CommittedOffsets> offsetsCommittedListener = this::offsetsCommitted;

    @PostConstruct
    void connect() {
        final Config mpConfig = ConfigProvider.getConfig();
        io.debezium.config.Configuration configuration = io.debezium.config.Configuration.from(getConfigSubset(mpConfig, PROP_PREFIX));
        this.config = new ZerobusChangeConsumerConfig(configuration);

        configureEnvelopePath();

        if (customZerobusSdk.isResolvable()) {
            this.sdk = customZerobusSdk.get();
            LOGGER.info("Obtained custom configured ZerobusSdk '{}'", sdk);
        }
        else {
            this.sdk = new ZerobusSdk(config.getEndpoint(), config.getWorkspaceUrl());
        }
        if (config.isExactlyOnce()) {
            eventPositions = ZerobusEventPositions.fromConfig(mpConfig);
            offsetFlushIntervalMs = mpConfig.getOptionalValue(OFFSET_FLUSH_INTERVAL_MS_PROP, Long.class).orElse(DEFAULT_OFFSET_FLUSH_INTERVAL_MS);
            offsetCommits.register(offsetsCommittedListener);
            LOGGER.info("Zerobus exactly-once delivery is enabled: the sink writes through persistent streams and keeps its state in '{}'. "
                    + "The state keeps the records of each table whose source offsets are not committed yet, at most {}, which must cover "
                    + "the records a table receives between two offset commits ({}={} ms)", config.getExactlyOnceStateDir(),
                    config.getExactlyOnceRetainedRecords(), OFFSET_FLUSH_INTERVAL_MS_PROP, offsetFlushIntervalMs);
        }
        metrics.register();
        metrics.setConnected(true);
        LOGGER.info("Zerobus gRPC sink connected: endpoint={}, workspaceUrl={}", config.getEndpoint(), config.getWorkspaceUrl());
    }

    /**
     * Asks the engine for tombstones only when the envelope payload mode is configured to write them.
     * <p>
     * Without this the engine defaults to withholding tombstones, so
     * {@code tombstone.handling.mode=event} could never produce a {@code TOMBSTONE} envelope. The typed
     * and REST paths are unaffected either way: they discard a null payload in {@code isJsonObject}.
     * <p>
     * The initialized configuration is reused when available. The fallback reads MicroProfile Config so
     * the capability remains safe if it is queried before {@code @PostConstruct} has populated the field.
     */
    @Override
    public Optional<Boolean> tombstoneSupport() {
        final ZerobusChangeConsumerConfig capabilityConfig = config == null
                ? new ZerobusChangeConsumerConfig(
                        io.debezium.config.Configuration.from(getConfigSubset(ConfigProvider.getConfig(), PROP_PREFIX)))
                : config;
        return Optional.of(capabilityConfig.getPayloadMode() == ZerobusChangeConsumerConfig.PayloadMode.ENVELOPE
                && ZerobusChangeConsumerConfig.TOMBSTONE_EVENT.equals(capabilityConfig.getTombstoneHandlingMode()));
    }

    @PreDestroy
    @Override
    public void close() {
        if (offsetCommits != null) {
            offsetCommits.unregister(offsetsCommittedListener);
        }
        closeStreams(streams);
        closeStreams(envelopeStreams);
        exactlyOnceStates.values().forEach(ZerobusExactlyOnceState::close);
        if (sdk != null) {
            sdk.close();
        }
        ackWaits.close();
        metrics.setConnected(false);
        metrics.unregister();
        LOGGER.info("Zerobus gRPC sink closed");
    }

    /**
     * Drops the streams of {@code tables} that hold records of a batch that failed, without closing them.
     * <p>
     * The SDK flushes a stream before it closes it, and a stream whose flush timed out still reports that
     * it is open, so closing it would wait for the whole flush timeout again. The batch is not committed,
     * so its records are sent again after a restart, and waiting for them would only delay the shutdown.
     * A dropped stream is not used again: if the table is written to again, a new stream is opened.
     */
    private void discardStreams(Map<String, ? extends ZerobusStreamHandle<?>> openStreams, Collection<String> tables) {
        for (String table : tables) {
            final ZerobusStreamHandle<?> dropped;
            synchronized (openStreams) {
                dropped = openStreams.remove(table);
            }
            if (dropped != null) {
                forgetExactlyOnceStream(table);
                metrics.streamClosed();
                LOGGER.info("Dropped the Zerobus stream for table '{}' without closing it, because it holds records of a failed batch, "
                        + "which are sent again after a restart", table);
            }
        }
    }

    private void closeStreams(Map<String, ? extends ZerobusStreamHandle<?>> openStreams) {
        for (var entry : openStreams.entrySet()) {
            try {
                entry.getValue().close();
                metrics.streamClosed();
            }
            catch (Exception e) {
                LOGGER.warn("Could not close Zerobus stream for table '{}'", entry.getKey(), e);
            }
        }
        openStreams.clear();
    }

    @Override
    public void handle(CapturingEvents<BatchEvent> events) throws InterruptedException {
        if (config.getPayloadMode() == ZerobusChangeConsumerConfig.PayloadMode.ENVELOPE) {
            if (config.isExactlyOnce()) {
                handleEnvelopeExactlyOnce(envelopeSerializer, events);
            }
            else {
                handleEnvelope(events);
            }
            return;
        }
        if (config.isExactlyOnce()) {
            handleTypedExactlyOnce(events);
            return;
        }
        handleTyped(events);
    }

    private void handleTyped(CapturingEvents<BatchEvent> events) throws InterruptedException {

        // Track only the streams that actually received a record in this batch, so we flush those
        // rather than every open stream: with N tables but only a few touched per batch, flushing
        // all N would add avoidable round-trips. The count per table is the number of records the
        // flush of that stream has to acknowledge, which is reported if the wait runs long.
        final Map<String, Integer> pendingPerTable = new LinkedHashMap<>();

        // Metadata of the records handed to the SDK, counted only once the flush below makes them
        // durable. Counting at ingestion time would over-report: a record enqueued on a stream whose
        // flush then fails never became durable, yet would already have incremented the counters.
        final List<String> ingestedOperations = new ArrayList<>(events.records().size());
        long lastSourceTsMs = -1L;

        for (BatchEvent record : events.records()) {
            String json = toZerobusJson(record, this::getString);
            String table = resolveTable(record.destination());
            if (isJsonObject(json) && table != null) {
                LOGGER.debug("Ingesting into {}: {}", table, json);
                try {
                    stream(table).ingest(json);
                    pendingPerTable.merge(table, 1, Integer::sum);
                    ingestedOperations.add(operationOf(record));
                    final long sourceTsMs = sourceTsMsOf(record);
                    if (sourceTsMs >= 0) {
                        lastSourceTsMs = sourceTsMs;
                    }
                }
                catch (Exception e) {
                    metrics.recordError();
                    // The streams that already hold records of this batch, and the one that failed.
                    discardStreams(streams, pendingPerTable.keySet());
                    discardStreams(streams, List.of(table));
                    throw new DebeziumException("Failed to ingest record into Zerobus table '" + table + "'", e);
                }
            }
            else {
                // Skip records that are not ingestable: tombstones / null payloads, and events whose
                // destination is not a fully-qualified table (e.g. MySQL schema-history / DDL events,
                // which the binlog connector emits on the topic-prefix "topic").
                metrics.recordSkipped();
                LOGGER.trace("Skipping record for destination '{}' (table={}): {}", record.destination(), table, json);
            }
        }

        // Flush only the streams touched in this batch to durability, then acknowledge the offsets.
        // The commit must happen after the flush: committing first would advance the source offset
        // while the ingested records are still buffered, so a crash between commit and flush would
        // drop them (breaking the at-least-once guarantee).
        if (!pendingPerTable.isEmpty()) {
            final long flushStartNanos = System.nanoTime();
            // The wait in progress spans the whole loop, like the flush duration recorded below, so the two can be compared.
            metrics.ackWaitStarted();
            try {
                // The tables whose records are not durable yet: the stream that fails, and the ones after it.
                final List<String> unflushed = new ArrayList<>(pendingPerTable.keySet());
                for (Map.Entry<String, Integer> pending : pendingPerTable.entrySet()) {
                    final String table = pending.getKey();
                    try {
                        ackWaits.await(table, pending.getValue(), config.getFlushWarnThresholdMs(), () -> streams.get(table).flush());
                        unflushed.remove(table);
                    }
                    catch (Exception e) {
                        metrics.recordError();
                        discardStreams(streams, unflushed);
                        throw new DebeziumException("Failed to flush Zerobus stream for table '" + table + "'", e);
                    }
                }
            }
            finally {
                metrics.ackWaitEnded();
            }
            metrics.flushed((System.nanoTime() - flushStartNanos) / 1_000_000L);
        }

        // Past the durability barrier, so the batch can now be counted as ingested. The source
        // timestamp of the last durable record drives the freshness gauge.
        for (String operation : ingestedOperations) {
            metrics.recordIngested(operation, -1L);
        }
        if (lastSourceTsMs >= 0) {
            metrics.recordSourceTsMs(lastSourceTsMs);
        }

        for (BatchEvent record : events.records()) {
            record.commit();
        }
        evictStreamsAboveLimit();
        maybeLogMetrics();
    }

    /**
     * A record to send in an exactly-once batch, already encoded for its stream. The key is {@code null} for a record
     * without an event position, which is not logged.
     */
    private record PendingRecord<P>(P payload, String key, String partition, long sequence, String operation, long sourceTsMs) {
    }

    /**
     * A record of an exactly-once batch: the key of its event position, or {@code null}, and its source partition and
     * sequence number there (see {@link ZerobusHandledRecords}).
     */
    private record Position(String key, String partition, long sequence) {
    }

    /**
     * Writes a typed batch through persistent streams, so that every record lands in its table exactly
     * once. See {@link #writeExactlyOnce}.
     */
    private void handleTypedExactlyOnce(CapturingEvents<BatchEvent> events) {
        final List<ReentrantLock> locks = lockTables(events);
        try {
            writeTypedExactlyOnce(events);
        }
        finally {
            locks.forEach(ReentrantLock::unlock);
        }
        for (BatchEvent record : events.records()) {
            record.commit();
        }
        evictStreamsAboveLimit();
        maybeLogMetrics();
    }

    private void writeTypedExactlyOnce(CapturingEvents<BatchEvent> events) {
        final Map<String, List<PendingRecord<String>>> perTable = new LinkedHashMap<>();
        final ZerobusHandledRecords.Batch batch = handledRecords.batch();
        int alreadyDelivered = 0;

        for (BatchEvent record : events.records()) {
            final Position position = position(batch, record);
            final String json = toZerobusJson(record, this::getString);
            final String table = resolveTable(record.destination());
            if (!isJsonObject(json) || table == null) {
                metrics.recordSkipped();
                LOGGER.trace("Skipping record for destination '{}' (table={}): {}", record.destination(), table, json);
                continue;
            }
            // Opening the stream resumes it and reconciles the state, which tells which replayed records to skip.
            stream(table);
            if (skipIfDelivered(table, position)) {
                alreadyDelivered++;
                metrics.recordSkipped();
                continue;
            }
            countIfWithoutPosition(position, record);
            perTable.computeIfAbsent(table, t -> new ArrayList<>()).add(new PendingRecord<>(json, position.key(), position.partition(),
                    position.sequence(), operationOf(record), sourceTsMsOf(record)));
        }

        writeExactlyOnce(perTable, streams, alreadyDelivered);
    }

    /**
     * Writes an envelope batch, JSON or Protobuf, through persistent streams, so that every record lands
     * in its table exactly once. See {@link #writeExactlyOnce}.
     * <p>
     * A tombstone has no position of its own: it takes the one of the delete that it follows, see {@link #position}.
     */
    private <P> void handleEnvelopeExactlyOnce(ZerobusEnvelopeSerializer<P> serializer, CapturingEvents<BatchEvent> events) {
        final List<ReentrantLock> locks = lockTables(events);
        try {
            writeEnvelopeExactlyOnce(serializer, events);
        }
        finally {
            locks.forEach(ReentrantLock::unlock);
        }
        for (BatchEvent record : events.records()) {
            record.commit();
        }
        evictEnvelopeStreamsAboveLimit();
        maybeLogMetrics();
    }

    private <P> void writeEnvelopeExactlyOnce(ZerobusEnvelopeSerializer<P> serializer, CapturingEvents<BatchEvent> events) {
        final Map<String, List<PendingRecord<P>>> perTable = new LinkedHashMap<>();
        final ZerobusHandledRecords.Batch batch = handledRecords.batch();
        int alreadyDelivered = 0;

        for (BatchEvent record : events.records()) {
            final Position position = position(batch, record);
            if (record.value() == null
                    && ZerobusChangeConsumerConfig.TOMBSTONE_DROP.equals(config.getTombstoneHandlingMode())) {
                metrics.recordSkipped();
                continue;
            }
            final String table = resolveTable(record.destination());
            if (table == null) {
                metrics.recordSkipped();
                LOGGER.trace("Skipping Zerobus envelope for non-table destination '{}'", record.destination());
                continue;
            }
            // Opening the stream resumes it and reconciles the state, which tells which replayed records to skip.
            envelopeStream(serializer, table);
            if (skipIfDelivered(table, position)) {
                alreadyDelivered++;
                metrics.recordSkipped();
                continue;
            }
            final ZerobusEnvelope envelope;
            try {
                envelope = envelopeMapper.map(record, table);
            }
            catch (RuntimeException e) {
                metrics.recordError();
                throw new DebeziumException("Failed to map Zerobus envelope for destination '" + record.destination() + "'", e);
            }
            final P payload = serializer.serialize(envelope);
            validatePayloadSize(envelope, serializer.byteSize(payload));
            countIfWithoutPosition(position, record);
            perTable.computeIfAbsent(table, t -> new ArrayList<>()).add(new PendingRecord<>(payload, position.key(), position.partition(),
                    position.sequence(), metricOperation(envelope.operation()),
                    envelope.sourceTimestampMillis() == null ? -1L : envelope.sourceTimestampMillis()));
        }

        writeExactlyOnce(perTable, envelopeStreams, alreadyDelivered);
    }

    /**
     * Locks the tables that the records of {@code events} go to, in the order of their names, so that two tasks that write
     * to the same table do not interleave their records: each table's records are logged with the offsets the stream will
     * assign, then sent and flushed, while the lock is held. Tasks that write to other tables are not held up.
     *
     * @return the locks, which the caller unlocks after the batch is flushed
     */
    private List<ReentrantLock> lockTables(CapturingEvents<BatchEvent> events) {
        final TreeSet<String> tables = new TreeSet<>();
        for (BatchEvent record : events.records()) {
            final String table = resolveTable(record.destination());
            if (table != null) {
                tables.add(table);
            }
        }
        final List<ReentrantLock> locks = new ArrayList<>(tables.size());
        for (String table : tables) {
            final ReentrantLock lock = tableLock(table);
            lock.lock();
            locks.add(lock);
        }
        return locks;
    }

    private ReentrantLock tableLock(String table) {
        return tableLocks.computeIfAbsent(table, t -> new ReentrantLock());
    }

    /**
     * Sends the records of an exactly-once batch, whose streams are already open in {@code openStreams}.
     * <p>
     * A record the source replays after a restart, and that the server already committed, was left out by the caller:
     * its key is among the ones {@link ZerobusExactlyOnceState#reconcile} returned when the stream was resumed.
     * The other records that have an event position are logged with the offset the stream will assign to them, the log
     * is forced to disk, and only then are they sent. The caller commits the batch after this returns, that is after
     * every stream the batch touched has been flushed.
     * <p>
     * The state keeps at most {@code exactly.once.retained.records} entries of a table. If it drops entries that no
     * offset commit covered yet, a crash could make the sink write those records again, so it is reported.
     */
    @SuppressWarnings("unchecked")
    private <P> void writeExactlyOnce(Map<String, List<PendingRecord<P>>> perTable, Map<String, ? extends ZerobusStreamHandle<?>> openStreams,
                                      int alreadyDelivered) {
        if (alreadyDelivered > 0) {
            LOGGER.info("Skipped {} replayed records that Zerobus already committed", alreadyDelivered);
        }

        // Log every record with the offset its stream will assign, before any of them is sent.
        for (Map.Entry<String, List<PendingRecord<P>>> tableRecords : perTable.entrySet()) {
            final String table = tableRecords.getKey();
            long offset = nextOffsets.get(table);
            final List<ZerobusExactlyOnceState.Entry> entries = new ArrayList<>();
            for (PendingRecord<P> pending : tableRecords.getValue()) {
                if (pending.key() != null) {
                    entries.add(new ZerobusExactlyOnceState.Entry(offset, pending.key(), pending.partition(), pending.sequence()));
                }
                offset++;
            }
            final int dropped = exactlyOnceStates.get(table).append(entries);
            if (dropped > 0) {
                reportDroppedUncommitted(table, dropped, System.currentTimeMillis());
            }
        }

        final List<String> ingestedOperations = new ArrayList<>();
        long lastSourceTsMs = -1L;
        for (Map.Entry<String, List<PendingRecord<P>>> tableRecords : perTable.entrySet()) {
            final String table = tableRecords.getKey();
            final ZerobusStreamHandle<P> stream = (ZerobusStreamHandle<P>) openStream(openStreams, table);
            long expected = nextOffsets.get(table);
            try {
                for (PendingRecord<P> pending : tableRecords.getValue()) {
                    final long assigned = stream.ingest(pending.payload());
                    if (assigned != expected) {
                        throw new DebeziumException("Zerobus assigned offset " + assigned + " to a record of table '" + table
                                + "' that the exactly-once state logged at offset " + expected);
                    }
                    expected++;
                    ingestedOperations.add(pending.operation());
                    if (pending.sourceTsMs() >= 0) {
                        lastSourceTsMs = pending.sourceTsMs();
                    }
                }
                nextOffsets.put(table, expected);
            }
            catch (Exception e) {
                metrics.recordError();
                discardStreams(openStreams, perTable.keySet());
                throw new DebeziumException("Failed to ingest record into Zerobus table '" + table + "'", e);
            }
        }

        if (!perTable.isEmpty()) {
            final long flushStartNanos = System.nanoTime();
            metrics.ackWaitStarted();
            try {
                final List<String> unflushed = new ArrayList<>(perTable.keySet());
                for (Map.Entry<String, List<PendingRecord<P>>> tableRecords : perTable.entrySet()) {
                    final String table = tableRecords.getKey();
                    try {
                        ackWaits.await(table, tableRecords.getValue().size(), config.getFlushWarnThresholdMs(), () -> openStream(openStreams, table).flush());
                        unflushed.remove(table);
                    }
                    catch (Exception e) {
                        metrics.recordError();
                        discardStreams(openStreams, unflushed);
                        throw new DebeziumException("Failed to flush Zerobus stream for table '" + table + "'", e);
                    }
                }
            }
            finally {
                metrics.ackWaitEnded();
            }
            metrics.flushed((System.nanoTime() - flushStartNanos) / 1_000_000L);
        }

        for (String operation : ingestedOperations) {
            metrics.recordIngested(operation, -1L);
        }
        if (lastSourceTsMs >= 0) {
            metrics.recordSourceTsMs(lastSourceTsMs);
        }
    }

    /**
     * Returns {@code true}, and counts the record as consumed, if the server already has a record of
     * {@code table} with the key of {@code position}, so that the source replayed it and the sink skips it.
     * <p>
     * The source replays the records of a partition in the order the sink sent them. So the replayed records that the
     * state did not know, and that come before one of the same partition it knew, were sent before that one and are
     * already in the table: the state no longer kept their entries, and they are written again. That is reported,
     * because the table then holds duplicates. The records of another partition, such as the new records of a task
     * whose replay is over, say nothing about it.
     */
    private boolean skipIfDelivered(String table, Position position) {
        final String key = position.key();
        final Map<String, Integer> delivered = deliveredKeys.get(table);
        if (key == null || delivered == null || delivered.isEmpty()) {
            return false;
        }
        final Integer remaining = delivered.get(key);
        if (remaining == null) {
            unknownReplayed.computeIfAbsent(table, t -> new ConcurrentHashMap<>()).merge(position.partition(), 1L, Long::sum);
            return false;
        }
        if (remaining <= 1) {
            delivered.remove(key);
        }
        else {
            delivered.put(key, remaining - 1);
        }
        exactlyOnceStates.get(table).replayed(key, position.sequence());
        final Map<String, Long> unknownOfTable = unknownReplayed.get(table);
        final Long unknown = unknownOfTable != null ? unknownOfTable.remove(position.partition()) : null;
        if (unknown != null) {
            writtenAgain.merge(table, unknown, Long::sum);
            LOGGER.warn("The source replayed {} records of table '{}' that the server already has, but whose entries the exactly-once "
                    + "state no longer kept, so they are written again and the table holds them twice. The state keeps the last {} "
                    + "records of each table: increase {}, or lower {} so that the offsets are committed more often",
                    unknown, table, config.getExactlyOnceRetainedRecords(), PROP_PREFIX + ZerobusChangeConsumerConfig.EXACTLY_ONCE_RETAINED_RECORDS.name(),
                    OFFSET_FLUSH_INTERVAL_MS_PROP);
        }
        return true;
    }

    /**
     * Reports, at most once per {@link #DROPPED_UNCOMMITTED_REPORT_INTERVAL_MS} for each table, that the state dropped
     * entries whose records the source may still replay.
     */
    private void reportDroppedUncommitted(String table, int dropped, long nowMillis) {
        final long total = droppedUncommitted.merge(table, (long) dropped, Long::sum);
        final Long lastReport = lastDroppedUncommittedReportMillis.get(table);
        if (lastReport != null && nowMillis - lastReport < DROPPED_UNCOMMITTED_REPORT_INTERVAL_MS) {
            return;
        }
        final long pending = total - reportedDroppedUncommitted.getOrDefault(table, 0L);
        lastDroppedUncommittedReportMillis.put(table, nowMillis);
        reportedDroppedUncommitted.put(table, total);
        LOGGER.warn("Table '{}' receives more records between two offset commits than the exactly-once state keeps ({}): the state "
                + "dropped the entries of {} records whose source offsets are not committed yet. If the process stops unexpectedly "
                + "before they are, the source replays those records and the sink writes them again. Increase {}, or lower {} ({} ms) "
                + "so that the offsets are committed more often",
                table, config.getExactlyOnceRetainedRecords(), pending, PROP_PREFIX + ZerobusChangeConsumerConfig.EXACTLY_ONCE_RETAINED_RECORDS.name(),
                OFFSET_FLUSH_INTERVAL_MS_PROP, offsetFlushIntervalMs);
    }

    /**
     * Opens the persistent stream of {@code table}: creates it on the first run, and resumes it on the
     * next ones. The state is reconciled with the watermark the server returns, which tells which replayed records
     * the sink must skip and at which offset the stream continues.
     */
    private <P> ZerobusPersistentStreamHandle<P> openPersistentStream(String table, ZerobusPersistentStreamHandle.Opener<P> opener) {
        final ZerobusExactlyOnceState state = exactlyOnceStates.computeIfAbsent(table,
                t -> ZerobusExactlyOnceState.open(Path.of(config.getExactlyOnceStateDir()), t, config.getExactlyOnceRetainedRecords()));
        final ZerobusPersistentStreamHandle<P> stream;
        final Optional<String> savedId = state.streamId();
        try {
            if (savedId.isEmpty()) {
                stream = openOrResumePersistentStream(table, opener, null);
                // Saved before any record is sent, so the stream can always be resumed.
                state.saveStreamId(stream.streamId());
                LOGGER.info("Created the Zerobus persistent stream '{}' for table '{}'", stream.streamId(), table);
            }
            else {
                stream = resumeWhenReleased(table, savedId.get(), opener);
            }
        }
        catch (DebeziumException e) {
            throw e;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DebeziumException("Interrupted while opening the Zerobus persistent stream for table '" + table + "'", e);
        }
        catch (Exception e) {
            throw new DebeziumException("Could not open the Zerobus persistent stream for table '" + table + "'", e);
        }

        if (state.writtenByEarlierVersion()) {
            LOGGER.warn("The exactly-once state of table '{}' was written by an earlier version of the sink, which identified the records "
                    + "by their source offset rather than by their event position. The sink resumes the same stream, but writes again "
                    + "the records that the source replays from before the upgrade", table);
        }
        final Optional<Long> watermark = stream.resumeWatermark();
        final Map<String, Integer> delivered = state.reconcile(watermark);
        deliveredKeys.put(table, delivered);
        unknownReplayed.remove(table);
        nextOffsets.put(table, watermark.map(w -> w + 1).orElse(0L));
        LOGGER.info("Zerobus persistent stream '{}' for table '{}': the server committed up to offset {}; {} logged records, from "
                + "offset {}, are already in the table and are skipped if the source replays them", stream.streamId(), table,
                watermark.map(String::valueOf).orElse("none"), delivered.values().stream().mapToInt(Integer::intValue).sum(),
                state.oldestOffset().map(String::valueOf).orElse("none"));
        metrics.streamOpened();
        return stream;
    }

    /**
     * Resumes a persistent stream, waiting while the server still holds it for an earlier session.
     * <p>
     * After a crash, the server keeps the dead session for a while (about 70 s in our tests) and refuses the resume
     * with "already open on this server". The SDK retries for less than that, so the sink keeps trying until
     * {@code exactly.once.resume.timeout.ms} elapses.
     */
    private <P> ZerobusPersistentStreamHandle<P> resumeWhenReleased(String table, String streamId, ZerobusPersistentStreamHandle.Opener<P> opener)
            throws InterruptedException {
        final long deadline = System.nanoTime() + config.getExactlyOnceResumeTimeoutMs() * 1_000_000L;
        while (true) {
            try {
                final ZerobusPersistentStreamHandle<P> stream = openOrResumePersistentStream(table, opener, streamId);
                LOGGER.info("Resumed the Zerobus persistent stream '{}' for table '{}'", streamId, table);
                return stream;
            }
            catch (Exception e) {
                if (!isHeldByEarlierSession(e) || System.nanoTime() > deadline) {
                    throw new DebeziumException("Could not resume the Zerobus persistent stream '" + streamId + "' for table '" + table + "'", e);
                }
                LOGGER.warn("The Zerobus persistent stream '{}' for table '{}' is still held by an earlier session; retrying",
                        streamId, table);
                Thread.sleep(resumeRetryIntervalMs);
            }
        }
    }

    /** Whether a resume failed because the server still holds the stream for an earlier session (14006). */
    static boolean isHeldByEarlierSession(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause()) {
            final String message = t.getMessage();
            if (message != null && (message.contains("already open on this server") || message.contains("Error Code: 14006"))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Creates ({@code streamId == null}) or resumes a persistent stream of {@code table} through the SDK. Tests
     * override it to stand in for the server.
     */
    <P> ZerobusPersistentStreamHandle<P> openOrResumePersistentStream(String table, ZerobusPersistentStreamHandle.Opener<P> opener,
                                                                      String streamId) {
        return opener.open(persistentBuilder(table), streamId);
    }

    private PersistentStreamBuilder persistentBuilder(String table) {
        final PersistentStreamBuilder builder = sdk.persistentStreamBuilder()
                .table(table)
                .oauth(config.getClientId(), config.getClientSecret())
                .maxInflightRecords(config.getMaxInflightRecords());
        if (config.getRecovery() != null) {
            builder.recovery(config.getRecovery());
        }
        if (config.getRecoveryRetries() != null) {
            builder.recoveryRetries(config.getRecoveryRetries());
        }
        if (config.getRecoveryBackoffMs() != null) {
            builder.recoveryBackoffMs(config.getRecoveryBackoffMs());
        }
        if (config.getRecoveryTimeoutMs() != null) {
            builder.recoveryTimeoutMs(config.getRecoveryTimeoutMs());
        }
        if (config.getFlushTimeoutMs() != null) {
            builder.flushTimeoutMs(config.getFlushTimeoutMs());
        }
        return builder;
    }

    /**
     * Forgets what the sink knew about the open stream of {@code table}. The state log stays: the next open
     * resumes the stream and reconciles the log again.
     */
    private void forgetExactlyOnceStream(String table) {
        deliveredKeys.remove(table);
        unknownReplayed.remove(table);
        nextOffsets.remove(table);
    }

    /**
     * Handles a record of an exactly-once batch in {@link ZerobusHandledRecords}, and tells the key of its event position:
     * the hex SHA-256 of its source partition and of the position that {@link ZerobusEventPositions} reads. A tombstone has no {@code source}, so it
     * takes the position of the delete that it follows, the record before it with the same source partition and offset. The
     * key is {@code null} for a record without a position, which is delivered at least once: the records that a snapshot
     * reads, the records of a connector that does not fill {@code source.sequence}, and the records of a transformation
     * that removes it.
     */
    private Position position(ZerobusHandledRecords.Batch batch, BatchEvent record) {
        final org.apache.kafka.connect.source.SourceRecord source = record.record();
        if (source == null || source.sourceOffset() == null) {
            return new Position(null, null, -1L);
        }
        final String partition = ZerobusHandledRecords.partitionId(source.sourcePartition());
        final long sequence = batch.handled(partition, source.sourceOffset());
        final String eventPosition;
        if (source.value() == null) {
            final LastPosition last = lastPositions.get(partition);
            eventPosition = last != null && last.position() != null && last.offset().equals(source.sourceOffset())
                    ? "tombstone after " + last.position()
                    : null;
        }
        else {
            eventPosition = eventPositions.of(source).orElse(null);
            lastPositions.put(partition, new LastPosition(source.sourceOffset(), eventPosition));
        }
        // The position identifies the event within its source partition only, and the state of a table has the records of
        // every partition.
        return new Position(eventPosition == null ? null : ZerobusHandledRecords.sha256Hex(partition + " " + eventPosition), partition,
                sequence);
    }

    /**
     * The source offset and the position of the last record of a source partition that had a value.
     */
    private record LastPosition(Map<String, ?> offset, String position) {
    }

    /**
     * Counts a record that the sink writes without an event position, unless a snapshot read it, and reports them at most
     * once per {@link #WITHOUT_POSITION_REPORT_INTERVAL_MS}.
     */
    private void countIfWithoutPosition(Position position, BatchEvent record) {
        if (position.key() == null && !"r".equals(operationOf(record)) && (record.record() == null || record.record().value() != null)) {
            countWithoutPosition();
        }
    }

    private synchronized void countWithoutPosition() {
        metrics.recordWithoutEventPosition();
        withoutPositionSinceReport++;
        final long nowMillis = System.currentTimeMillis();
        if (lastWithoutPositionReportMillis != Long.MIN_VALUE && nowMillis - lastWithoutPositionReportMillis < WITHOUT_POSITION_REPORT_INTERVAL_MS) {
            return;
        }
        LOGGER.warn("{} change events had no event position, so the sink delivers them at least once: after a restart, it can write "
                + "them again. Check that the connector fills 'source.sequence', and that no transformation removes the 'op' and "
                + "'source.sequence' values of the events. Events that a snapshot reads have no position; they are not counted when "
                + "their operation is 'r'",
                withoutPositionSinceReport);
        withoutPositionSinceReport = 0;
        lastWithoutPositionReportMillis = nowMillis;
    }

    /**
     * Called after the engine committed source offsets: for each source partition, the states drop the entries of the
     * records that the commit covered, since the source does not replay those records any more.
     */
    void offsetsCommitted(CommittedOffsets committed) {
        for (Map.Entry<Map<String, ?>, Map<String, ?>> stored : committed.offsets().entrySet()) {
            final String partition = ZerobusHandledRecords.partitionId(stored.getKey());
            final OptionalLong covered = handledRecords.covered(partition, stored.getValue());
            if (covered.isPresent()) {
                exactlyOnceStates.values().forEach(state -> state.committed(partition, covered.getAsLong()));
            }
        }
    }

    private void handleEnvelope(CapturingEvents<BatchEvent> events) {
        List<ZerobusEnvelope> contiguousTableRecords = new ArrayList<>();
        String currentTable = null;

        for (BatchEvent record : events.records()) {
            if (record.value() == null
                    && ZerobusChangeConsumerConfig.TOMBSTONE_DROP.equals(config.getTombstoneHandlingMode())) {
                metrics.recordSkipped();
                continue;
            }

            String table = resolveTable(record.destination());
            if (table == null) {
                metrics.recordSkipped();
                LOGGER.trace("Skipping Zerobus envelope for non-table destination '{}'", record.destination());
                continue;
            }

            if (currentTable != null && !currentTable.equals(table)) {
                writeEnvelopeGroup(currentTable, contiguousTableRecords);
                contiguousTableRecords.clear();
            }
            currentTable = table;
            try {
                contiguousTableRecords.add(envelopeMapper.map(record, table));
            }
            catch (RuntimeException e) {
                metrics.recordError();
                throw new DebeziumException("Failed to map Zerobus envelope for destination '"
                        + record.destination() + "'", e);
            }
        }

        if (!contiguousTableRecords.isEmpty()) {
            writeEnvelopeGroup(currentTable, contiguousTableRecords);
        }

        for (BatchEvent record : events.records()) {
            record.commit();
        }
        evictEnvelopeStreamsAboveLimit();
        maybeLogMetrics();
    }

    void configureEnvelopePath() {
        if (config == null || config.getPayloadMode() != ZerobusChangeConsumerConfig.PayloadMode.ENVELOPE
                || envelopeMapper != null) {
            return;
        }
        envelopeMapper = new ZerobusEnvelopeMapper(config);
        envelopeSerializer = ZerobusEnvelopeSerializer.create(config);
    }

    private void writeEnvelopeGroup(String table, List<ZerobusEnvelope> records) {
        try {
            long started = System.nanoTime();
            // Same scope as the flush duration recorded below: one table group.
            metrics.ackWaitStarted();
            try {
                ingestEnvelopeGroup(envelopeSerializer, table, records);
            }
            finally {
                metrics.ackWaitEnded();
            }
            metrics.flushed((System.nanoTime() - started) / 1_000_000L);
            for (ZerobusEnvelope record : records) {
                metrics.recordIngested(metricOperation(record.operation()),
                        record.sourceTimestampMillis() == null ? -1L : record.sourceTimestampMillis());
            }
        }
        catch (DebeziumException e) {
            metrics.recordError();
            throw e;
        }
        catch (Exception e) {
            metrics.recordError();
            throw new DebeziumException("Failed to durably ingest Zerobus envelope group for table '" + table + "'", e);
        }
    }

    /**
     * Serializes and ingests one contiguous table group, then waits for its durability. Generic over the
     * serializer's payload type so the format is chosen once ({@link #envelopeSerializer}) and this path
     * never branches on JSON vs Protobuf.
     */
    private <P> void ingestEnvelopeGroup(ZerobusEnvelopeSerializer<P> serializer, String table, List<ZerobusEnvelope> records) throws Exception {
        List<P> payloads = new ArrayList<>(records.size());
        for (ZerobusEnvelope record : records) {
            P payload = serializer.serialize(record);
            validatePayloadSize(record, serializer.byteSize(payload));
            payloads.add(payload);
        }

        ZerobusStreamHandle<P> stream = envelopeStream(serializer, table);
        try {
            long lastOffset = -1L;
            for (P payload : payloads) {
                lastOffset = stream.ingest(payload);
            }
            final long offsetToAwait = lastOffset;
            ackWaits.await(table, payloads.size(), config.getFlushWarnThresholdMs(), () -> stream.waitForOffset(offsetToAwait));
        }
        catch (Exception e) {
            discardStreams(envelopeStreams, List.of(table));
            throw e;
        }
    }

    private void validatePayloadSize(ZerobusEnvelope record, int payloadBytes) {
        if (payloadBytes > config.getMaxRecordBytes()) {
            throw new DebeziumException("Zerobus " + config.getRecordFormat().getValue() + " envelope for destination "
                    + record.destination() + " mapped to table " + record.targetTable() + " is " + payloadBytes
                    + " bytes, exceeding max.record.bytes=" + config.getMaxRecordBytes()
                    + "; source_position=" + record.sourcePosition());
        }
    }

    private static String metricOperation(ZerobusOperation operation) {
        return switch (operation) {
            case CREATE -> "c";
            case READ -> "r";
            case UPDATE -> "u";
            case DELETE -> "d";
            case CHANGE, TRUNCATE, MESSAGE, TOMBSTONE -> null;
        };
    }

    private void maybeLogMetrics() {
        final int interval = config.getMetricsLogInterval();
        if (interval > 0 && ++batchesSinceLog >= interval) {
            batchesSinceLog = 0;
            metrics.logMetricsSummary();
        }
    }

    /**
     * Resolves the target table for a record. If a default fully-qualified table is configured, it
     * always wins; otherwise the mapped destination (topic) name is used and must already be a
     * {@code catalog.schema.table} identifier. Returns {@code null} when the destination is not a
     * fully-qualified table (e.g. schema-history / DDL events emitted on the topic prefix), so the
     * caller can skip it rather than opening a bogus stream.
     */
    private String resolveTable(String destination) {
        String configured = config.getTable();
        if (configured != null && !configured.isBlank()) {
            return configured;
        }
        String mapped = streamNameMapper.map(destination);
        return isQualifiedTable(mapped) ? mapped : null;
    }

    /** True when {@code name} is a fully-qualified {@code catalog.schema.table} identifier. */
    static boolean isQualifiedTable(String name) {
        if (name == null) {
            return false;
        }
        String[] parts = name.split("\\.");
        if (parts.length != 3) {
            return false;
        }
        for (String p : parts) {
            if (p.isBlank()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Produces the JSON string to ingest for a change event, shared by the gRPC and REST routes.
     * <p>
     * When the typed {@link org.apache.kafka.connect.data.Struct} is available (via
     * {@link BatchEvent#record()}), the {@link ZerobusTypeSystem} normalizes each value to the shape
     * Zerobus/Delta expects (decimal→string, bytes→base64, temporals→epoch, JSON→VARIANT string, …),
     * which avoids the "invalid type" (4044) class of errors without requiring source-side
     * {@code *.handling.mode} tuning. If the record carries no schema (schemaless / already-JSON),
     * it falls back to the verbatim JSON produced by {@code debezium.format.value=json}.
     */
    static String toZerobusJson(BatchEvent record, java.util.function.Function<Object, String> verbatim) {
        org.apache.kafka.connect.source.SourceRecord source = record.record();
        if (source != null && source.valueSchema() != null && source.value() != null) {
            return ZerobusTypeSystem.normalizeToJson(source.valueSchema(), source.value());
        }
        // fallback: no typed schema available — forward the JSON Debezium already serialized
        return record.value() == null ? null : verbatim.apply(record.value());
    }

    /**
     * Extracts the Debezium operation ({@code c}/{@code u}/{@code d}/{@code r}) from a change event, or
     * {@code null} when unavailable. Shared by the gRPC and REST routes to split ingestion metrics by
     * operation. Handles both shapes the sink sees in practice:
     * <ul>
     * <li>the full Debezium envelope, which carries {@code op} at the top level;</li>
     * <li>an unwrapped record (the recommended {@code ExtractNewRecordState} setup with
     * {@code add.fields=op,...}), which exposes it as {@code __op} (default {@code __} prefix).</li>
     * </ul>
     */
    static String operationOf(BatchEvent record) {
        org.apache.kafka.connect.data.Struct struct = valueStruct(record);
        if (struct == null) {
            return null;
        }
        if (struct.schema().field("op") != null) {
            return struct.getString("op");
        }
        if (struct.schema().field("__op") != null) {
            return struct.getString("__op");
        }
        return null;
    }

    /**
     * Extracts {@code source.ts_ms} (the source database change timestamp) from a change event, or
     * {@code -1} when unavailable. Used to compute the sink's freshness / lag behind the source.
     * Handles both the full envelope (nested {@code source.ts_ms}) and an unwrapped record with
     * {@code add.fields=source.ts_ms} (exposed as the top-level {@code __source_ts_ms}).
     */
    static long sourceTsMsOf(BatchEvent record) {
        org.apache.kafka.connect.data.Struct struct = valueStruct(record);
        if (struct == null) {
            return -1L;
        }
        // Envelope: nested source.ts_ms
        if (struct.schema().field("source") != null && struct.get("source") instanceof org.apache.kafka.connect.data.Struct) {
            org.apache.kafka.connect.data.Struct sourceStruct = (org.apache.kafka.connect.data.Struct) struct.get("source");
            long ts = longField(sourceStruct, "ts_ms");
            if (ts >= 0) {
                return ts;
            }
        }
        // Unwrapped: flattened __source_ts_ms
        return longField(struct, "__source_ts_ms");
    }

    private static org.apache.kafka.connect.data.Struct valueStruct(BatchEvent record) {
        Object value = record.record() == null ? null : record.record().value();
        return value instanceof org.apache.kafka.connect.data.Struct ? (org.apache.kafka.connect.data.Struct) value : null;
    }

    private static long longField(org.apache.kafka.connect.data.Struct struct, String field) {
        if (struct.schema().field(field) != null) {
            Object v = struct.get(field);
            if (v instanceof Number) {
                return ((Number) v).longValue();
            }
        }
        return -1L;
    }

    /** Zerobus only accepts JSON objects; a null or "null"/non-object payload (a tombstone) must be skipped. */
    static boolean isJsonObject(String json) {
        if (json == null) {
            return false;
        }
        String trimmed = json.strip();
        return trimmed.startsWith("{") && trimmed.endsWith("}");
    }

    private ZerobusStreamHandle<String> stream(String table) {
        return openStream(streams, table, this::createStream);
    }

    /** @return the open stream of {@code table}, or {@code null}; the maps of streams are shared by the threads of the tasks */
    private static <S> S openStream(Map<String, S> openStreams, String table) {
        synchronized (openStreams) {
            return openStreams.get(table);
        }
    }

    /**
     * Returns the open stream of {@code table}, or opens one. The stream is opened without holding the map, since opening a
     * persistent stream can wait for the server to release it; if another task opened one meanwhile, that one is kept.
     */
    private <S extends ZerobusStreamHandle<?>> S openStream(Map<String, S> openStreams, String table, Function<String, ? extends S> opener) {
        final S open = openStream(openStreams, table);
        if (open != null) {
            return open;
        }
        final S opened = opener.apply(table);
        final S existing;
        synchronized (openStreams) {
            existing = openStreams.putIfAbsent(table, opened);
        }
        if (existing == null) {
            return opened;
        }
        try {
            opened.close();
            metrics.streamClosed();
        }
        catch (Exception e) {
            LOGGER.warn("Could not close a second Zerobus stream for table '{}'", table, e);
        }
        return existing;
    }

    /**
     * Closes the least recently used streams until at most {@code max.open.streams} remain open.
     * <p>
     * Zerobus binds one stream to one table, so a source with many tables would otherwise accumulate
     * an unbounded number of open streams, each holding a connection. A stream is flushed before it is
     * closed, so evicting one never drops buffered records; it is reopened on demand if the table is
     * written to again. Eviction runs after the batch has been flushed and committed, so it never
     * closes a stream this batch still depends on.
     */
    private void evictStreamsAboveLimit() {
        evictStreamsAboveLimit(streams);
    }

    private void evictEnvelopeStreamsAboveLimit() {
        evictStreamsAboveLimit(envelopeStreams);
    }

    private void evictStreamsAboveLimit(Map<String, ? extends ZerobusStreamHandle<?>> openStreams) {
        final int limit = config.getMaxOpenStreams();
        if (limit <= 0) {
            return;
        }
        final List<String> eldest;
        synchronized (openStreams) {
            if (openStreams.size() <= limit) {
                return;
            }
            eldest = new ArrayList<>(openStreams.keySet()).subList(0, openStreams.size() - limit);
        }
        for (String table : eldest) {
            // A table whose lock another task holds is writing to its stream, which is evicted after a later batch instead.
            final ReentrantLock lock = tableLock(table);
            if (!lock.tryLock()) {
                continue;
            }
            try {
                final ZerobusStreamHandle<?> stream;
                synchronized (openStreams) {
                    stream = openStreams.remove(table);
                }
                if (stream == null) {
                    continue;
                }
                try {
                    stream.flush();
                    stream.close();
                    metrics.streamClosed();
                    LOGGER.debug("Closed least recently used Zerobus stream for table '{}' to stay within {} open streams", table, limit);
                }
                catch (Exception e) {
                    // An eviction failure must not fail the batch: the records were already flushed and
                    // committed, and the stream is dropped from the map either way.
                    LOGGER.warn("Could not cleanly close Zerobus stream for table '{}' during eviction", table, e);
                }
                forgetExactlyOnceStream(table);
            }
            finally {
                lock.unlock();
            }
        }
    }

    private ZerobusStreamHandle<String> createStream(String table) {
        if (config.isExactlyOnce()) {
            return openPersistentStream(table, ZerobusPersistentStreamHandle::openJson);
        }
        try {
            LOGGER.info("Opening Zerobus JSON stream for table '{}'", table);
            StreamConfigurationOptions options = recoveryOptions(StreamConfigurationOptions.builder()
                    .setMaxInflightRecords(config.getMaxInflightRecords()))
                    .build();
            ZerobusJsonStream openedStream = sdk.createJsonStream(table, config.getClientId(), config.getClientSecret(), options).join();
            metrics.streamOpened();
            return new ZerobusJsonStreamHandle(openedStream);
        }
        catch (Exception e) {
            throw new DebeziumException("Could not open Zerobus stream for table '" + table + "'", e);
        }
    }

    /**
     * Returns the envelope stream for {@code table}, opening one through the serializer if absent. The
     * map is wildcarded because it holds whichever encoding the serializer produces; the cast is safe
     * because the same serializer both opens and feeds every stream in it.
     */
    @SuppressWarnings("unchecked")
    private <P> ZerobusStreamHandle<P> envelopeStream(ZerobusEnvelopeSerializer<P> serializer, String table) {
        return (ZerobusStreamHandle<P>) openStream(envelopeStreams, table, t -> {
            if (config.isExactlyOnce()) {
                return openPersistentStream(t, serializer::openPersistentStream);
            }
            try {
                LOGGER.info("Opening Zerobus {} stream for table '{}'", config.getRecordFormat().getValue(), t);
                StreamConfigurationOptions options = recoveryOptions(StreamConfigurationOptions.builder()
                        .setMaxInflightRecords(config.getMaxInflightRecords()))
                        .build();
                ZerobusStreamHandle<P> openedStream = serializer.openStream(sdk, t, options, config.getClientId(), config.getClientSecret());
                metrics.streamOpened();
                return openedStream;
            }
            catch (Exception e) {
                throw new DebeziumException("Could not open Zerobus stream for table '" + t + "'", e);
            }
        });
    }

    /**
     * Applies the stream recovery options that are configured, leaving the others at whatever the SDK
     * defaults to.
     * <p>
     * With recovery enabled the SDK re-sends the records a failed stream has not acknowledged, which is
     * safe precisely because it knows which those are; the sink therefore does not retry the batch
     * itself and cannot duplicate records that already landed. An error that recovery cannot resolve
     * still propagates, so the offset is not committed past it.
     */
    static StreamConfigurationOptions.StreamConfigurationOptionsBuilder recoveryOptions(
                                                                                        StreamConfigurationOptions.StreamConfigurationOptionsBuilder builder,
                                                                                        ZerobusChangeConsumerConfig config) {
        if (config.getRecovery() != null) {
            builder.setRecovery(config.getRecovery());
        }
        if (config.getRecoveryRetries() != null) {
            builder.setRecoveryRetries(config.getRecoveryRetries());
        }
        if (config.getRecoveryBackoffMs() != null) {
            builder.setRecoveryBackoffMs(config.getRecoveryBackoffMs());
        }
        if (config.getRecoveryTimeoutMs() != null) {
            builder.setRecoveryTimeoutMs(config.getRecoveryTimeoutMs());
        }
        if (config.getFlushTimeoutMs() != null) {
            builder.setFlushTimeoutMs(config.getFlushTimeoutMs());
        }
        return builder;
    }

    private StreamConfigurationOptions.StreamConfigurationOptionsBuilder recoveryOptions(
                                                                                         StreamConfigurationOptions.StreamConfigurationOptionsBuilder builder) {
        return recoveryOptions(builder, config);
    }

    @Override
    public Field.Set getConfigFields() {
        return Field.setOf(
                ZerobusChangeConsumerConfig.ENDPOINT,
                ZerobusChangeConsumerConfig.WORKSPACE_URL,
                ZerobusChangeConsumerConfig.CLIENT_ID,
                ZerobusChangeConsumerConfig.CLIENT_SECRET,
                ZerobusChangeConsumerConfig.TABLE,
                ZerobusChangeConsumerConfig.PAYLOAD_MODE,
                ZerobusChangeConsumerConfig.RECORD_FORMAT,
                ZerobusChangeConsumerConfig.MAX_RECORD_BYTES,
                ZerobusChangeConsumerConfig.JSON_FLEXIBLE_FIELDS_ENCODING,
                ZerobusChangeConsumerConfig.IDEMPOTENCY_MODE,
                ZerobusChangeConsumerConfig.TOMBSTONE_HANDLING_MODE,
                ZerobusChangeConsumerConfig.MAX_INFLIGHT_RECORDS,
                ZerobusChangeConsumerConfig.MAX_OPEN_STREAMS,
                ZerobusChangeConsumerConfig.RECOVERY,
                ZerobusChangeConsumerConfig.RECOVERY_RETRIES,
                ZerobusChangeConsumerConfig.RECOVERY_BACKOFF_MS,
                ZerobusChangeConsumerConfig.RECOVERY_TIMEOUT_MS,
                ZerobusChangeConsumerConfig.FLUSH_TIMEOUT_MS,
                ZerobusChangeConsumerConfig.FLUSH_WARN_THRESHOLD_MS,
                ZerobusChangeConsumerConfig.METRICS_LOG_INTERVAL,
                ZerobusChangeConsumerConfig.DELIVERY_GUARANTEE,
                ZerobusChangeConsumerConfig.EXACTLY_ONCE_STATE_DIR,
                ZerobusChangeConsumerConfig.EXACTLY_ONCE_RETAINED_RECORDS,
                ZerobusChangeConsumerConfig.EXACTLY_ONCE_RESUME_TIMEOUT_MS);
    }

    @Override
    public List<ComponentMetadata> getConnectorMetadata() {
        return List.of(componentMetadataFactory.createComponentMetadata(
                this,
                null,
                "Delivers change events to Databricks Zerobus Ingest over gRPC.",
                Module.version()));
    }
}
