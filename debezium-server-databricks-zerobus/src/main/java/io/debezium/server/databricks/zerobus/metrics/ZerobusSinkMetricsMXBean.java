/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus.metrics;

/**
 * Metrics exposed by the Databricks Zerobus sink over JMX.
 * <p>
 * They are registered under the object name
 * {@code debezium.zerobus:type=connector-metrics,context=sink,server=<route>,task=0} — mirroring the
 * convention used by the JDBC sink connector ({@code JdbcSinkConnectorMetricsMXBean}) and by Debezium
 * source connectors. The {@code server} key carries the delivery route ({@code grpc}, {@code rest} or
 * {@code kafka}) so all three can be observed side by side.
 * <p>
 * The counters describe what the sink actually forwarded to Zerobus (the target managed Delta
 * table): how many change events were ingested, split by operation ({@code c}/{@code u}/{@code d} and
 * snapshot reads {@code r}), how many were skipped (tombstones / non-qualified destinations such as
 * schema-history or DDL events), and how many failed. In addition to throughput, they expose the
 * end-to-end freshness of the pipeline — {@link #getMilliSecondsBehindSource()} — which is the
 * primary question in a CDC → lakehouse deployment: how far behind the source database the Delta
 * table currently is.
 */
public interface ZerobusSinkMetricsMXBean {

    String METRIC_TOTAL_RECORDS_INGESTED = "TotalRecordsIngested";
    String METRIC_TOTAL_RECORDS_SKIPPED = "TotalRecordsSkipped";
    String METRIC_TOTAL_RECORDS_WITHOUT_EVENT_POSITION = "TotalRecordsWithoutEventPosition";
    String METRIC_TOTAL_ERRORS = "TotalErrors";
    String METRIC_TOTAL_FLUSHES = "TotalFlushes";
    String METRIC_TOTAL_INSERTS = "TotalInserts";
    String METRIC_TOTAL_UPDATES = "TotalUpdates";
    String METRIC_TOTAL_DELETES = "TotalDeletes";
    String METRIC_TOTAL_READS = "TotalReads";
    String METRIC_ACTIVE_STREAMS = "ActiveStreams";
    String METRIC_MILLISECONDS_BEHIND_SOURCE = "MilliSecondsBehindSource";
    String METRIC_MILLISECONDS_SINCE_LAST_EVENT = "MilliSecondsSinceLastEvent";
    String METRIC_LAST_FLUSH_DURATION_MILLIS = "LastFlushDurationMillis";
    String METRIC_MAX_FLUSH_DURATION_MILLIS = "MaxFlushDurationMillis";
    String METRIC_CURRENT_FLUSH_DURATION_MILLIS = "CurrentFlushDurationMillis";
    String METRIC_CONNECTED = "Connected";
    String METRIC_ROUTE = "Route";

    /**
     * @return the total number of change events forwarded to Zerobus (across all tables/streams)
     */
    long getTotalRecordsIngested();

    /**
     * @return the total number of records skipped without being forwarded (tombstones / null
     *         payloads, and events whose destination is not a fully qualified {@code catalog.schema.table})
     */
    long getTotalRecordsSkipped();

    /**
     * @return the total number of records that exactly-once delivery wrote without an event position, and therefore at
     *         least once, not counting the records whose operation is {@code r}, which a snapshot read. A value that grows
     *         while the connector streams means that it does not tell event positions, or that a transformation removes
     *         them. Always {@code 0} for at-least-once delivery and for the REST and Kafka routes.
     */
    long getTotalRecordsWithoutEventPosition();

    /**
     * @return the total number of ingestion or flush failures observed
     */
    long getTotalErrors();

    /**
     * @return the total number of stream flushes performed (gRPC route); for the REST route this
     *         tracks successful record POSTs and for the Kafka route broker-acknowledged records,
     *         which are the respective durability boundaries there
     */
    long getTotalFlushes();

    /**
     * @return the total number of create ({@code op=c}) change events ingested
     */
    long getTotalInserts();

    /**
     * @return the total number of update ({@code op=u}) change events ingested
     */
    long getTotalUpdates();

    /**
     * @return the total number of delete ({@code op=d}) change events ingested
     */
    long getTotalDeletes();

    /**
     * @return the total number of snapshot read ({@code op=r}) events ingested
     */
    long getTotalReads();

    /**
     * @return the number of currently open Zerobus streams (one per target table); always {@code 0}
     *         for the REST and Kafka routes, which open no persistent streams
     */
    long getActiveStreams();

    /**
     * @return the pipeline freshness: {@code now - source.ts_ms} of the most recently ingested
     *         event, in milliseconds; {@code -1} until the first event with a source timestamp is
     *         ingested. Approaches {@code 0} when the sink is caught up with the source.
     */
    long getMilliSecondsBehindSource();

    /**
     * @return the time elapsed since the sink last forwarded an event, in milliseconds; {@code -1}
     *         until the first event is ingested. Mirrors {@code MilliSecondsSinceLastEvent} on the
     *         source connectors.
     *         <p>
     *         This complements {@link #getMilliSecondsBehindSource()}, which freezes at its last
     *         value when the pipeline stops and therefore cannot distinguish an idle source from a
     *         stalled sink. A value that keeps growing while the source is known to be writing
     *         indicates a stalled pipeline.
     */
    long getMilliSecondsSinceLastEvent();

    /**
     * @return the duration of the most recent flush (gRPC), record POST (REST) or broker
     *         acknowledgement (Kafka), in milliseconds
     */
    long getLastFlushDurationMillis();

    /**
     * @return the longest flush/POST/acknowledgement duration observed, in milliseconds
     */
    long getMaxFlushDurationMillis();

    /**
     * @return how long the flush in progress has been waiting for Zerobus to acknowledge the records of a
     *         batch, in milliseconds; {@code 0} when no wait is in progress. A value that keeps growing means
     *         the offsets of that batch are not committed yet. Only the gRPC route reports a wait in progress;
     *         the REST and Kafka routes keep this at {@code 0}.
     */
    long getCurrentFlushDurationMillis();

    /**
     * @return whether the sink currently holds a usable connection to Zerobus. Mirrors
     *         {@code Connected} on the source connectors.
     *         <p>
     *         On the gRPC route this reflects the SDK client being open; on the REST route it
     *         reflects the HTTP client being initialized. On the Kafka route the value is always
     *         {@code true} while metrics are being reported, because a producer interceptor observes
     *         records rather than connection state — use the standard
     *         {@code kafka.producer:type=producer-metrics} attributes to monitor the connection there.
     */
    boolean isConnected();

    /**
     * @return the delivery route these metrics belong to ({@code grpc}, {@code rest} or {@code kafka})
     */
    String getRoute();
}
