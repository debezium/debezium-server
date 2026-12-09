/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import java.util.Locale;

import org.apache.kafka.common.config.ConfigDef;

import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;

/**
 * Configuration fields for {@link ZerobusChangeConsumer} (the gRPC route).
 * <p>
 * All properties are prefixed with {@code debezium.sink.zerobus.} in {@code application.properties}.
 */
public class ZerobusChangeConsumerConfig {

    static final int DEFAULT_MAX_RECORD_BYTES = 10_000_000;
    static final String JSON_FLEXIBLE_FIELDS_STRING = "string";
    static final String JSON_FLEXIBLE_FIELDS_OBJECT = "object";
    static final String IDEMPOTENCY_SOURCE = "source";
    static final String IDEMPOTENCY_NONE = "none";
    static final String TOMBSTONE_EVENT = "event";
    static final String TOMBSTONE_DROP = "drop";

    /**
     * The shape of the row the sink writes, which is the data contract of the target table. The two
     * modes are mutually exclusive: a table is created for one of them, and pointing the other at that
     * table would not match its columns.
     */
    public enum PayloadMode implements EnumeratedValue {

        /**
         * Each change event becomes a typed Delta row: {@link ZerobusTypeSystem} maps every value onto
         * the shape the target column expects, so the table is queried with its own column types.
         */
        TYPED("typed"),

        /**
         * Each change event is landed as a raw CDC envelope, preserving the event so that typed
         * materialization can happen downstream rather than in the sink.
         */
        ENVELOPE("envelope");

        private final String value;

        PayloadMode(String value) {
            this.value = value;
        }

        public static PayloadMode parse(String value) {
            for (PayloadMode option : PayloadMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return PayloadMode.TYPED;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    /**
     * The encoding of a record on the wire. Zerobus binds an encoding to a stream, so this selects
     * which kind of stream the sink opens for a table.
     */
    public enum RecordFormat implements EnumeratedValue {

        JSON("json"),

        PROTOBUF("protobuf");

        private final String value;

        RecordFormat(String value) {
            this.value = value;
        }

        public static RecordFormat parse(String value) {
            for (RecordFormat option : RecordFormat.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return RecordFormat.JSON;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    public static final Field ENDPOINT = Field.create("endpoint")
            .withDisplayName("Zerobus gRPC endpoint")
            .withType(ConfigDef.Type.STRING)
            .withImportance(ConfigDef.Importance.HIGH)
            .withValidation(Field::isRequired)
            .withDescription("Zerobus gRPC endpoint, e.g. <workspace-id>.zerobus.<region>.cloud.databricks.com");

    public static final Field WORKSPACE_URL = Field.create("workspace.url")
            .withDisplayName("Databricks workspace URL")
            .withType(ConfigDef.Type.STRING)
            .withImportance(ConfigDef.Importance.HIGH)
            .withValidation(Field::isRequired)
            .withDescription("Databricks workspace URL, e.g. https://dbc-xxxx.cloud.databricks.com. "
                    + "Passed to the Zerobus SDK as the Unity Catalog endpoint (used by the native client for "
                    + "authentication and table resolution), so it is required for the gRPC route.");

    public static final Field CLIENT_ID = Field.create("client.id")
            .withDisplayName("Service principal client id")
            .withType(ConfigDef.Type.STRING)
            .withImportance(ConfigDef.Importance.HIGH)
            .withValidation(Field::isRequired)
            .withDescription("OAuth client id (service principal application id).");

    public static final Field CLIENT_SECRET = Field.create("client.secret")
            .withDisplayName("Service principal client secret")
            .withType(ConfigDef.Type.PASSWORD)
            .withImportance(ConfigDef.Importance.HIGH)
            .withValidation(Field::isRequired)
            .withDescription("OAuth client secret for the service principal.");

    public static final Field TABLE = Field.create("table")
            .withDisplayName("Default target table")
            .withType(ConfigDef.Type.STRING)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Fully qualified default target table (catalog.schema.table). Used when the "
                    + "mapped topic name is not already a fully qualified table name.");

    public static final Field PAYLOAD_MODE = Field.create("payload.mode")
            .withDisplayName("Payload mode")
            .withEnum(PayloadMode.class, PayloadMode.TYPED)
            .withImportance(ConfigDef.Importance.HIGH)
            .withDescription("The shape of the row written to the target table. "
                    + "'typed' (the default) maps each change event onto the target table's own column types. "
                    + "'envelope' lands the change event as a raw CDC envelope, leaving typed materialization downstream. "
                    + "The two are different data contracts for a table, so a table is created for one of them.");

    public static final Field RECORD_FORMAT = Field.create("record.format")
            .withDisplayName("Record format")
            .withEnum(RecordFormat.class, RecordFormat.JSON)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("The encoding of a record on the wire. 'json' (the default) is supported by both "
                    + "payload modes; 'protobuf' is supported by the 'envelope' payload mode.");

    public static final Field MAX_RECORD_BYTES = Field.create("max.record.bytes")
            .withDisplayName("Maximum encoded record size")
            .withType(ConfigDef.Type.INT)
            .withDefault(DEFAULT_MAX_RECORD_BYTES)
            .withImportance(ConfigDef.Importance.HIGH)
            .withDescription("Maximum encoded JSON or Protobuf envelope size in bytes. Oversized records fail "
                    + "before ingestion so their source offsets are not committed.");

    public static final Field JSON_FLEXIBLE_FIELDS_ENCODING = Field.create("json.flexible.fields.encoding")
            .withDisplayName("JSON flexible-field encoding")
            .withType(ConfigDef.Type.STRING)
            .withDefault(JSON_FLEXIBLE_FIELDS_STRING)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Encoding for envelope key, value, source_position, and headers. 'string' writes "
                    + "canonical JSON strings suitable for VARIANT columns; 'object' writes nested JSON values.");

    public static final Field IDEMPOTENCY_MODE = Field.create("idempotency.mode")
            .withDisplayName("Envelope idempotency mode")
            .withType(ConfigDef.Type.STRING)
            .withDefault(IDEMPOTENCY_SOURCE)
            .withImportance(ConfigDef.Importance.HIGH)
            .withDescription("'source' writes a deterministic idempotency_key from the source partition and "
                    + "offset plus event identity; 'none' omits it.");

    public static final Field TOMBSTONE_HANDLING_MODE = Field.create("tombstone.handling.mode")
            .withDisplayName("Envelope tombstone handling")
            .withType(ConfigDef.Type.STRING)
            .withDefault(TOMBSTONE_EVENT)
            .withImportance(ConfigDef.Importance.HIGH)
            .withDescription("'event' writes a distinct operation=tombstone envelope; 'drop' intentionally skips it.");

    public static final Field MAX_INFLIGHT_RECORDS = Field.create("max.inflight.records")
            .withDisplayName("Max in-flight records")
            .withType(ConfigDef.Type.INT)
            .withDefault(50000)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Maximum number of un-acknowledged records per stream (non-blocking ingestion).");

    public static final Field MAX_OPEN_STREAMS = Field.create("max.open.streams")
            .withDisplayName("Max open streams")
            .withType(ConfigDef.Type.INT)
            .withDefault(100)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Maximum number of Zerobus streams kept open at once. Zerobus binds one stream to one "
                    + "table, so a source with many tables would otherwise hold an unbounded number of connections. "
                    + "When the limit is exceeded, the least recently used streams are flushed and closed, and are "
                    + "reopened on demand. Set to 0 to keep every stream open.");

    // The recovery options below deliberately declare no default: the value is passed to the SDK
    // only when it is set, so that an unset option keeps whatever the SDK's own default is rather
    // than having this sink pin it to a value that could drift from the SDK across upgrades.

    public static final Field RECOVERY = Field.create("recovery")
            .withDisplayName("Enable stream recovery")
            .withType(ConfigDef.Type.BOOLEAN)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Whether the Zerobus SDK recovers a stream that fails with a retriable error, "
                    + "re-sending the records it has not acknowledged. When this option is not set, the SDK default applies.");

    public static final Field RECOVERY_RETRIES = Field.create("recovery.retries")
            .withDisplayName("Stream recovery retries")
            .withType(ConfigDef.Type.INT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Maximum number of times the SDK attempts to recover a failed stream. "
                    + "When this option is not set, the SDK default applies.");

    public static final Field RECOVERY_BACKOFF_MS = Field.create("recovery.backoff.ms")
            .withDisplayName("Stream recovery backoff")
            .withType(ConfigDef.Type.INT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Delay, in milliseconds, between stream recovery attempts. "
                    + "When this option is not set, the SDK default applies.");

    public static final Field RECOVERY_TIMEOUT_MS = Field.create("recovery.timeout.ms")
            .withDisplayName("Stream recovery timeout")
            .withType(ConfigDef.Type.INT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Time, in milliseconds, after which a stream recovery attempt is abandoned. "
                    + "When this option is not set, the SDK default applies.");

    public static final Field FLUSH_TIMEOUT_MS = Field.create("flush.timeout.ms")
            .withDisplayName("Flush timeout")
            .withType(ConfigDef.Type.INT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Time, in milliseconds, that a flush waits for the records in the stream to be "
                    + "acknowledged. When this option is not set, the SDK default applies.");

    public static final Field FLUSH_WARN_THRESHOLD_MS = Field.create("flush.warn.threshold.ms")
            .withDisplayName("Flush warning threshold")
            .withType(ConfigDef.Type.INT)
            .withDefault(30000)
            .withImportance(ConfigDef.Importance.LOW)
            .withValidation(Field::isNonNegativeInteger)
            .withDescription("Time, in milliseconds, after which a wait for Zerobus to acknowledge the records of a batch "
                    + "is logged at WARN, and logged again every time this interval elapses while the wait continues. "
                    + "The wait in progress is also exposed over JMX. 0 disables the warning; negative values are rejected.");

    public static final Field METRICS_LOG_INTERVAL = Field.create("metrics.log.interval")
            .withDisplayName("Metrics log interval (batches)")
            .withType(ConfigDef.Type.INT)
            .withDefault(0)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Emit a periodic INFO log line summarizing the sink metrics every N processed batches. "
                    + "0 (the default) disables periodic logging; the metrics remain available over JMX regardless.");

    /**
     * The delivery guarantee of the gRPC route.
     */
    public enum DeliveryGuarantee implements EnumeratedValue {

        /** A restart can write again the records written after the last offset commit. */
        AT_LEAST_ONCE("at-least-once"),

        /** Persistent streams and a state log per table let the sink skip the replayed records that already landed. */
        EXACTLY_ONCE("exactly-once");

        private final String value;

        DeliveryGuarantee(String value) {
            this.value = value;
        }

        /** @return the guarantee named {@code value}, ignoring case, or {@code null} if there is none */
        public static DeliveryGuarantee parse(String value) {
            for (DeliveryGuarantee option : DeliveryGuarantee.values()) {
                if (option.getValue().equalsIgnoreCase(value == null ? null : value.trim())) {
                    return option;
                }
            }
            return null;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    public static final Field DELIVERY_GUARANTEE = Field.create("delivery.guarantee")
            .withDisplayName("Delivery guarantee")
            .withEnum(DeliveryGuarantee.class, DeliveryGuarantee.AT_LEAST_ONCE)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("'at-least-once' (default) or 'exactly-once'. With 'exactly-once' the sink writes through "
                    + "Zerobus persistent streams and skips the replayed records that already landed in the table. "
                    + "Supported by both payload modes, and by both record formats of the envelope mode. Requires '"
                    + "exactly.once.state.dir', and 'debezium.source.event.position.enabled=true'.");

    public static final Field EXACTLY_ONCE_STATE_DIR = Field.create("exactly.once.state.dir")
            .withDisplayName("Exactly-once state directory")
            .withType(ConfigDef.Type.STRING)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Directory where the sink keeps, for each table, the id of its persistent stream and, for "
                    + "each record it sent, its Zerobus offset and a hash of its event position. Required with "
                    + "'delivery.guarantee=exactly-once'. Keep it next to the Debezium offsets, on storage that survives "
                    + "a restart, and do not share it between Debezium Server instances.");

    public static final Field EXACTLY_ONCE_RETAINED_RECORDS = Field.create("exactly.once.retained.records")
            .withDisplayName("Exactly-once retained records")
            .withType(ConfigDef.Type.INT)
            .withDefault(100_000)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Maximum number of records per table whose Zerobus offset is kept. The sink keeps the records whose "
                    + "source offsets are not committed yet, which the source can replay after a restart, and drops them once the "
                    + "offsets are committed, so this must cover the records a table receives between two offset commits.");

    public static final Field EXACTLY_ONCE_RESUME_TIMEOUT_MS = Field.create("exactly.once.resume.timeout.ms")
            .withDisplayName("Exactly-once resume timeout")
            .withType(ConfigDef.Type.INT)
            .withDefault(180_000)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Time, in milliseconds, during which the sink keeps trying to resume a persistent stream that "
                    + "the server still holds for an earlier session, for example after a crash.");

    private final String endpoint;
    private final String workspaceUrl;
    private final String clientId;
    private final String clientSecret;
    private final String table;
    private final PayloadMode payloadMode;
    private final RecordFormat recordFormat;
    private final int maxRecordBytes;
    private final String jsonFlexibleFieldsEncoding;
    private final String idempotencyMode;
    private final String tombstoneHandlingMode;
    private final int maxInflightRecords;
    private final int maxOpenStreams;
    private final Boolean recovery;
    private final Integer recoveryRetries;
    private final Integer recoveryBackoffMs;
    private final Integer recoveryTimeoutMs;
    private final Integer flushTimeoutMs;
    private final int flushWarnThresholdMs;
    private final int metricsLogInterval;
    private final boolean exactlyOnce;
    private final String exactlyOnceStateDir;
    private final int exactlyOnceRetainedRecords;
    private final int exactlyOnceResumeTimeoutMs;

    public ZerobusChangeConsumerConfig(Configuration config) {
        this.endpoint = config.getString(ENDPOINT);
        this.workspaceUrl = config.getString(WORKSPACE_URL);
        this.clientId = config.getString(CLIENT_ID);
        this.clientSecret = config.getString(CLIENT_SECRET);
        this.table = config.getString(TABLE);
        this.payloadMode = PayloadMode.parse(config.getString(PAYLOAD_MODE));
        this.recordFormat = RecordFormat.parse(config.getString(RECORD_FORMAT));
        // Rejected here rather than at the first record: a combination the sink cannot honour would
        // otherwise open a stream and only fail once events start flowing.
        if (payloadMode == PayloadMode.TYPED && recordFormat == RecordFormat.PROTOBUF) {
            throw new io.debezium.DebeziumException(
                    "Unsupported combination of '" + PAYLOAD_MODE.name() + "=" + payloadMode.getValue()
                            + "' and '" + RECORD_FORMAT.name() + "=" + recordFormat.getValue()
                            + "'. The typed payload mode writes JSON; use '" + RECORD_FORMAT.name() + "="
                            + RecordFormat.JSON.getValue() + "', or select the '" + PayloadMode.ENVELOPE.getValue()
                            + "' payload mode.");
        }
        this.maxRecordBytes = config.getInteger(MAX_RECORD_BYTES);
        this.jsonFlexibleFieldsEncoding = lower(config.getString(JSON_FLEXIBLE_FIELDS_ENCODING));
        this.idempotencyMode = lower(config.getString(IDEMPOTENCY_MODE));
        this.tombstoneHandlingMode = lower(config.getString(TOMBSTONE_HANDLING_MODE));
        validateEnvelopeOptions();
        this.maxInflightRecords = config.getInteger(MAX_INFLIGHT_RECORDS);
        this.maxOpenStreams = config.getInteger(MAX_OPEN_STREAMS);
        // Read through hasKey, because Configuration.getInteger/getBoolean parse the raw value and
        // throw on an absent one rather than returning null. Null here is meaningful: it tells the
        // stream builder to leave the corresponding SDK default alone.
        this.recovery = optionalBoolean(config, RECOVERY);
        this.recoveryRetries = optionalInteger(config, RECOVERY_RETRIES);
        this.recoveryBackoffMs = optionalInteger(config, RECOVERY_BACKOFF_MS);
        this.recoveryTimeoutMs = optionalInteger(config, RECOVERY_TIMEOUT_MS);
        this.flushTimeoutMs = optionalInteger(config, FLUSH_TIMEOUT_MS);
        this.flushWarnThresholdMs = config.getInteger(FLUSH_WARN_THRESHOLD_MS);
        if (flushWarnThresholdMs < 0) {
            throw new io.debezium.DebeziumException("Zerobus flush.warn.threshold.ms must not be negative, but is " + flushWarnThresholdMs
                    + "; use 0 to disable the warning");
        }
        this.metricsLogInterval = config.getInteger(METRICS_LOG_INTERVAL);

        // Rejected rather than defaulted: a misspelt 'exactly-once' must not silently run at-least-once.
        final DeliveryGuarantee guarantee = DeliveryGuarantee.parse(config.getString(DELIVERY_GUARANTEE));
        if (guarantee == null) {
            throw new io.debezium.DebeziumException("Unsupported value '" + config.getString(DELIVERY_GUARANTEE) + "' for '"
                    + DELIVERY_GUARANTEE.name() + "'; use '" + DeliveryGuarantee.AT_LEAST_ONCE.getValue() + "' or '"
                    + DeliveryGuarantee.EXACTLY_ONCE.getValue() + "'");
        }
        this.exactlyOnce = guarantee == DeliveryGuarantee.EXACTLY_ONCE;
        this.exactlyOnceStateDir = trimToNull(config.getString(EXACTLY_ONCE_STATE_DIR));
        this.exactlyOnceRetainedRecords = config.getInteger(EXACTLY_ONCE_RETAINED_RECORDS);
        this.exactlyOnceResumeTimeoutMs = config.getInteger(EXACTLY_ONCE_RESUME_TIMEOUT_MS);
        if (exactlyOnce) {
            if (exactlyOnceStateDir == null) {
                throw new io.debezium.DebeziumException("'delivery.guarantee=exactly-once' requires '" + EXACTLY_ONCE_STATE_DIR.name() + "'");
            }
            if (exactlyOnceRetainedRecords <= 0) {
                throw new io.debezium.DebeziumException("'" + EXACTLY_ONCE_RETAINED_RECORDS.name() + "' must be greater than 0");
            }
            if (exactlyOnceResumeTimeoutMs < 0) {
                throw new io.debezium.DebeziumException("'" + EXACTLY_ONCE_RESUME_TIMEOUT_MS.name() + "' must not be negative");
            }
        }
    }

    private void validateEnvelopeOptions() {
        if (maxRecordBytes <= 0) {
            throw new io.debezium.DebeziumException("Zerobus max.record.bytes must be greater than 0");
        }
        if (!JSON_FLEXIBLE_FIELDS_STRING.equals(jsonFlexibleFieldsEncoding)
                && !JSON_FLEXIBLE_FIELDS_OBJECT.equals(jsonFlexibleFieldsEncoding)) {
            throw new io.debezium.DebeziumException(
                    "Unsupported Zerobus JSON flexible-field encoding '" + jsonFlexibleFieldsEncoding + "'");
        }
        if (!IDEMPOTENCY_SOURCE.equals(idempotencyMode) && !IDEMPOTENCY_NONE.equals(idempotencyMode)) {
            throw new io.debezium.DebeziumException("Unsupported Zerobus idempotency mode '" + idempotencyMode + "'");
        }
        if (!TOMBSTONE_EVENT.equals(tombstoneHandlingMode) && !TOMBSTONE_DROP.equals(tombstoneHandlingMode)) {
            throw new io.debezium.DebeziumException(
                    "Unsupported Zerobus tombstone handling mode '" + tombstoneHandlingMode + "'");
        }
    }

    private static String lower(String value) {
        String trimmed = trimToNull(value);
        return trimmed == null ? null : trimmed.toLowerCase(Locale.ROOT);
    }

    private static String trimToNull(String value) {
        return value == null || value.trim().isEmpty() ? null : value.trim();
    }

    private static Integer optionalInteger(Configuration config, Field field) {
        return config.hasKey(field.name()) ? config.getInteger(field) : null;
    }

    private static Boolean optionalBoolean(Configuration config, Field field) {
        return config.hasKey(field.name()) ? config.getBoolean(field) : null;
    }

    public String getEndpoint() {
        return endpoint;
    }

    public String getWorkspaceUrl() {
        return workspaceUrl;
    }

    public String getClientId() {
        return clientId;
    }

    public String getClientSecret() {
        return clientSecret;
    }

    public String getTable() {
        return table;
    }

    /** @return the shape of the row written to the target table */
    public PayloadMode getPayloadMode() {
        return payloadMode;
    }

    /** @return the encoding of a record on the wire */
    public RecordFormat getRecordFormat() {
        return recordFormat;
    }

    public int getMaxRecordBytes() {
        return maxRecordBytes;
    }

    public String getJsonFlexibleFieldsEncoding() {
        return jsonFlexibleFieldsEncoding;
    }

    public String getIdempotencyMode() {
        return idempotencyMode;
    }

    public String getTombstoneHandlingMode() {
        return tombstoneHandlingMode;
    }

    public int getMaxInflightRecords() {
        return maxInflightRecords;
    }

    public int getMaxOpenStreams() {
        return maxOpenStreams;
    }

    /** @return whether stream recovery is enabled, or {@code null} to keep the SDK default */
    public Boolean getRecovery() {
        return recovery;
    }

    /** @return the number of recovery attempts, or {@code null} to keep the SDK default */
    public Integer getRecoveryRetries() {
        return recoveryRetries;
    }

    /** @return the delay between recovery attempts, or {@code null} to keep the SDK default */
    public Integer getRecoveryBackoffMs() {
        return recoveryBackoffMs;
    }

    /** @return the recovery attempt timeout, or {@code null} to keep the SDK default */
    public Integer getRecoveryTimeoutMs() {
        return recoveryTimeoutMs;
    }

    /** @return the flush timeout, or {@code null} to keep the SDK default */
    public Integer getFlushTimeoutMs() {
        return flushTimeoutMs;
    }

    /** @return the wait, in milliseconds, after which an acknowledgement wait is logged, or {@code 0} to disable it */
    public int getFlushWarnThresholdMs() {
        return flushWarnThresholdMs;
    }

    public int getMetricsLogInterval() {
        return metricsLogInterval;
    }

    public boolean isExactlyOnce() {
        return exactlyOnce;
    }

    public String getExactlyOnceStateDir() {
        return exactlyOnceStateDir;
    }

    public int getExactlyOnceRetainedRecords() {
        return exactlyOnceRetainedRecords;
    }

    public int getExactlyOnceResumeTimeoutMs() {
        return exactlyOnceResumeTimeoutMs;
    }
}
