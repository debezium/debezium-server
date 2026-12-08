/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.debezium.DebeziumException;

/**
 * The sink state that exactly-once delivery needs for one table, kept in a log file next to the
 * Debezium offsets.
 * <p>
 * The log holds the id of the table's persistent stream and, for every record sent, the Zerobus offset the
 * stream assigned and the identity of the record's source position. Entries are written and forced to disk
 * before the records are sent, so after a crash the log describes at least everything that may have reached
 * the table. When the stream is resumed, the server's watermark tells which of those entries did.
 * <p>
 * Line format: {@code S <stream id>} for the stream, {@code R <offset> <source key>} for a record, where the
 * source key is the hex SHA-256 that {@link ZerobusChangeConsumer#sourceKey} computes. The log keeps the
 * {@code retainedRecords} most recent entries: older ones are dropped when the log is rewritten. The source replays the
 * records sent since its offsets were last committed, so the entries of those records must still be kept: an entry
 * dropped too early is reported by {@link #append}.
 */
final class ZerobusExactlyOnceState implements AutoCloseable {

    private final Path file;
    private final int retainedRecords;
    private String streamId;
    // The most recent entries, kept to rewrite the log without the older ones when it grows.
    private final Deque<Retained> recent = new ArrayDeque<>();
    private long entriesSinceCompaction;
    private FileChannel channel;

    record Entry(long offset, String sourceKey) {
    }

    // An entry and when it was appended; the entries read from the log were appended by an earlier run.
    private record Retained(Entry entry, long appendedAtMillis) {
    }

    private static final long READ_FROM_LOG = Long.MIN_VALUE;

    private static final Pattern RECORD_LINE = Pattern.compile("R (\\d+) ([0-9a-f]{64})");

    private ZerobusExactlyOnceState(Path file, int retainedRecords) {
        this.file = file;
        this.retainedRecords = retainedRecords;
    }

    /**
     * Opens the state of {@code table} in {@code directory}, reading what an earlier run left.
     */
    static ZerobusExactlyOnceState open(Path directory, String table, int retainedRecords) {
        final ZerobusExactlyOnceState state = new ZerobusExactlyOnceState(directory.resolve(fileName(table)), retainedRecords);
        try {
            Files.createDirectories(directory);
            if (Files.exists(state.file)) {
                for (String line : Files.readAllLines(state.file, StandardCharsets.UTF_8)) {
                    state.parse(line);
                }
            }
        }
        catch (IOException e) {
            throw new DebeziumException("Could not read the exactly-once state of table '" + table + "' from " + state.file, e);
        }
        return state;
    }

    /**
     * The name of the log of {@code table}: the table name, with every character that is not a letter, a digit, a
     * dot, a dash or an underscore percent-encoded, so that any Unity Catalog name maps to one safe file name.
     */
    static String fileName(String table) {
        final StringBuilder name = new StringBuilder();
        for (byte b : table.getBytes(StandardCharsets.UTF_8)) {
            final char c = (char) (b & 0xff);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_') {
                name.append(c);
            }
            else {
                name.append('%').append(String.format("%02X", b & 0xff));
            }
        }
        return name.append(".log").toString();
    }

    private void parse(String line) {
        if (line.startsWith("S ")) {
            streamId = line.substring(2).trim();
            return;
        }
        final Matcher record = RECORD_LINE.matcher(line);
        if (record.matches()) {
            remember(new Entry(Long.parseLong(record.group(1)), record.group(2)), READ_FROM_LOG, Long.MAX_VALUE);
        }
        // Any other line is the torn last line of a crash in the middle of a write, and is ignored: its records were
        // not sent, because entries are forced to disk before the records they describe are sent.
    }

    /** @return the id of the table's persistent stream, if one was created */
    Optional<String> streamId() {
        return Optional.ofNullable(streamId);
    }

    /**
     * Saves the id of a stream that was just created. It is forced to disk before any record is sent on the stream,
     * so a crash never leaves records in a stream the sink cannot resume.
     */
    void saveStreamId(String id) {
        streamId = id;
        recent.clear();
        rewrite();
    }

    /**
     * Reconciles the log with the watermark the server returned on resume.
     * <p>
     * Entries at or below the watermark are in the table: their source keys are returned, with how many records had
     * each key, so the sink can skip those records when the source replays them. Entries above the watermark never
     * landed, and are dropped from the log, because those records are sent again, with new offsets.
     */
    Map<String, Integer> reconcile(Optional<Long> watermark) {
        final long committed = watermark.orElse(-1L);
        final Map<String, Integer> delivered = new HashMap<>();
        recent.removeIf(retained -> retained.entry().offset() > committed);
        for (Retained retained : recent) {
            delivered.merge(retained.entry().sourceKey(), 1, Integer::sum);
        }
        rewrite();
        return delivered;
    }

    /** @return the Zerobus offset of the oldest entry the state keeps, if it keeps any */
    Optional<Long> oldestOffset() {
        return recent.isEmpty() ? Optional.empty() : Optional.of(recent.peekFirst().entry().offset());
    }

    /**
     * Appends the entries of records about to be sent, and forces them to disk.
     *
     * @param nowMillis the current time, kept with the entries
     * @param uncommittedSinceMillis the time since which the source offsets of the records sent may not be committed yet
     * @return how many of the entries dropped to keep only the most recent ones were appended at or after
     *         {@code uncommittedSinceMillis}: the source may replay their records after a restart, and the sink would
     *         then write them again
     */
    int append(List<Entry> entries, long nowMillis, long uncommittedSinceMillis) {
        if (entries.isEmpty()) {
            return 0;
        }
        final StringBuilder lines = new StringBuilder();
        int droppedUncommitted = 0;
        for (Entry entry : entries) {
            lines.append("R ").append(entry.offset()).append(' ').append(entry.sourceKey()).append('\n');
            droppedUncommitted += remember(entry, nowMillis, uncommittedSinceMillis);
        }
        try {
            channel().write(ByteBuffer.wrap(lines.toString().getBytes(StandardCharsets.UTF_8)));
            channel.force(false);
        }
        catch (IOException e) {
            throw new DebeziumException("Could not write the exactly-once state to " + file, e);
        }
        entriesSinceCompaction += entries.size();
        if (entriesSinceCompaction > retainedRecords) {
            rewrite();
        }
        return droppedUncommitted;
    }

    /** Keeps {@code entry}, and returns how many entries it pushed out that were appended at or after {@code uncommittedSinceMillis}. */
    private int remember(Entry entry, long appendedAtMillis, long uncommittedSinceMillis) {
        recent.addLast(new Retained(entry, appendedAtMillis));
        int droppedUncommitted = 0;
        while (recent.size() > retainedRecords) {
            if (recent.removeFirst().appendedAtMillis() >= uncommittedSinceMillis) {
                droppedUncommitted++;
            }
        }
        return droppedUncommitted;
    }

    /**
     * Writes the stream id and the retained entries to a new file, then replaces the log with it.
     */
    private void rewrite() {
        final StringBuilder content = new StringBuilder();
        if (streamId != null) {
            content.append("S ").append(streamId).append('\n');
        }
        for (Retained retained : recent) {
            content.append("R ").append(retained.entry().offset()).append(' ').append(retained.entry().sourceKey()).append('\n');
        }
        final Path temp = file.resolveSibling(file.getFileName() + ".tmp");
        try {
            closeChannel();
            try (FileChannel out = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE)) {
                out.write(ByteBuffer.wrap(content.toString().getBytes(StandardCharsets.UTF_8)));
                out.force(true);
            }
            Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        }
        catch (IOException e) {
            throw new DebeziumException("Could not write the exactly-once state to " + file, e);
        }
        entriesSinceCompaction = 0;
    }

    private FileChannel channel() throws IOException {
        if (channel == null) {
            channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        }
        return channel;
    }

    private void closeChannel() throws IOException {
        if (channel != null) {
            channel.close();
            channel = null;
        }
    }

    @Override
    public void close() {
        try {
            closeChannel();
        }
        catch (IOException e) {
            // Nothing is lost: every entry was forced to disk when it was appended.
        }
    }
}
