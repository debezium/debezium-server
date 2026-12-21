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
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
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
 * The log holds the id of the table's persistent stream and, for every record sent that has an event position, the
 * Zerobus offset the stream assigned, a hash of the event position and the id of the record's source partition. Entries
 * are written and forced to disk before the records are sent, so after a crash the log describes at least everything
 * that may have reached the table. When the stream is resumed, the server's watermark tells which of those entries did.
 * <p>
 * Line format, after a first line {@code V 2}: {@code S <stream id>} for the stream, {@code R <offset> <key> <partition>}
 * for a record, where the key is the hex SHA-256 of the record's event position and the partition is the id that
 * {@link ZerobusHandledRecords#partitionId} computes, and {@code C <offset> <partition>} when an offset commit covered
 * every entry of that partition up to that Zerobus offset. A log without the {@code V} line was written by an earlier
 * version, whose entries identified records by their source offset: only its stream id is kept.
 * <p>
 * The source replays the records sent since its offsets were last committed, so the state keeps the entries of those
 * records, and drops the entries of a partition as soon as a commit covers them ({@link #committed}). At most
 * {@code retainedRecords} entries are kept: when a table receives more records between two commits, the oldest entries
 * are dropped although no commit covered them yet, and {@link #append} reports them.
 * <p>
 * The engine reports commits from the threads of its tasks, so the methods are synchronized.
 */
final class ZerobusExactlyOnceState implements AutoCloseable {

    /**
     * The sequence number of an entry that an earlier run logged and that the source did not replay yet in this run: the
     * record may still be replayed, or a commit of the earlier run may have covered it.
     */
    static final long NOT_REPLAYED_YET = -1L;

    private static final String VERSION_LINE = "V 2";
    // The log is not rewritten for fewer appended lines than this, so that a state that keeps few entries is not
    // rewritten after every batch.
    private static final int MIN_LINES_BEFORE_COMPACTION = 10_000;

    private static final Pattern RECORD_LINE = Pattern.compile("R (\\d+) ([0-9a-f]{64}) ([0-9a-f]{16})");
    private static final Pattern COMMIT_LINE = Pattern.compile("C (\\d+) ([0-9a-f]{16})");

    private final Path file;
    private final int retainedRecords;
    private String streamId;
    private boolean writtenByEarlierVersion;
    // The entries the state keeps, in the order they were logged, which is the order of their Zerobus offsets.
    private final Deque<Entry> entries = new ArrayDeque<>();
    private long linesSinceCompaction;
    private FileChannel channel;
    private boolean closed;

    /**
     * A record sent to the table.
     * <p>
     * The sequence number is the number that {@link ZerobusHandledRecords} gave the record in its source partition in
     * this run, or {@link #NOT_REPLAYED_YET}. An entry from an earlier run gets the number of the record that the source
     * replays for it.
     */
    static final class Entry {
        private final long offset;
        private final String key;
        private final String partition;
        private long sequence;

        Entry(long offset, String key, String partition, long sequence) {
            this.offset = offset;
            this.key = key;
            this.partition = partition;
            this.sequence = sequence;
        }

        long offset() {
            return offset;
        }

        String key() {
            return key;
        }
    }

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
                state.read(Files.readAllLines(state.file, StandardCharsets.UTF_8));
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

    /**
     * Reads the log of an earlier run. The entries that a commit covered are dropped, and the others may be replayed.
     */
    private void read(List<String> lines) {
        if (!lines.isEmpty() && lines.get(0).startsWith("V ") && !lines.get(0).equals(VERSION_LINE)) {
            throw new DebeziumException("The exactly-once state " + file + " was written by a later version of the sink ('"
                    + lines.get(0) + "')");
        }
        writtenByEarlierVersion = !lines.isEmpty() && !lines.get(0).equals(VERSION_LINE);
        final List<Entry> logged = new ArrayList<>();
        final Map<String, Long> covered = new HashMap<>();
        for (String line : lines) {
            if (line.startsWith("S ")) {
                streamId = line.substring(2).trim();
                continue;
            }
            if (writtenByEarlierVersion) {
                continue;
            }
            final Matcher record = RECORD_LINE.matcher(line);
            final Matcher commit = COMMIT_LINE.matcher(line);
            if (record.matches()) {
                logged.add(new Entry(Long.parseLong(record.group(1)), record.group(2), record.group(3), NOT_REPLAYED_YET));
            }
            else if (commit.matches()) {
                covered.merge(commit.group(2), Long.parseLong(commit.group(1)), Math::max);
            }
            // Any other line is the torn last line of a crash in the middle of a write, and is ignored: its records were
            // not sent, because entries are forced to disk before the records they describe are sent.
        }
        for (Entry entry : logged) {
            if (entry.offset > covered.getOrDefault(entry.partition, -1L)) {
                remember(entry);
            }
        }
    }

    /** @return the id of the table's persistent stream, if one was created */
    synchronized Optional<String> streamId() {
        return Optional.ofNullable(streamId);
    }

    /**
     * @return whether the log was written by an earlier version of the sink, whose entries cannot be matched with the event
     *         positions of the records that the source replays
     */
    synchronized boolean writtenByEarlierVersion() {
        return writtenByEarlierVersion;
    }

    /**
     * Saves the id of a stream that was just created. It is forced to disk before any record is sent on the stream,
     * so a crash never leaves records in a stream the sink cannot resume.
     */
    synchronized void saveStreamId(String id) {
        streamId = id;
        entries.clear();
        rewrite();
    }

    /**
     * Reconciles the log with the watermark the server returned on resume.
     * <p>
     * Entries at or below the watermark are in the table: their keys are returned, with how many entries had each
     * key, so the sink can skip those records when the source replays them. Entries above the watermark never
     * landed, and are dropped from the log, because those records are sent again, with new offsets.
     */
    synchronized Map<String, Integer> reconcile(Optional<Long> watermark) {
        final long committed = watermark.orElse(-1L);
        final Map<String, Integer> delivered = new HashMap<>();
        entries.removeIf(entry -> entry.offset > committed);
        for (Entry entry : entries) {
            delivered.merge(entry.key, 1, Integer::sum);
        }
        rewrite();
        return delivered;
    }

    /** @return the Zerobus offset of the oldest entry the state keeps, if it keeps any */
    synchronized Optional<Long> oldestOffset() {
        return entries.isEmpty() ? Optional.empty() : Optional.of(entries.peekFirst().offset);
    }

    /** @return how many entries the state keeps */
    synchronized int size() {
        return entries.size();
    }

    /**
     * Records that the source replayed the record of an entry from an earlier run, which the server already has, and
     * that {@code key} identifies: the entry gets the sequence number of the replayed record, so a commit that covers that
     * record also covers the entry.
     */
    synchronized void replayed(String key, long sequence) {
        for (Entry entry : entries) {
            if (entry.sequence == NOT_REPLAYED_YET && entry.key.equals(key)) {
                entry.sequence = sequence;
                return;
            }
        }
    }

    /**
     * Records that an offset commit covered the records of {@code partition} up to the one with sequence number
     * {@code sequence}, and drops their entries: the source does not replay them any more.
     * <p>
     * The source replays the records of a partition in the order they were sent, so the entries of that partition from an
     * earlier run that the source did not replay, and that were logged before a covered entry, will not be replayed
     * either, and are dropped too. A line on disk tells the next run up to which Zerobus offset the entries of the
     * partition are covered.
     */
    synchronized void committed(String partition, long sequence) {
        Entry lastCovered = null;
        for (Entry entry : entries) {
            if (entry.partition.equals(partition) && entry.sequence != NOT_REPLAYED_YET && entry.sequence <= sequence) {
                lastCovered = entry;
            }
        }
        if (lastCovered == null) {
            return;
        }
        long coveredOffset = lastCovered.offset;
        for (Iterator<Entry> it = entries.iterator(); it.hasNext();) {
            final Entry entry = it.next();
            if (entry == lastCovered) {
                it.remove();
                break;
            }
            if (entry.partition.equals(partition)) {
                if (entry.sequence <= sequence) {
                    it.remove();
                }
                else {
                    // Not expected, since a partition's records get their numbers in the order they are logged; but an
                    // entry that is kept must stay above the covered offset on disk.
                    coveredOffset = Math.min(coveredOffset, entry.offset - 1);
                }
            }
        }
        if (closed) {
            return;
        }
        try {
            channel().write(ByteBuffer.wrap(("C " + coveredOffset + ' ' + partition + '\n').getBytes(StandardCharsets.UTF_8)));
            channel.force(false);
            linesSinceCompaction++;
        }
        catch (IOException e) {
            // Nothing is lost: the next run only keeps more entries than it needs.
            closeQuietly();
        }
    }

    /**
     * Appends the entries of records about to be sent, and forces them to disk.
     *
     * @return how many entries were dropped to keep at most {@code retainedRecords}, although no commit covered their
     *         records: the source may replay those records after a restart, and the sink would then write them again
     */
    synchronized int append(List<Entry> appended) {
        if (appended.isEmpty()) {
            return 0;
        }
        final StringBuilder lines = new StringBuilder();
        int dropped = 0;
        for (Entry entry : appended) {
            appendLine(lines, entry);
            dropped += remember(entry);
        }
        try {
            channel().write(ByteBuffer.wrap(lines.toString().getBytes(StandardCharsets.UTF_8)));
            channel.force(false);
        }
        catch (IOException e) {
            throw new DebeziumException("Could not write the exactly-once state to " + file, e);
        }
        linesSinceCompaction += appended.size();
        if (linesSinceCompaction >= Math.max(entries.size(), MIN_LINES_BEFORE_COMPACTION)) {
            rewrite();
        }
        return dropped;
    }

    /** Keeps {@code entry}, and returns how many of the oldest entries it pushed out. */
    private int remember(Entry entry) {
        entries.addLast(entry);
        int dropped = 0;
        while (entries.size() > retainedRecords) {
            entries.removeFirst();
            dropped++;
        }
        return dropped;
    }

    private static void appendLine(StringBuilder lines, Entry entry) {
        lines.append("R ").append(entry.offset).append(' ').append(entry.key).append(' ').append(entry.partition).append('\n');
    }

    /**
     * Writes the stream id and the entries the state keeps to a new file, then replaces the log with it.
     */
    private void rewrite() {
        final StringBuilder content = new StringBuilder(VERSION_LINE).append('\n');
        if (streamId != null) {
            content.append("S ").append(streamId).append('\n');
        }
        for (Entry entry : entries) {
            appendLine(content, entry);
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
        linesSinceCompaction = 0;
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

    private void closeQuietly() {
        try {
            closeChannel();
        }
        catch (IOException e) {
            // Nothing is lost: every entry was forced to disk when it was appended.
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        closeQuietly();
    }
}
