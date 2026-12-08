/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import java.util.Optional;

import com.databricks.zerobus.PersistentStreamBuilder;
import com.databricks.zerobus.ZerobusException;
import com.databricks.zerobus.ZerobusPersistentJsonStream;
import com.databricks.zerobus.ZerobusPersistentProtoStream;
import com.google.protobuf.DescriptorProtos.DescriptorProto;

/**
 * Adapts an SDK persistent stream, JSON or Protobuf, to {@link ZerobusStreamHandle}, and exposes the
 * stream id and the watermark the server returned when the stream was opened.
 *
 * @param <P> the payload the stream accepts: a JSON string or an encoded Protobuf message
 */
abstract class ZerobusPersistentStreamHandle<P> implements ZerobusStreamHandle<P> {

    /** Creates a persistent stream ({@code streamId == null}) or resumes the one with {@code streamId}. */
    @FunctionalInterface
    interface Opener<P> {
        ZerobusPersistentStreamHandle<P> open(PersistentStreamBuilder builder, String streamId);
    }

    /** Creates or resumes a persistent stream that accepts JSON records. */
    static ZerobusPersistentStreamHandle<String> openJson(PersistentStreamBuilder builder, String streamId) {
        final PersistentStreamBuilder.PersistentJsonStreamBuilder json = builder.json();
        final ZerobusPersistentJsonStream stream = (streamId == null ? json.build() : json.resume(streamId)).join();
        // The SDK's common base class of persistent streams is not public, hence one adapter per stream type.
        return new ZerobusPersistentStreamHandle<>() {
            @Override
            String streamId() {
                return stream.getStreamId();
            }

            @Override
            Optional<Long> resumeWatermark() {
                return stream.getResumeWatermark();
            }

            @Override
            public long ingest(String record) throws ZerobusException {
                return stream.ingestRecordOffset(record);
            }

            @Override
            public void waitForOffset(long offset) throws ZerobusException {
                stream.waitForOffset(offset);
            }

            @Override
            public void flush() throws ZerobusException {
                stream.flush();
            }

            @Override
            public void close() throws ZerobusException {
                stream.close();
            }
        };
    }

    /** Creates or resumes a persistent stream that accepts Protobuf records encoded with {@code descriptor}. */
    static ZerobusPersistentStreamHandle<byte[]> openProto(PersistentStreamBuilder builder, DescriptorProto descriptor, String streamId) {
        final PersistentStreamBuilder.PersistentProtoStreamBuilder proto = builder.compiledProto(descriptor);
        final ZerobusPersistentProtoStream stream = (streamId == null ? proto.build() : proto.resume(streamId)).join();
        return new ZerobusPersistentStreamHandle<>() {
            @Override
            String streamId() {
                return stream.getStreamId();
            }

            @Override
            Optional<Long> resumeWatermark() {
                return stream.getResumeWatermark();
            }

            @Override
            public long ingest(byte[] record) throws ZerobusException {
                return stream.ingestRecordOffset(record);
            }

            @Override
            public void waitForOffset(long offset) throws ZerobusException {
                stream.waitForOffset(offset);
            }

            @Override
            public void flush() throws ZerobusException {
                stream.flush();
            }

            @Override
            public void close() throws ZerobusException {
                stream.close();
            }
        };
    }

    abstract String streamId();

    /** @return the last offset the server had committed when the stream was opened, or empty if none */
    abstract Optional<Long> resumeWatermark();
}
